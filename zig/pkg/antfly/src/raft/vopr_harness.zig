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
const catalog = @import("storage/catalog.zig");
const host = @import("host.zig");
const managed_host = @import("managed_host.zig");
const metadata_mod = @import("../metadata/mod.zig");
const metadata_apply = @import("metadata_apply.zig");
const peer_resolver = @import("../replication/peer_resolver.zig");
const read_gate = @import("read_gate.zig");
const runtime_loop = @import("runtime_loop.zig");
const service = @import("service.zig");
const db_enrichment_executor = @import("db_enrichment_executor.zig");
const db_enrichment_runtime_factory = @import("db_enrichment_runtime_factory.zig");
const enrichment_runtime = @import("enrichment_runtime.zig");
const db_types = @import("antfly_local_sources").storage_db_types;
const doc_identity = @import("antfly_local_sources").storage_db_doc_identity;
const transport = @import("transport/mod.zig");
const transition_checker = @import("transition_checker.zig");
const transition_runtime_mod = @import("transition_runtime.zig");
const transition_service = @import("transition_service.zig");
const raft_state_machine = @import("state_machine/mod.zig");
const raft_engine = @import("raft_engine");
const data_mod = @import("../data/mod.zig");
const data_shard_state_store = @import("../data/storage/shard_state_store.zig");
const backend_runtime_mod = @import("antfly_local_sources").storage_background_runtime;

const simulation_transition_table_contract: metadata_mod.TransitionTableContract = .{
    .table_id = 1,
    .table_name = "docs",
    .indexes_json = "{}",
    .source_identity = .{ .shard_id = 1, .range_id = 1 },
    .target_identity = .{ .shard_id = 1, .range_id = 1 },
};

fn applySimulationMetadataCommands(
    store: *metadata_mod.RaftApplyStore,
    metadata_group_id: u64,
    start_index: u64,
    commands: []const metadata_mod.TransitionCommand,
) !u64 {
    if (commands.len == 0) return start_index;

    const alloc = std.testing.allocator;
    const encoded_commands = try alloc.alloc([]u8, commands.len);
    defer alloc.free(encoded_commands);
    var encoded_count: usize = 0;
    defer for (encoded_commands[0..encoded_count]) |encoded| alloc.free(encoded);

    const entries = try alloc.alloc(raft_engine.core.Entry, commands.len);
    defer alloc.free(entries);
    for (commands, 0..) |command, i| {
        encoded_commands[i] = try metadata_mod.encodeTransitionCommand(alloc, command);
        encoded_count += 1;
        entries[i] = .{
            .term = 1,
            .index = start_index + i,
            .entry_type = .normal,
            .data = encoded_commands[i],
        };
    }

    const entries_bytes = try raft_state_machine.encodeCommittedEntries(alloc, entries);
    defer alloc.free(entries_bytes);
    var outcome = try store.applyCommittedBatch(
        metadata_group_id,
        start_index + commands.len - 1,
        entries_bytes,
    );
    defer outcome.deinit();
    if (outcome.failure) |failure| return failure;
    return start_index + commands.len;
}

fn seedSimulationSplitTransition(
    store: *metadata_mod.RaftApplyStore,
    metadata_group_id: u64,
    start_index: u64,
    record: metadata_mod.SplitTransitionRecord,
) !u64 {
    if (record.attempt_epoch == 0 or record.split_key == null)
        return error.InvalidSplitAdmission;
    const source_end = record.source_range_end orelse "doc:z";
    return try applySimulationMetadataCommands(store, metadata_group_id, start_index, &.{
        .{ .upsert_table = .{
            .table_id = record.table_contract.table_id,
            .requires_statement_timeline = true,
            .name = record.table_contract.table_name,
            .schema_json = record.table_contract.schema_json,
            .indexes_json = record.table_contract.indexes_json,
        } },
        .{ .upsert_range = .{
            .group_id = record.source_group_id,
            .range_id = record.table_contract.source_identity.range_id,
            .table_id = record.table_contract.table_id,
            .start_key = "doc:a",
            .end_key = source_end,
            .doc_identity_shard_id = record.table_contract.source_identity.shard_id,
            .doc_identity_range_id = record.table_contract.source_identity.range_id,
            .split_attempt_epoch = record.attempt_epoch - 1,
        } },
        .{ .admit_split_transition = .{
            .expected_source_epoch = record.attempt_epoch - 1,
            .record = record,
        } },
    });
}

fn seedSimulationMergeTransition(
    store: *metadata_mod.RaftApplyStore,
    metadata_group_id: u64,
    start_index: u64,
    record: metadata_mod.MergeTransitionRecord,
) !u64 {
    return try applySimulationMetadataCommands(store, metadata_group_id, start_index, &.{
        .{ .upsert_table = .{
            .table_id = record.table_contract.table_id,
            .requires_statement_timeline = true,
            .name = record.table_contract.table_name,
            .schema_json = record.table_contract.schema_json,
            .indexes_json = record.table_contract.indexes_json,
        } },
        .{ .upsert_range = .{
            .group_id = record.receiver_group_id,
            .range_id = record.table_contract.target_identity.range_id,
            .table_id = record.table_contract.table_id,
            .start_key = "doc:a",
            .end_key = "doc:m",
            .doc_identity_shard_id = record.table_contract.target_identity.shard_id,
            .doc_identity_range_id = record.table_contract.target_identity.range_id,
        } },
        .{ .upsert_range = .{
            .group_id = record.donor_group_id,
            .range_id = record.table_contract.source_identity.range_id,
            .table_id = record.table_contract.table_id,
            .start_key = "doc:m",
            .end_key = "doc:z",
            .doc_identity_shard_id = record.table_contract.source_identity.shard_id,
            .doc_identity_range_id = record.table_contract.source_identity.range_id,
        } },
        .{ .upsert_merge_transition = record },
    });
}

fn simulationHoldsTransitionAuthority(_: ?*anyopaque, _: u64) bool {
    return true;
}

fn simulationTransitionAuthority() service.TransitionAuthority {
    return .{ .holds_fn = simulationHoldsTransitionAuthority };
}

pub const ManagedHostSimulationConfig = struct {
    host: managed_host.ManagedHostConfig,
    service: service.ManagedServiceConfig = .{},
    runtime: runtime_loop.RuntimeLoopConfig = .{},
};

pub const ManagedHostSimulationDeps = struct {
    host: managed_host.ManagedHostDeps = .{},
    service: service.ManagedServiceDeps = .{},
};

pub const ManagedHttpHostSimulationConfig = struct {
    host: managed_host.ManagedHttpHostConfig,
    service: service.ManagedServiceConfig = .{},
    runtime: runtime_loop.RuntimeLoopConfig = .{},
    async_transport: bool = true,
};

pub const ManagedHttpHostSimulationDeps = struct {
    host: managed_host.ManagedHttpHostDeps = .{},
    service: service.ManagedServiceDeps = .{},
    /// Optional application-owned deterministic I/O for the transport driver.
    /// The clustered harness publishes the server separately and therefore
    /// never needs to manufacture a Threaded runtime merely to send frames.
    borrowed_io: ?std.Io = null,
};

pub const DelayingRequestExecutor = struct {
    const DelayMode = enum {
        virtual,
        wall_clock,
    };

    alloc: std.mem.Allocator,
    delay_ns: u64,
    virtual_elapsed_ns: u64 = 0,
    request_count: u64 = 0,
    mode: DelayMode = .virtual,
    inner: transport.StdHttpExecutor,

    pub fn init(alloc: std.mem.Allocator, delay_ns: u64) DelayingRequestExecutor {
        return initWithMode(alloc, delay_ns, .virtual);
    }

    pub fn initWallClock(alloc: std.mem.Allocator, delay_ns: u64) DelayingRequestExecutor {
        return initWithMode(alloc, delay_ns, .wall_clock);
    }

    fn initWithMode(alloc: std.mem.Allocator, delay_ns: u64, mode: DelayMode) DelayingRequestExecutor {
        var inner: transport.StdHttpExecutor = undefined;
        inner.initInPlace(alloc, .{});
        return .{
            .alloc = alloc,
            .delay_ns = delay_ns,
            .mode = mode,
            .inner = inner,
        };
    }

    pub fn deinit(self: *DelayingRequestExecutor) void {
        self.inner.deinit();
        self.* = undefined;
    }

    pub fn executor(self: *DelayingRequestExecutor) transport.RequestExecutor {
        return .{
            .ptr = self,
            .vtable = &.{
                .execute = execute,
            },
        };
    }

    fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
        const self: *DelayingRequestExecutor = @ptrCast(@alignCast(ptr));
        self.request_count +|= 1;
        self.virtual_elapsed_ns +|= self.delay_ns;
        if (self.mode == .wall_clock) {
            try sleepForNanos(self.delay_ns);
        }
        return try self.inner.executor().execute(alloc, req);
    }
};

pub const VirtualHttpNetwork = struct {
    const tick_duration_ms: u64 = 100;

    pub const DeliveryMode = enum {
        immediate,
        queued,
    };

    pub const ReleasePolicy = enum {
        fifo,
        random_by_seed,
    };

    pub const RandomDropConfig = struct {
        seed: u64,
        numerator: u32,
        denominator: u32,
    };

    pub const Link = struct {
        source_id: u64,
        target_id: u64,
    };

    pub const MessageInfo = struct {
        id: u64,
        due_tick: u64,
        source_id: ?u64,
        target_id: u64,
        payload_digest: u64,
    };

    const QueuedRequest = struct {
        due_tick: u64,
        sequence: u64,
        base_uri: []u8,
        request: transport.HttpRequest,

        pub fn deinit(self: *QueuedRequest, alloc: std.mem.Allocator) void {
            alloc.free(self.base_uri);
            alloc.free(@constCast(self.request.uri));
            for (self.request.headers) |header| {
                alloc.free(@constCast(header.name));
                alloc.free(@constCast(header.value));
            }
            if (self.request.headers.len > 0) alloc.free(@constCast(self.request.headers));
            if (self.request.authorization) |authorization| alloc.free(@constCast(authorization));
            if (self.request.content_type) |content_type| alloc.free(@constCast(content_type));
            if (self.request.body.len > 0) alloc.free(@constCast(self.request.body));
            self.* = undefined;
        }
    };

    alloc: std.mem.Allocator,
    queue_alloc: std.mem.Allocator = std.heap.page_allocator,
    routes: std.StringHashMapUnmanaged(transport.RequestExecutor) = .empty,
    partitioned_nodes: std.AutoHashMapUnmanaged(u64, void) = .empty,
    partitioned_links: std.AutoHashMapUnmanaged(Link, void) = .empty,
    unavailable_nodes: std.AutoHashMapUnmanaged(u64, void) = .empty,
    queued_requests: std.ArrayListUnmanaged(QueuedRequest) = .empty,
    queue_mutex: std.atomic.Mutex = .unlocked,
    random_drop_prng: std.Random.DefaultPrng = std.Random.DefaultPrng.init(0),
    release_prng: std.Random.DefaultPrng = std.Random.DefaultPrng.init(0),
    release_policy: ReleasePolicy = .fifo,
    random_drop_numerator: u32 = 0,
    random_drop_denominator: u32 = 0,
    drop_next_count: u32 = 0,
    reset_next_count: u32 = 0,
    duplicate_next_count: u32 = 0,
    delay_next_ticks_value: u64 = 0,
    queue_capacity: ?usize = null,
    delivery_mode: DeliveryMode = .immediate,
    serialize_drains: bool = false,
    virtual_tick: u64 = 0,
    next_sequence: u64 = 0,
    drain_in_progress: std.atomic.Value(bool) = .init(false),
    request_count: u64 = 0,
    delivered_count: u64 = 0,
    dropped_count: u64 = 0,
    duplicated_count: u64 = 0,
    delayed_count: u64 = 0,
    reset_count: u64 = 0,
    unavailable_count: u64 = 0,
    saturated_count: u64 = 0,

    pub fn init(alloc: std.mem.Allocator) VirtualHttpNetwork {
        return .{
            .alloc = alloc,
            // This queue is synthetic transport state. Keep the external request
            // allocator stable for request execution / response teardown, but use
            // page allocation for queued request buffers to avoid debug allocator
            // stack-trace capture on every enqueue.
            .queue_alloc = std.heap.page_allocator,
        };
    }

    pub fn deinit(self: *VirtualHttpNetwork) void {
        for (self.queued_requests.items) |*queued| queued.deinit(self.queue_alloc);
        self.queued_requests.deinit(self.queue_alloc);
        var key_it = self.routes.keyIterator();
        while (key_it.next()) |key| self.alloc.free(@constCast(key.*));
        self.routes.deinit(self.alloc);
        self.partitioned_nodes.deinit(self.alloc);
        self.partitioned_links.deinit(self.alloc);
        self.unavailable_nodes.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn executor(self: *VirtualHttpNetwork) transport.RequestExecutor {
        return .{
            .ptr = self,
            .vtable = &.{
                .execute = execute,
            },
        };
    }

    pub fn transitionRetryClock(self: *VirtualHttpNetwork) transition_service.RetryClock {
        return .{
            .ptr = self,
            .now_ms_fn = transitionRetryNowMs,
        };
    }

    fn transitionRetryNowMs(ptr: ?*anyopaque) u64 {
        const self: *VirtualHttpNetwork = @ptrCast(@alignCast(ptr.?));
        return self.virtual_tick *| tick_duration_ms;
    }

    pub fn baseUri(alloc: std.mem.Allocator, node_id: u64) ![]u8 {
        return try std.fmt.allocPrint(alloc, "sim://raft-node/{d}", .{node_id});
    }

    pub fn registerNode(self: *VirtualHttpNetwork, node_id: u64, executor_: transport.RequestExecutor) !void {
        const uri = try baseUri(self.alloc, node_id);
        errdefer self.alloc.free(uri);
        const gop = try self.routes.getOrPut(self.alloc, uri);
        if (gop.found_existing) {
            self.alloc.free(uri);
        } else {
            gop.key_ptr.* = uri;
        }
        gop.value_ptr.* = executor_;
    }

    pub fn unregisterNode(self: *VirtualHttpNetwork, node_id: u64) void {
        var keys = self.routes.keyIterator();
        while (keys.next()) |key| {
            const route = splitVirtualUri(key.*) orelse continue;
            if (route.node_id != node_id) continue;
            const removed = self.routes.fetchRemove(key.*).?;
            self.alloc.free(@constCast(removed.key));
            return;
        }
    }

    pub fn useQueuedDelivery(self: *VirtualHttpNetwork) void {
        self.delivery_mode = .queued;
    }

    pub fn useImmediateDelivery(self: *VirtualHttpNetwork) void {
        self.delivery_mode = .immediate;
    }

    /// Suspendable targets can yield back into a second scheduler task while
    /// one delivery still owns a removed queue entry. Enable single-drainer
    /// ownership for those targets; ordinary in-process handlers retain the
    /// established nested-drain semantics used by metadata control loops.
    pub fn useSerializedDrains(self: *VirtualHttpNetwork) void {
        self.serialize_drains = true;
    }

    /// True while a serialized drain is in progress.
    pub fn serializedDrainBusy(self: *const VirtualHttpNetwork) bool {
        return self.serialize_drains and self.drain_in_progress.load(.acquire);
    }

    pub fn queuedCount(self: *const VirtualHttpNetwork) usize {
        return self.queued_requests.items.len;
    }

    /// Returns a canonical logical snapshot of the queue. Enumeration has no
    /// side effects and never exposes allocation addresses or owned buffers.
    pub fn queuedMessages(self: *const VirtualHttpNetwork, alloc: std.mem.Allocator) ![]MessageInfo {
        const result = try alloc.alloc(MessageInfo, self.queued_requests.items.len);
        errdefer alloc.free(result);
        for (self.queued_requests.items, result) |queued, *info| {
            const route = splitVirtualUri(queued.base_uri) orelse return error.InvalidQueuedVirtualRoute;
            var digest: u64 = 0xcbf29ce484222325;
            digestBytes(&digest, queued.request.uri);
            digestBytes(&digest, queued.request.body);
            info.* = .{
                .id = queued.sequence +| 1,
                .due_tick = queued.due_tick,
                .source_id = queued.request.source_node_id,
                .target_id = route.node_id,
                .payload_digest = digest,
            };
        }
        std.mem.sort(MessageInfo, result, {}, struct {
            fn lessThan(_: void, lhs: MessageInfo, rhs: MessageInfo) bool {
                return lhs.id < rhs.id;
            }
        }.lessThan);
        return result;
    }

    pub fn deliverMessage(self: *VirtualHttpNetwork, message_id: u64) !void {
        const index = self.messageIndex(message_id) orelse return error.UnknownVirtualMessage;
        if (self.queued_requests.items[index].due_tick > self.virtual_tick) return error.VirtualMessageNotDue;
        var queued = self.queued_requests.orderedRemove(index);
        defer queued.deinit(self.queue_alloc);
        try self.deliverQueued(&queued);
    }

    pub fn dropMessage(self: *VirtualHttpNetwork, message_id: u64) !void {
        const index = self.messageIndex(message_id) orelse return error.UnknownVirtualMessage;
        var queued = self.queued_requests.orderedRemove(index);
        queued.deinit(self.queue_alloc);
        self.dropped_count +|= 1;
    }

    pub fn duplicateMessage(self: *VirtualHttpNetwork, message_id: u64) !u64 {
        const index = self.messageIndex(message_id) orelse return error.UnknownVirtualMessage;
        const queued = &self.queued_requests.items[index];
        const delay = queued.due_tick -| self.virtual_tick;
        try self.enqueue(queued.base_uri, queued.request, delay);
        self.duplicated_count +|= 1;
        return self.next_sequence;
    }

    /// Extends the selected message's logical deadline. Unlike delay-next,
    /// this operation is stable under unrelated traffic and is therefore the
    /// preferred primitive for replayable schedules.
    pub fn delayMessage(self: *VirtualHttpNetwork, message_id: u64, ticks: u64) !void {
        const index = self.messageIndex(message_id) orelse return error.UnknownVirtualMessage;
        const queued = &self.queued_requests.items[index];
        queued.due_tick = @max(queued.due_tick, self.virtual_tick) +| ticks;
        self.delayed_count +|= 1;
    }

    /// Makes a delayed selected message eligible without advancing time.
    /// Delivery remains a separate scheduler transition.
    pub fn releaseMessage(self: *VirtualHttpNetwork, message_id: u64) !void {
        const index = self.messageIndex(message_id) orelse return error.UnknownVirtualMessage;
        self.queued_requests.items[index].due_tick = self.virtual_tick;
    }

    pub fn nextDueTick(self: *const VirtualHttpNetwork) ?u64 {
        var result: ?u64 = null;
        for (self.queued_requests.items) |queued| {
            if (queued.due_tick <= self.virtual_tick) continue;
            if (result == null or queued.due_tick < result.?) result = queued.due_tick;
        }
        return result;
    }

    /// Advances only logical network time. Delivery remains a separately
    /// selected transition.
    pub fn advanceClockTicks(self: *VirtualHttpNetwork, ticks: u64) void {
        self.virtual_tick +|= ticks;
    }

    pub fn useFifoRelease(self: *VirtualHttpNetwork) void {
        self.release_policy = .fifo;
    }

    pub fn useRandomRelease(self: *VirtualHttpNetwork, seed: u64) void {
        self.release_prng = std.Random.DefaultPrng.init(seed);
        self.release_policy = .random_by_seed;
    }

    pub fn partitionNode(self: *VirtualHttpNetwork, node_id: u64) !void {
        try self.partitioned_nodes.put(self.alloc, node_id, {});
    }

    pub fn healNode(self: *VirtualHttpNetwork, node_id: u64) void {
        _ = self.partitioned_nodes.remove(node_id);
    }

    pub fn healAll(self: *VirtualHttpNetwork) void {
        self.partitioned_nodes.clearRetainingCapacity();
        self.partitioned_links.clearRetainingCapacity();
        self.unavailable_nodes.clearRetainingCapacity();
    }

    pub fn isPartitioned(self: *const VirtualHttpNetwork, node_id: u64) bool {
        return self.partitioned_nodes.contains(node_id);
    }

    pub fn partitionLink(self: *VirtualHttpNetwork, link: Link) !void {
        try self.partitioned_links.put(self.alloc, link, {});
    }

    pub fn healLink(self: *VirtualHttpNetwork, link: Link) void {
        _ = self.partitioned_links.remove(link);
    }

    pub fn isLinkPartitioned(self: *const VirtualHttpNetwork, link: Link) bool {
        return self.partitioned_links.contains(link);
    }

    pub fn hasConnectivityFaults(self: *const VirtualHttpNetwork) bool {
        return self.partitioned_nodes.count() != 0 or self.partitioned_links.count() != 0 or
            self.unavailable_nodes.count() != 0;
    }

    pub fn dropNext(self: *VirtualHttpNetwork) void {
        self.drop_next_count +|= 1;
    }

    pub fn dropBurst(self: *VirtualHttpNetwork, count: u32) void {
        self.drop_next_count +|= count;
    }

    pub fn resetNext(self: *VirtualHttpNetwork) void {
        self.reset_next_count +|= 1;
    }

    pub fn duplicateNext(self: *VirtualHttpNetwork) void {
        self.duplicate_next_count +|= 1;
    }

    pub fn delayNextTicks(self: *VirtualHttpNetwork, ticks: u64) void {
        self.delay_next_ticks_value = ticks;
    }

    pub fn configureRandomDrop(self: *VirtualHttpNetwork, cfg: RandomDropConfig) !void {
        if (cfg.denominator == 0 or cfg.numerator > cfg.denominator) return error.InvalidVirtualRandomDropConfig;
        self.random_drop_prng = std.Random.DefaultPrng.init(cfg.seed);
        self.random_drop_numerator = cfg.numerator;
        self.random_drop_denominator = cfg.denominator;
    }

    pub fn clearRandomDrop(self: *VirtualHttpNetwork) void {
        self.random_drop_numerator = 0;
        self.random_drop_denominator = 0;
    }

    pub fn setQueueCapacity(self: *VirtualHttpNetwork, capacity: ?usize) void {
        self.queue_capacity = capacity;
    }

    pub fn setRouteUnavailable(self: *VirtualHttpNetwork, node_id: u64) !void {
        try self.unavailable_nodes.put(self.alloc, node_id, {});
    }

    pub fn restoreRoute(self: *VirtualHttpNetwork, node_id: u64) void {
        _ = self.unavailable_nodes.remove(node_id);
    }

    pub fn isRouteUnavailable(self: *const VirtualHttpNetwork, node_id: u64) bool {
        return self.unavailable_nodes.contains(node_id);
    }

    pub fn clearOneShotFaults(self: *VirtualHttpNetwork) void {
        self.drop_next_count = 0;
        self.reset_next_count = 0;
        self.duplicate_next_count = 0;
        self.delay_next_ticks_value = 0;
    }

    fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
        const self: *VirtualHttpNetwork = @ptrCast(@alignCast(ptr));
        self.request_count +|= 1;
        const route = splitVirtualUri(req.uri) orelse {
            self.dropped_count +|= 1;
            return error.UnknownVirtualRoute;
        };
        if (self.partitioned_nodes.contains(route.node_id)) {
            self.dropped_count +|= 1;
            return error.VirtualNetworkPartitioned;
        }
        if (self.unavailable_nodes.contains(route.node_id)) {
            self.unavailable_count +|= 1;
            return error.VirtualNetworkRouteUnavailable;
        }
        if (req.source_node_id) |source_id| {
            if (self.partitioned_links.contains(.{ .source_id = source_id, .target_id = route.node_id })) {
                self.dropped_count +|= 1;
                return error.VirtualNetworkPartitioned;
            }
        }
        const target = self.routes.get(route.base_uri) orelse {
            self.dropped_count +|= 1;
            return error.UnknownVirtualRoute;
        };
        if (self.random_drop_denominator > 0 and self.random_drop_numerator > 0) {
            const draw = self.random_drop_prng.random().intRangeLessThan(u32, 0, self.random_drop_denominator);
            if (draw < self.random_drop_numerator) {
                self.dropped_count +|= 1;
                return error.VirtualNetworkDropped;
            }
        }
        if (self.drop_next_count > 0) {
            self.drop_next_count -= 1;
            self.dropped_count +|= 1;
            return error.VirtualNetworkDropped;
        }
        if (self.reset_next_count > 0) {
            self.reset_next_count -= 1;
            self.reset_count +|= 1;
            return error.VirtualNetworkConnectionReset;
        }
        var delay_ticks: u64 = 0;
        if (self.delay_next_ticks_value > 0) {
            delay_ticks = self.delay_next_ticks_value;
            self.delay_next_ticks_value = 0;
            self.delayed_count +|= 1;
        }
        var forwarded = req;
        forwarded.uri = route.path;
        const should_queue = self.delivery_mode == .queued and req.method != .GET;
        if (should_queue) {
            try self.enqueue(route.base_uri, forwarded, delay_ticks);
            if (self.duplicate_next_count > 0) {
                self.duplicate_next_count -= 1;
                self.duplicated_count +|= 1;
                try self.enqueue(route.base_uri, forwarded, delay_ticks);
            }
            return .{ .status = 202 };
        }
        self.virtual_tick +|= delay_ticks;
        var response = try target.execute(alloc, forwarded);
        errdefer response.deinit(alloc);
        self.delivered_count +|= 1;
        if (self.duplicate_next_count > 0) {
            self.duplicate_next_count -= 1;
            self.duplicated_count +|= 1;
            var duplicate_response = try target.execute(alloc, forwarded);
            duplicate_response.deinit(alloc);
            self.delivered_count +|= 1;
        }
        return response;
    }

    pub fn advanceTicks(self: *VirtualHttpNetwork, ticks: u64) !usize {
        self.virtual_tick +|= ticks;
        return try self.drainDue(null);
    }

    pub fn drainDue(self: *VirtualHttpNetwork, max_events: ?usize) !usize {
        if (!self.serialize_drains) {
            // Preserve the established explicit-step behavior: an in-process
            // handler may synchronously cause another control-loop drain.
            var delivered: usize = 0;
            while (self.nextDueIndex()) |index| {
                if (max_events) |limit| {
                    if (delivered >= limit) break;
                }
                var queued = self.queued_requests.orderedRemove(index);
                defer queued.deinit(self.queue_alloc);
                try self.deliverQueued(&queued);
                delivered += 1;
            }
            return delivered;
        }
        // A wire-backed target may suspend while its HTTP request is in
        // flight. A second scheduler task can then attempt to drain the same
        // queue. Only one owner may select/remove queue indices at a time;
        // enqueues remain legal while that owner is suspended and are picked
        // up by its next loop iteration.
        if (self.drain_in_progress.cmpxchgStrong(false, true, .acq_rel, .acquire) != null)
            return 0;
        defer self.drain_in_progress.store(false, .release);
        var delivered: usize = 0;
        while (true) {
            if (max_events) |limit| {
                if (delivered >= limit) break;
            }
            lockAtomic(&self.queue_mutex);
            const index = self.nextDueIndex() orelse {
                self.queue_mutex.unlock();
                break;
            };
            var queued = self.queued_requests.orderedRemove(index);
            self.queue_mutex.unlock();
            defer queued.deinit(self.queue_alloc);
            try self.deliverQueued(&queued);
            delivered += 1;
        }
        return delivered;
    }

    pub fn runUntilIdle(self: *VirtualHttpNetwork) !usize {
        var delivered: usize = 0;
        while (self.queued_requests.items.len > 0) {
            const next_index = self.nextQueuedIndex() orelse break;
            const due_tick = self.queued_requests.items[next_index].due_tick;
            if (due_tick > self.virtual_tick) self.virtual_tick = due_tick;
            delivered += try self.drainDue(null);
        }
        return delivered;
    }

    fn enqueue(self: *VirtualHttpNetwork, base_uri: []const u8, request: transport.HttpRequest, delay_ticks: u64) !void {
        const owned_base_uri = try self.queue_alloc.dupe(u8, base_uri);
        errdefer self.queue_alloc.free(owned_base_uri);
        const owned_uri = try self.queue_alloc.dupe(u8, request.uri);
        errdefer self.queue_alloc.free(owned_uri);
        const owned_headers = try self.queue_alloc.alloc(transport.RequestHeader, request.headers.len);
        var owned_header_count: usize = 0;
        errdefer {
            for (owned_headers[0..owned_header_count]) |header| {
                self.queue_alloc.free(header.name);
                self.queue_alloc.free(header.value);
            }
            if (owned_headers.len > 0) self.queue_alloc.free(owned_headers);
        }
        for (owned_headers, request.headers) |*out, header| {
            const name = try self.queue_alloc.dupe(u8, header.name);
            const value = self.queue_alloc.dupe(u8, header.value) catch |err| {
                self.queue_alloc.free(name);
                return err;
            };
            out.* = .{ .name = name, .value = value };
            owned_header_count += 1;
        }
        const owned_authorization = if (request.authorization) |authorization| try self.queue_alloc.dupe(u8, authorization) else null;
        errdefer if (owned_authorization) |authorization| self.queue_alloc.free(authorization);
        const owned_content_type = if (request.content_type) |content_type| try self.queue_alloc.dupe(u8, content_type) else null;
        errdefer if (owned_content_type) |content_type| self.queue_alloc.free(content_type);
        const owned_body = try self.queue_alloc.dupe(u8, request.body);
        errdefer if (owned_body.len > 0) self.queue_alloc.free(owned_body);

        lockAtomic(&self.queue_mutex);
        defer self.queue_mutex.unlock();
        if (self.queue_capacity) |capacity| {
            if (self.queued_requests.items.len >= capacity) {
                self.saturated_count +|= 1;
                return error.VirtualNetworkQueueFull;
            }
        }
        try self.queued_requests.append(self.queue_alloc, .{
            .due_tick = self.virtual_tick +| delay_ticks,
            .sequence = self.next_sequence,
            .base_uri = owned_base_uri,
            .request = .{
                .method = request.method,
                .uri = owned_uri,
                .headers = owned_headers,
                .source_node_id = request.source_node_id,
                .authorization = owned_authorization,
                .content_type = owned_content_type,
                // Delivery owns the copied request after the enqueue caller
                // returns. Preserve its value budget, but do not retain the
                // caller's borrowed cancellation or delivery-tracker pointers.
                .timeout_ms = request.timeout_ms,
                .body = owned_body,
            },
        });
        self.next_sequence +|= 1;
    }

    fn lockAtomic(mutex: *std.atomic.Mutex) void {
        while (!mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn deliverQueued(self: *VirtualHttpNetwork, queued: *const QueuedRequest) !void {
        const split = splitVirtualUri(queued.base_uri) orelse {
            self.dropped_count +|= 1;
            return;
        };
        if (self.partitioned_nodes.contains(split.node_id)) {
            self.dropped_count +|= 1;
            return;
        }
        if (self.unavailable_nodes.contains(split.node_id)) {
            self.unavailable_count +|= 1;
            return;
        }
        if (queued.request.source_node_id) |source_id| {
            if (self.partitioned_links.contains(.{ .source_id = source_id, .target_id = split.node_id })) {
                self.dropped_count +|= 1;
                return;
            }
        }
        const target = self.routes.get(queued.base_uri) orelse {
            self.dropped_count +|= 1;
            return;
        };
        var response = try target.execute(self.alloc, queued.request);
        response.deinit(self.alloc);
        self.delivered_count +|= 1;
    }

    fn messageIndex(self: *const VirtualHttpNetwork, message_id: u64) ?usize {
        if (message_id == 0) return null;
        const sequence = message_id - 1;
        for (self.queued_requests.items, 0..) |queued, index| {
            if (queued.sequence == sequence) return index;
        }
        return null;
    }

    fn digestBytes(hash: *u64, bytes: []const u8) void {
        for (bytes) |byte| {
            hash.* ^= byte;
            hash.* *%= 0x100000001b3;
        }
    }

    fn nextDueIndex(self: *VirtualHttpNetwork) ?usize {
        if (self.release_policy == .random_by_seed) return self.nextRandomDueIndex();
        return self.nextFifoDueIndex();
    }

    fn nextFifoDueIndex(self: *const VirtualHttpNetwork) ?usize {
        var best_index: ?usize = null;
        for (self.queued_requests.items, 0..) |queued, index| {
            if (queued.due_tick > self.virtual_tick) continue;
            const best = best_index orelse {
                best_index = index;
                continue;
            };
            const best_queued = self.queued_requests.items[best];
            if (queued.due_tick < best_queued.due_tick or
                (queued.due_tick == best_queued.due_tick and queued.sequence < best_queued.sequence))
            {
                best_index = index;
            }
        }
        return best_index;
    }

    fn nextRandomDueIndex(self: *VirtualHttpNetwork) ?usize {
        var due_count: u32 = 0;
        for (self.queued_requests.items) |queued| {
            if (queued.due_tick <= self.virtual_tick) due_count += 1;
        }
        if (due_count == 0) return null;

        const chosen = self.release_prng.random().intRangeLessThan(u32, 0, due_count);
        var seen: u32 = 0;
        for (self.queued_requests.items, 0..) |queued, index| {
            if (queued.due_tick > self.virtual_tick) continue;
            if (seen == chosen) return index;
            seen += 1;
        }
        unreachable;
    }

    fn nextQueuedIndex(self: *const VirtualHttpNetwork) ?usize {
        var best_index: ?usize = null;
        for (self.queued_requests.items, 0..) |queued, index| {
            const best = best_index orelse {
                best_index = index;
                continue;
            };
            const best_queued = self.queued_requests.items[best];
            if (queued.due_tick < best_queued.due_tick or
                (queued.due_tick == best_queued.due_tick and queued.sequence < best_queued.sequence))
            {
                best_index = index;
            }
        }
        return best_index;
    }

    const SplitUri = struct {
        node_id: u64,
        base_uri: []const u8,
        path: []const u8,
    };

    fn splitVirtualUri(uri: []const u8) ?SplitUri {
        const scheme = "sim://";
        if (!std.mem.startsWith(u8, uri, scheme)) return null;
        const host_start = scheme.len;
        const node_prefix = "raft-node/";
        if (!std.mem.startsWith(u8, uri[host_start..], node_prefix)) return null;
        const node_start = host_start + node_prefix.len;
        const path_sep = std.mem.indexOfScalarPos(u8, uri, node_start, '/') orelse uri.len;
        if (path_sep == node_start) return null;
        const node_id = std.fmt.parseInt(u64, uri[node_start..path_sep], 10) catch return null;
        return .{
            .node_id = node_id,
            .base_uri = uri[0..path_sep],
            .path = if (path_sep < uri.len) uri[path_sep..] else "/",
        };
    }
};

test "virtual http network can partition and heal target nodes" {
    const RecordingExecutor = struct {
        count: u64 = 0,
        last_uri: []const u8 = "",

        fn executor(self: *@This()) transport.RequestExecutor {
            return .{
                .ptr = self,
                .vtable = &.{ .execute = execute },
            };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
            _ = alloc;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count +|= 1;
            self.last_uri = req.uri;
            return .{ .status = 200 };
        }
    };

    var network = VirtualHttpNetwork.init(std.testing.allocator);
    defer network.deinit();
    var target = RecordingExecutor{};
    try network.registerNode(7, target.executor());

    const executor = network.executor();
    var response = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    });
    defer response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 1), target.count);
    try std.testing.expectEqualStrings("/raft/v1/frame", target.last_uri);

    try network.partitionNode(7);
    try std.testing.expect(network.isPartitioned(7));
    try std.testing.expectError(error.VirtualNetworkPartitioned, executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    }));
    try std.testing.expectEqual(@as(u64, 1), network.dropped_count);

    network.healNode(7);
    try std.testing.expect(!network.isPartitioned(7));
    var healed_response = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7",
    });
    defer healed_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 2), target.count);
    try std.testing.expectEqualStrings("/", target.last_uri);

    try network.partitionLink(.{ .source_id = 1, .target_id = 7 });
    try std.testing.expect(network.isLinkPartitioned(.{ .source_id = 1, .target_id = 7 }));
    try std.testing.expectError(error.VirtualNetworkPartitioned, executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
        .source_node_id = 1,
    }));
    network.healLink(.{ .source_id = 1, .target_id = 7 });
    try std.testing.expect(!network.isLinkPartitioned(.{ .source_id = 1, .target_id = 7 }));

    network.dropNext();
    try std.testing.expectError(error.VirtualNetworkDropped, executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    }));
    try std.testing.expectEqual(@as(u64, 2), target.count);
    try std.testing.expectEqual(@as(u64, 3), network.dropped_count);

    network.delayNextTicks(9);
    var delayed_response = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    });
    defer delayed_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 9), network.virtual_tick);
    try std.testing.expectEqual(@as(u64, 1), network.delayed_count);
    try std.testing.expectEqual(@as(u64, 3), target.count);

    network.duplicateNext();
    var duplicated_response = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    });
    defer duplicated_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 1), network.duplicated_count);
    try std.testing.expectEqual(@as(u64, 5), target.count);

    try network.configureRandomDrop(.{ .seed = 0xA17F_7001, .numerator = 1, .denominator = 1 });
    try std.testing.expectError(error.VirtualNetworkDropped, executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    }));
    try std.testing.expectEqual(@as(u64, 4), network.dropped_count);
    try std.testing.expectEqual(@as(u64, 5), target.count);
    network.clearRandomDrop();
    var after_random_drop = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    });
    defer after_random_drop.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 6), target.count);

    network.useQueuedDelivery();
    network.delayNextTicks(3);
    var queued_response = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
    });
    defer queued_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), queued_response.status);
    try std.testing.expectEqual(@as(usize, 1), network.queuedCount());
    try std.testing.expectEqual(@as(u64, 6), target.count);
    try std.testing.expectEqual(@as(usize, 0), try network.advanceTicks(2));
    try std.testing.expectEqual(@as(u64, 6), target.count);
    try std.testing.expectEqual(@as(usize, 1), try network.advanceTicks(1));
    try std.testing.expectEqual(@as(usize, 0), network.queuedCount());
    try std.testing.expectEqual(@as(u64, 7), target.count);

    network.useRandomRelease(0xA17F_7002);
    var queued_a = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/a",
    });
    defer queued_a.deinit(std.testing.allocator);
    var queued_b = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/b",
    });
    defer queued_b.deinit(std.testing.allocator);
    var queued_c = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/c",
    });
    defer queued_c.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 3), network.queuedCount());
    try std.testing.expectEqual(@as(usize, 3), try network.runUntilIdle());
    try std.testing.expectEqual(@as(u64, 10), target.count);
    network.useFifoRelease();
}

test "virtual http network exposes selected message transitions" {
    const RecordingExecutor = struct {
        count: usize = 0,
        fn executor(self: *@This()) transport.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }
        fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: transport.HttpRequest) !transport.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count += 1;
            return .{ .status = 200 };
        }
    };
    var network = VirtualHttpNetwork.init(std.testing.allocator);
    defer network.deinit();
    network.useQueuedDelivery();
    var target = RecordingExecutor{};
    try network.registerNode(7, target.executor());
    network.delayNextTicks(2);
    var accepted = try network.executor().execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/frame",
        .source_node_id = 3,
        .body = "frame",
    });
    accepted.deinit(std.testing.allocator);

    const messages = try network.queuedMessages(std.testing.allocator);
    defer std.testing.allocator.free(messages);
    try std.testing.expectEqual(@as(usize, 1), messages.len);
    try std.testing.expectEqual(@as(u64, 1), messages[0].id);
    try std.testing.expectEqual(@as(u64, 2), messages[0].due_tick);
    try std.testing.expectEqual(@as(?u64, 3), messages[0].source_id);
    try std.testing.expectEqual(@as(u64, 7), messages[0].target_id);
    try std.testing.expectError(error.VirtualMessageNotDue, network.deliverMessage(messages[0].id));

    const duplicate_id = try network.duplicateMessage(messages[0].id);
    try std.testing.expectEqual(@as(u64, 2), duplicate_id);
    try network.dropMessage(duplicate_id);
    try network.delayMessage(messages[0].id, 3);
    const delayed = try network.queuedMessages(std.testing.allocator);
    defer std.testing.allocator.free(delayed);
    try std.testing.expectEqual(@as(u64, 5), delayed[0].due_tick);
    try network.releaseMessage(messages[0].id);
    try network.deliverMessage(messages[0].id);
    try std.testing.expectEqual(@as(usize, 1), target.count);
    try std.testing.expectEqual(@as(usize, 0), network.queuedCount());
    try std.testing.expectEqual(@as(u64, 2), network.delayed_count);
}

test "virtual http network models route reset burst and queue capacity faults" {
    const RecordingExecutor = struct {
        count: usize = 0,
        fn executor(self: *@This()) transport.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }
        fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: transport.HttpRequest) !transport.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count += 1;
            return .{ .status = 200 };
        }
    };

    var network = VirtualHttpNetwork.init(std.testing.allocator);
    defer network.deinit();
    var target = RecordingExecutor{};
    try network.registerNode(7, target.executor());
    const request = transport.HttpRequest{ .method = .POST, .uri = "sim://raft-node/7/raft/v1/frame" };

    try network.setRouteUnavailable(7);
    try std.testing.expect(network.isRouteUnavailable(7));
    try std.testing.expectError(error.VirtualNetworkRouteUnavailable, network.executor().execute(std.testing.allocator, request));
    network.restoreRoute(7);

    network.resetNext();
    try std.testing.expectError(error.VirtualNetworkConnectionReset, network.executor().execute(std.testing.allocator, request));
    network.dropBurst(2);
    try std.testing.expectError(error.VirtualNetworkDropped, network.executor().execute(std.testing.allocator, request));
    try std.testing.expectError(error.VirtualNetworkDropped, network.executor().execute(std.testing.allocator, request));
    var delivered = try network.executor().execute(std.testing.allocator, request);
    delivered.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), target.count);
    try std.testing.expectEqual(@as(u64, 1), network.unavailable_count);
    try std.testing.expectEqual(@as(u64, 1), network.reset_count);

    network.useQueuedDelivery();
    network.setQueueCapacity(1);
    var accepted = try network.executor().execute(std.testing.allocator, request);
    accepted.deinit(std.testing.allocator);
    try std.testing.expectError(error.VirtualNetworkQueueFull, network.executor().execute(std.testing.allocator, request));
    try std.testing.expectEqual(@as(u64, 1), network.saturated_count);
    network.setQueueCapacity(null);
    var accepted_after_heal = try network.executor().execute(std.testing.allocator, request);
    accepted_after_heal.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 2), try network.runUntilIdle());
    try std.testing.expectEqual(@as(usize, 3), target.count);
}

test "virtual http network bounds queued HTTP delivery and recovers its drain owner" {
    const vopr = @import("vopr");
    const io_http = @import("../common/http/io_http_executor.zig");
    // Native stack unwinding cannot cross VoprIo's switched fiber stacks.
    // Retain allocation/leak checking without collecting those stack traces.
    var checked_allocator: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer std.debug.assert(checked_allocator.deinit() == 0);
    const alloc = checked_allocator.allocator();
    var runtime = try vopr.vopr_io.VoprIo.init(.{});
    defer runtime.deinit();
    const io = runtime.io();
    const address: std.Io.net.IpAddress = .{ .ip4 = .loopback(31341) };
    // A listening peer that never accepts or responds exercises the actual
    // HTTP request watchdog, with every socket timeout disabled as in VOPR.
    var listener = try address.listen(io, .{});
    defer listener.deinit(io);
    var client = io_http.IoHttpExecutor.init(alloc, io, .{
        .connect_timeout_ms = 0,
        .read_timeout_ms = 0,
        .write_timeout_ms = 0,
    });
    defer client.deinit();
    var wire = transport.httpx_runtime.AbsoluteExecutor{
        .alloc = alloc,
        .base_uri = "http://127.0.0.1:31341",
        .inner = client.executor(),
    };
    var network = VirtualHttpNetwork.init(alloc);
    defer network.deinit();
    network.useQueuedDelivery();
    network.useSerializedDrains();
    try network.registerNode(7, wire.executor());
    var accepted = try network.executor().execute(alloc, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/batch",
        .timeout_ms = 5,
        .body = "queued-frame",
    });
    accepted.deinit(alloc);
    const Drain = struct {
        network: *VirtualHttpNetwork,
        done: bool = false,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            defer self.done = true;
            _ = self.network.drainDue(null) catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    var drain = Drain{ .network = &network };
    var future = io.async(Drain.run, .{&drain});
    defer {
        client.beginShutdown();
        _ = runtime.cancelAndDrainTasksForTeardown(alloc, 10_000) catch @panic("queued HTTP test cleanup failed");
        future.cancel(io);
    }
    var enabled: vopr.transition.List = .{};
    defer enabled.deinit(alloc);
    var events: vopr.event.Sink = .{};
    defer events.deinit(alloc);
    var choices = vopr.choice.PrefixedCooperativeSeeded.init(&.{}, 42);
    for (0..512) |turn| {
        if (drain.done) break;
        enabled.items.clearRetainingCapacity();
        try runtime.scheduler().enumerateReady(&enabled, alloc);
        try enabled.canonicalize();
        try std.testing.expect(enabled.items.items.len != 0);
        const selected = try choices.source().choose(.{
            .site_id = 1,
            .site_name = "queued-http-deadline",
            .occurrence = turn,
            .enabled = enabled.items.items,
        });
        try runtime.scheduler().executeReady(selected, &events, alloc);
    }
    try std.testing.expect(drain.done);
    try std.testing.expectEqual(error.Timeout, drain.failure.?);
    try std.testing.expectEqual(@as(i96, 5 * std.time.ns_per_ms), std.Io.Clock.awake.now(io).nanoseconds);
    try std.testing.expectEqual(@as(usize, 0), client.activeRequestCount());
    try std.testing.expect(!network.drain_in_progress.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), network.queuedCount());

    const Healthy = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: transport.HttpRequest) !transport.HttpResponse {
            return .{ .status = 204 };
        }
    };
    try network.registerNode(7, .{ .ptr = &network, .vtable = &.{ .execute = Healthy.execute } });
    var retry = try network.executor().execute(alloc, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/batch",
        .timeout_ms = 5,
        .body = "recovered-frame",
    });
    retry.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), try network.drainDue(null));
    try std.testing.expectEqual(@as(usize, 0), network.queuedCount());
    try runtime.ensureNoCapabilityViolation();
}

test "virtual http network delivers queued GET requests synchronously" {
    const RecordingExecutor = struct {
        count: u64 = 0,

        fn executor(self: *@This()) transport.RequestExecutor {
            return .{
                .ptr = self,
                .vtable = &.{ .execute = execute },
            };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count +|= 1;
            return .{
                .status = 200,
                .body = try alloc.dupe(u8, req.uri),
            };
        }
    };

    var network = VirtualHttpNetwork.init(std.testing.allocator);
    defer network.deinit();
    network.useQueuedDelivery();

    var target = RecordingExecutor{};
    try network.registerNode(7, target.executor());

    const executor = network.executor();
    var get_response = try executor.execute(std.testing.allocator, .{
        .method = .GET,
        .uri = "sim://raft-node/7/raft/v1/snapshot/fetch/snap-1",
    });
    defer get_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 200), get_response.status);
    try std.testing.expectEqualStrings("/raft/v1/snapshot/fetch/snap-1", get_response.body);
    try std.testing.expectEqual(@as(u64, 1), target.count);
    try std.testing.expectEqual(@as(usize, 0), network.queuedCount());

    var post_response = try executor.execute(std.testing.allocator, .{
        .method = .POST,
        .uri = "sim://raft-node/7/raft/v1/batch",
    });
    defer post_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), post_response.status);
    try std.testing.expectEqual(@as(u64, 1), target.count);
    try std.testing.expectEqual(@as(usize, 1), network.queuedCount());
}

fn sleepForNanos(delay_ns: u64) !void {
    var req = std.posix.timespec{
        .sec = @intCast(delay_ns / std.time.ns_per_s),
        .nsec = @intCast(delay_ns % std.time.ns_per_s),
    };
    while (true) switch (std.posix.errno(std.posix.system.nanosleep(&req, &req))) {
        .SUCCESS => return,
        .INTR => continue,
        else => |err| return std.posix.unexpectedErrno(err),
    };
}

pub const ManagedHostSimulation = struct {
    alloc: std.mem.Allocator,
    updates: *runtime_loop.MemoryUpdateSource,
    applier: metadata_apply.MetadataApplier,
    runtime: runtime_loop.ManagedHostRuntime,

    pub fn init(
        alloc: std.mem.Allocator,
        cfg: ManagedHostSimulationConfig,
        deps: ManagedHostSimulationDeps,
    ) !ManagedHostSimulation {
        const updates = try alloc.create(runtime_loop.MemoryUpdateSource);
        errdefer alloc.destroy(updates);
        updates.* = runtime_loop.MemoryUpdateSource.init(alloc);
        errdefer updates.deinit();

        return .{
            .alloc = alloc,
            .updates = updates,
            .applier = metadata_apply.MetadataApplier.init(updates.sink()),
            .runtime = try runtime_loop.ManagedHostRuntime.init(
                alloc,
                cfg.host,
                deps.host,
                cfg.service,
                deps.service,
                updates.source(),
                cfg.runtime,
            ),
        };
    }

    pub fn deinit(self: *ManagedHostSimulation) void {
        self.runtime.deinit();
        self.updates.deinit();
        self.alloc.destroy(self.updates);
        self.* = undefined;
    }

    pub fn apply(self: *ManagedHostSimulation, change: metadata_apply.AppliedMetadataChange) !void {
        try self.applier.apply(change);
    }

    pub fn applyBatch(self: *ManagedHostSimulation, changes: []const metadata_apply.AppliedMetadataChange) !void {
        try self.applier.applyBatch(changes);
    }

    pub fn stepOnce(self: *ManagedHostSimulation) !runtime_loop.RuntimeStepResult {
        return try self.runtime.stepOnce();
    }

    pub fn status(self: *ManagedHostSimulation, group_id: u64) host.HostedReplicaStatus {
        return self.runtime.svc.host.host.status(group_id);
    }

    pub fn metricsSnapshot(self: *ManagedHostSimulation) host.HostMetrics {
        return self.runtime.svc.host.host.metricsSnapshot();
    }

    pub fn listGroupIds(self: *ManagedHostSimulation, alloc: std.mem.Allocator) ![]u64 {
        return try self.runtime.svc.host.host.listGroupIds(alloc);
    }

    pub fn serviceMetrics(self: *ManagedHostSimulation) service.ManagedServiceMetrics {
        return self.runtime.svc.metrics;
    }

    pub fn pendingUpdates(self: *ManagedHostSimulation) usize {
        return self.runtime.svc.pending_updates.items.len;
    }

    pub fn campaignGroup(self: *ManagedHostSimulation, group_id: u64) !void {
        try self.runtime.svc.host.host.campaignGroup(group_id);
    }

    pub fn propose(self: *ManagedHostSimulation, group_id: u64, data: []const u8) !void {
        try self.runtime.svc.host.host.propose(group_id, data);
    }

    pub fn transferLeader(self: *ManagedHostSimulation, group_id: u64, transferee: u64) !void {
        try self.runtime.svc.host.host.transferLeader(group_id, transferee);
    }

    pub fn requestReadIndex(self: *ManagedHostSimulation, group_id: u64, request_ctx: []const u8) !void {
        try self.runtime.svc.requestReadIndex(group_id, request_ctx);
    }

    pub fn requestEnrichmentReadIndex(self: *ManagedHostSimulation, group_id: u64, kind: read_gate.EnrichmentReadKind) !void {
        try self.runtime.svc.requestEnrichmentReadIndex(group_id, kind, .read_index);
    }

    pub fn requestSearchReadIndex(self: *ManagedHostSimulation, group_id: u64) !void {
        try self.runtime.svc.requestSearchReadIndex(group_id);
    }

    pub fn requestSearchReadIndexForRequest(self: *ManagedHostSimulation, group_id: u64, req: db_types.SearchRequest) !void {
        try self.runtime.svc.requestSearchReadIndexForRequest(group_id, req);
    }

    pub fn enrichmentReadIndexes(self: *ManagedHostSimulation) read_gate.EnrichmentReadIndexRequester {
        return self.runtime.svc.enrichmentReadIndexes();
    }

    pub fn requestLookupReadIndex(self: *ManagedHostSimulation, group_id: u64) !void {
        try self.runtime.svc.requestLookupReadIndex(group_id);
    }

    pub fn requestLookupReadIndexForRequest(self: *ManagedHostSimulation, group_id: u64, key: []const u8, opts: db_types.LookupOptions) !void {
        try self.runtime.svc.requestLookupReadIndexForRequest(group_id, key, opts);
    }

    pub fn requestScanReadIndex(self: *ManagedHostSimulation, group_id: u64) !void {
        try self.runtime.svc.requestScanReadIndex(group_id);
    }

    pub fn requestScanReadIndexForRequest(
        self: *ManagedHostSimulation,
        group_id: u64,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
    ) !void {
        try self.runtime.svc.requestScanReadIndexForRequest(group_id, from_key, to_key, opts);
    }

    pub fn readIndex(self: *ManagedHostSimulation, group_id: u64, request_ctx: []const u8) !void {
        try self.requestReadIndex(group_id, request_ctx);
    }

    pub fn proposeConfChangeV2(self: *ManagedHostSimulation, group_id: u64, conf_change: raft_engine.core.ConfChangeV2) !void {
        try self.runtime.svc.host.host.proposeConfChangeV2(group_id, conf_change);
    }

    pub fn raftStatus(self: *ManagedHostSimulation, group_id: u64) ?@import("raft_engine").core.Status {
        return self.runtime.svc.host.host.raftStatus(group_id);
    }

    pub fn leaderId(self: *ManagedHostSimulation, group_id: u64) ?u64 {
        return self.runtime.svc.host.host.leaderId(group_id);
    }

    pub fn isLocalLeader(self: *ManagedHostSimulation, group_id: u64) bool {
        return self.runtime.svc.host.host.isLocalLeader(group_id);
    }
};

fn appliedChangeFromCommittedTransitionDelta(delta: metadata_mod.storage.raft_apply_store.CommittedTransitionDelta) metadata_apply.AppliedMetadataChange {
    return switch (delta) {
        .upsert_split => |record| .{ .upsert_split_transition = record },
        .remove_split => |transition_id| .{ .remove_split_transition = .{ .transition_id = transition_id } },
        .upsert_merge => |record| .{ .upsert_merge_transition = record },
        .remove_merge => |transition_id| .{ .remove_merge_transition = .{ .transition_id = transition_id } },
    };
}

pub const ManagedHttpHostSimulation = struct {
    alloc: std.mem.Allocator,
    updates: *runtime_loop.MemoryUpdateSource,
    applier: metadata_apply.MetadataApplier,
    backend_runtime: ?backend_runtime_mod.BackendRuntimeHandle = null,
    runtime: runtime_loop.ManagedHttpHostRuntime,
    virtual_base_uri: ?[]u8 = null,

    pub fn init(
        alloc: std.mem.Allocator,
        cfg: ManagedHttpHostSimulationConfig,
        deps: ManagedHttpHostSimulationDeps,
    ) !ManagedHttpHostSimulation {
        const updates = try alloc.create(runtime_loop.MemoryUpdateSource);
        errdefer alloc.destroy(updates);
        updates.* = runtime_loop.MemoryUpdateSource.init(alloc);
        errdefer updates.deinit();

        var host_deps = deps.host;
        var backend_runtime: ?backend_runtime_mod.BackendRuntimeHandle = if (deps.borrowed_io) |io|
            try backend_runtime_mod.BackendRuntimeHandle.init(alloc, .{
                .backend = .manual,
                .borrowed_io = .{
                    .general = io,
                    .raft_inbound = io,
                    .raft_outbound = io,
                },
            })
        else if (cfg.async_transport)
            try backend_runtime_mod.BackendRuntimeHandle.init(alloc, .{})
        else
            null;
        errdefer if (backend_runtime) |*runtime| runtime.deinit();
        if (backend_runtime) |*runtime| host_deps.http.backend_runtime = runtime.ptr();

        return .{
            .alloc = alloc,
            .updates = updates,
            .applier = metadata_apply.MetadataApplier.init(updates.sink()),
            .backend_runtime = backend_runtime,
            .runtime = try runtime_loop.ManagedHttpHostRuntime.init(
                alloc,
                cfg.host,
                host_deps,
                cfg.service,
                deps.service,
                updates.source(),
                cfg.runtime,
            ),
        };
    }

    pub fn deinit(self: *ManagedHttpHostSimulation) void {
        if (self.virtual_base_uri) |uri| self.alloc.free(uri);
        self.runtime.deinit();
        if (self.backend_runtime) |*runtime| runtime.deinit();
        self.updates.deinit();
        self.alloc.destroy(self.updates);
        self.* = undefined;
    }

    pub fn start(self: *ManagedHttpHostSimulation) !void {
        if (self.virtual_base_uri != null) return;
        try self.runtime.start();
    }

    pub fn stop(self: *ManagedHttpHostSimulation) void {
        if (self.virtual_base_uri != null) return;
        self.runtime.stop();
    }

    pub fn disableTransitionOps(self: *ManagedHttpHostSimulation) void {
        self.runtime.svc.disableTransitionOps();
    }

    pub fn baseUri(self: *ManagedHttpHostSimulation, alloc: std.mem.Allocator) ![]u8 {
        if (self.virtual_base_uri) |uri| return try alloc.dupe(u8, uri);
        return try self.runtime.baseUri(alloc);
    }

    fn useVirtualBaseUri(self: *ManagedHttpHostSimulation, node_id: u64) !void {
        if (self.virtual_base_uri) |uri| {
            self.alloc.free(uri);
            self.virtual_base_uri = null;
        }
        self.virtual_base_uri = try VirtualHttpNetwork.baseUri(self.alloc, node_id);
    }

    pub fn serverRequestExecutor(self: *ManagedHttpHostSimulation) transport.RequestExecutor {
        return self.runtime.svc.host.http_host.server.executor();
    }

    pub fn upsertPeerRoute(
        self: *ManagedHttpHostSimulation,
        group_id: u64,
        node_id: u64,
        endpoints: []const peer_resolver.PeerEndpoint,
    ) !usize {
        return try self.runtime.svc.host.http_host.upsertResolvedPeerEndpoints(group_id, node_id, endpoints);
    }

    pub fn removePeerRoute(self: *ManagedHttpHostSimulation, group_id: u64, node_id: u64) !bool {
        return try self.runtime.svc.host.http_host.removePeerRoute(group_id, node_id);
    }

    pub fn apply(self: *ManagedHttpHostSimulation, change: metadata_apply.AppliedMetadataChange) !void {
        try self.applier.apply(change);
    }

    pub fn applyBatch(self: *ManagedHttpHostSimulation, changes: []const metadata_apply.AppliedMetadataChange) !void {
        try self.applier.applyBatch(changes);
    }

    fn applyCommittedTransitionCommands(
        self: *ManagedHttpHostSimulation,
        group_id: u64,
        start_index: u64,
        commands: []const metadata_mod.TransitionCommand,
    ) !void {
        const metadata_store = self.runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        if (commands.len == 0) return;

        var encoded_commands = try self.alloc.alloc([]u8, commands.len);
        defer self.alloc.free(encoded_commands);
        var encoded_count: usize = 0;
        defer for (encoded_commands[0..encoded_count]) |encoded| self.alloc.free(encoded);

        var entries = try self.alloc.alloc(raft_engine.core.Entry, commands.len);
        defer self.alloc.free(entries);
        for (commands, 0..) |command, i| {
            const encoded = try metadata_mod.encodeTransitionCommand(self.alloc, command);
            encoded_commands[i] = encoded;
            encoded_count += 1;
            entries[i] = .{
                .term = 1,
                .index = start_index + i,
                .entry_type = .normal,
                .data = encoded,
            };
        }

        const entries_bytes = try raft_state_machine.encodeCommittedEntries(self.alloc, entries);
        defer self.alloc.free(entries_bytes);
        var outcome = try metadata_store.applyCommittedBatch(
            group_id,
            start_index + commands.len - 1,
            entries_bytes,
        );
        defer outcome.deinit();

        const changes = try self.alloc.alloc(metadata_apply.AppliedMetadataChange, outcome.transition_deltas.items.len);
        defer self.alloc.free(changes);
        for (outcome.transition_deltas.items, 0..) |delta, i| changes[i] = appliedChangeFromCommittedTransitionDelta(delta);
        if (changes.len > 0) try self.applier.applyBatch(changes);
    }

    fn retireRolledBackSplitTransition(
        self: *ManagedHttpHostSimulation,
        group_id: u64,
        start_index: u64,
        record: metadata_mod.SplitTransitionRecord,
    ) !void {
        std.debug.assert(record.rollback_reason != null);
        var terminal = record;
        terminal.phase = .rolled_back;
        try self.applyCommittedTransitionCommands(group_id, start_index, &.{
            .{ .upsert_split_transition = terminal },
            .{ .remove_split_transition = .{ .transition_id = record.transition_id } },
        });
    }

    fn retireRolledBackMergeTransition(
        self: *ManagedHttpHostSimulation,
        group_id: u64,
        start_index: u64,
        record: metadata_mod.MergeTransitionRecord,
    ) !void {
        std.debug.assert(record.rollback_reason != null);
        var terminal = record;
        terminal.phase = .rolled_back;
        try self.applyCommittedTransitionCommands(group_id, start_index, &.{
            .{ .upsert_merge_transition = terminal },
            .{ .remove_merge_transition = .{ .transition_id = record.transition_id } },
        });
    }

    pub fn stepOnce(self: *ManagedHttpHostSimulation) !runtime_loop.RuntimeStepResult {
        return try self.runtime.stepOnce();
    }

    pub fn status(self: *ManagedHttpHostSimulation, group_id: u64) host.HostedReplicaStatus {
        return self.runtime.svc.host.http_host.host.status(group_id);
    }

    pub fn metricsSnapshot(self: *ManagedHttpHostSimulation) host.HostMetrics {
        return self.runtime.svc.host.http_host.host.metricsSnapshot();
    }

    pub fn listGroupIds(self: *ManagedHttpHostSimulation, alloc: std.mem.Allocator) ![]u64 {
        return try self.runtime.svc.host.http_host.host.listGroupIds(alloc);
    }

    pub fn serviceMetrics(self: *ManagedHttpHostSimulation) service.ManagedServiceMetrics {
        return self.runtime.svc.metrics;
    }

    pub fn observeSplitTransition(self: *ManagedHttpHostSimulation, transition_id: u64) !?metadata_mod.SplitObservation {
        return try self.runtime.svc.observeSplitTransition(transition_id);
    }

    pub fn describeSplitTransition(self: *ManagedHttpHostSimulation, transition_id: u64) !?metadata_mod.SplitExecutionState {
        return try self.runtime.svc.describeSplitTransition(transition_id);
    }

    pub fn observeMergeTransition(self: *ManagedHttpHostSimulation, transition_id: u64) !?metadata_mod.MergeObservation {
        return try self.runtime.svc.observeMergeTransition(transition_id);
    }

    pub fn describeMergeTransition(self: *ManagedHttpHostSimulation, transition_id: u64) !?metadata_mod.MergeExecutionState {
        return try self.runtime.svc.describeMergeTransition(transition_id);
    }

    pub fn campaignGroup(self: *ManagedHttpHostSimulation, group_id: u64) !void {
        try self.runtime.svc.host.http_host.campaignGroup(group_id);
    }

    pub fn propose(self: *ManagedHttpHostSimulation, group_id: u64, data: []const u8) !void {
        try self.runtime.svc.host.http_host.propose(group_id, data);
    }

    pub fn transferLeader(self: *ManagedHttpHostSimulation, group_id: u64, transferee: u64) !void {
        try self.runtime.svc.host.http_host.transferLeader(group_id, transferee);
    }

    pub fn requestReadIndex(self: *ManagedHttpHostSimulation, group_id: u64, request_ctx: []const u8) !void {
        try self.runtime.svc.requestReadIndex(group_id, request_ctx);
    }

    pub fn requestEnrichmentReadIndex(self: *ManagedHttpHostSimulation, group_id: u64, kind: read_gate.EnrichmentReadKind) !void {
        try self.runtime.svc.requestEnrichmentReadIndex(group_id, kind, .read_index);
    }

    pub fn requestSearchReadIndex(self: *ManagedHttpHostSimulation, group_id: u64) !void {
        try self.runtime.svc.requestSearchReadIndex(group_id);
    }

    pub fn requestSearchReadIndexForRequest(self: *ManagedHttpHostSimulation, group_id: u64, req: db_types.SearchRequest) !void {
        try self.runtime.svc.requestSearchReadIndexForRequest(group_id, req);
    }

    pub fn enrichmentReadIndexes(self: *ManagedHttpHostSimulation) read_gate.EnrichmentReadIndexRequester {
        return self.runtime.svc.enrichmentReadIndexes();
    }

    pub fn requestLookupReadIndex(self: *ManagedHttpHostSimulation, group_id: u64) !void {
        try self.runtime.svc.requestLookupReadIndex(group_id);
    }

    pub fn requestLookupReadIndexForRequest(self: *ManagedHttpHostSimulation, group_id: u64, key: []const u8, opts: db_types.LookupOptions) !void {
        try self.runtime.svc.requestLookupReadIndexForRequest(group_id, key, opts);
    }

    pub fn requestScanReadIndex(self: *ManagedHttpHostSimulation, group_id: u64) !void {
        try self.runtime.svc.requestScanReadIndex(group_id);
    }

    pub fn requestScanReadIndexForRequest(
        self: *ManagedHttpHostSimulation,
        group_id: u64,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
    ) !void {
        try self.runtime.svc.requestScanReadIndexForRequest(group_id, from_key, to_key, opts);
    }

    pub fn readIndex(self: *ManagedHttpHostSimulation, group_id: u64, request_ctx: []const u8) !void {
        try self.requestReadIndex(group_id, request_ctx);
    }

    pub fn proposeConfChangeV2(self: *ManagedHttpHostSimulation, group_id: u64, conf_change: raft_engine.core.ConfChangeV2) !void {
        try self.runtime.svc.host.http_host.proposeConfChangeV2(group_id, conf_change);
    }

    pub fn raftStatus(self: *ManagedHttpHostSimulation, group_id: u64) ?@import("raft_engine").core.Status {
        return self.runtime.svc.host.http_host.raftStatus(group_id);
    }

    pub fn leaderId(self: *ManagedHttpHostSimulation, group_id: u64) ?u64 {
        return self.runtime.svc.host.http_host.leaderId(group_id);
    }

    pub fn isLocalLeader(self: *ManagedHttpHostSimulation, group_id: u64) bool {
        return self.runtime.svc.host.http_host.isLocalLeader(group_id);
    }
};

pub const ManagedHttpClusterSimulation = struct {
    alloc: std.mem.Allocator,
    network: *VirtualHttpNetwork,
    configs: []ManagedHttpHostSimulationConfig,
    deps: []ManagedHttpHostSimulationDeps,
    nodes: []ManagedHttpHostSimulation,
    node_live: []bool,
    started: bool = false,

    pub const Fault = union(enum) {
        partition_node: u64,
        partition_link: VirtualHttpNetwork.Link,
        route_unavailable: u64,
        drop_next,
        drop_burst: u32,
        reset_next,
        duplicate_next,
        delay_next_ticks: u64,
        queue_capacity: usize,
        clear_queue_capacity,
        random_drop: VirtualHttpNetwork.RandomDropConfig,
        clear_random_drop,
        release_fifo,
        release_random: u64,
    };

    pub const ProgressPredicate = *const fn (*ManagedHttpClusterSimulation, *anyopaque) anyerror!bool;

    pub fn init(
        alloc: std.mem.Allocator,
        configs: []const ManagedHttpHostSimulationConfig,
        deps: []const ManagedHttpHostSimulationDeps,
    ) !ManagedHttpClusterSimulation {
        if (configs.len != deps.len) return error.MismatchedClusterNodeCount;
        const network = try alloc.create(VirtualHttpNetwork);
        errdefer alloc.destroy(network);
        network.* = VirtualHttpNetwork.init(alloc);
        network.useQueuedDelivery();
        errdefer network.deinit();

        const owned_configs = try alloc.dupe(ManagedHttpHostSimulationConfig, configs);
        errdefer alloc.free(owned_configs);
        for (owned_configs) |*cfg| cfg.async_transport = false;
        const owned_deps = try alloc.dupe(ManagedHttpHostSimulationDeps, deps);
        errdefer alloc.free(owned_deps);
        for (owned_deps, owned_configs) |*dep, cfg| {
            dep.host.http.request_executor = network.executor();
            dep.host.http.listener_disabled = dep.borrowed_io != null;
            dep.service.transition_retry_clock = network.transitionRetryClock();
            const node_id = cfg.host.http.host.local_node_id;
            dep.service.transition_retry_jitter_salt = node_id ^ 0x7472_616e_7369_7469;
        }

        const nodes = try alloc.alloc(ManagedHttpHostSimulation, configs.len);
        errdefer alloc.free(nodes);
        const node_live = try alloc.alloc(bool, configs.len);
        errdefer alloc.free(node_live);
        @memset(node_live, false);

        var initialized: usize = 0;
        errdefer {
            var i: usize = initialized;
            while (i > 0) {
                i -= 1;
                nodes[i].deinit();
            }
        }

        for (owned_configs, owned_deps, 0..) |cfg, dep, i| {
            nodes[i] = try ManagedHttpHostSimulation.init(alloc, cfg, dep);
            initialized += 1;
            node_live[i] = true;
            const node_id = cfg.host.http.host.local_node_id;
            try nodes[i].useVirtualBaseUri(node_id);
            try network.registerNode(node_id, nodes[i].serverRequestExecutor());
        }

        return .{
            .alloc = alloc,
            .network = network,
            .configs = owned_configs,
            .deps = owned_deps,
            .nodes = nodes,
            .node_live = node_live,
        };
    }

    pub fn deinit(self: *ManagedHttpClusterSimulation) void {
        for (self.nodes, self.node_live) |*sim, live| if (live) sim.deinit();
        self.alloc.free(self.nodes);
        self.alloc.free(self.node_live);
        self.alloc.free(self.configs);
        self.alloc.free(self.deps);
        self.network.deinit();
        self.alloc.destroy(self.network);
        self.* = undefined;
    }

    pub fn startAll(self: *ManagedHttpClusterSimulation) !void {
        var started: usize = 0;
        errdefer {
            var i: usize = started;
            while (i > 0) {
                i -= 1;
                self.nodes[i].stop();
            }
        }

        for (self.nodes, self.node_live) |*sim, live| {
            if (!live) return error.SimulationNodeUnavailable;
            try sim.start();
            started += 1;
        }
        self.started = true;
    }

    pub fn stopAll(self: *ManagedHttpClusterSimulation) void {
        for (self.nodes, self.node_live) |*sim, live| if (live) sim.stop();
        self.started = false;
    }

    pub fn node(self: *ManagedHttpClusterSimulation, index: usize) *ManagedHttpHostSimulation {
        std.debug.assert(self.node_live[index]);
        return &self.nodes[index];
    }

    pub fn stepAll(self: *ManagedHttpClusterSimulation) !void {
        for (self.node_live) |live| if (!live) return error.SimulationNodeUnavailable;
        _ = try self.network.drainDue(null);
        for (self.nodes, self.node_live) |*sim, live| {
            std.debug.assert(live);
            _ = try sim.stepOnce();
            _ = try self.network.drainDue(null);
        }
        _ = try self.network.advanceTicks(1);
    }

    pub fn step(self: *ManagedHttpClusterSimulation) !void {
        try self.stepAll();
    }

    pub fn runUntil(
        self: *ManagedHttpClusterSimulation,
        max_rounds: usize,
        context: *anyopaque,
        predicate: ProgressPredicate,
    ) !bool {
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            if (try predicate(self, context)) return true;
            try self.step();
        }
        return try predicate(self, context);
    }

    pub fn assertProgress(
        self: *ManagedHttpClusterSimulation,
        label: []const u8,
        max_rounds: usize,
        context: *anyopaque,
        predicate: ProgressPredicate,
    ) !void {
        if (try self.runUntil(max_rounds, context, predicate)) return;
        std.debug.print("metadata cluster sim progress timeout label={s} rounds={d}\n", .{ label, max_rounds });
        return error.SimulationProgressTimeout;
    }

    pub fn inject(self: *ManagedHttpClusterSimulation, fault: Fault) !void {
        switch (fault) {
            .partition_node => |node_id| try self.network.partitionNode(node_id),
            .partition_link => |link| try self.network.partitionLink(link),
            .route_unavailable => |node_id| try self.network.setRouteUnavailable(node_id),
            .drop_next => self.network.dropNext(),
            .drop_burst => |count| self.network.dropBurst(count),
            .reset_next => self.network.resetNext(),
            .duplicate_next => self.network.duplicateNext(),
            .delay_next_ticks => |ticks| self.network.delayNextTicks(ticks),
            .queue_capacity => |capacity| self.network.setQueueCapacity(capacity),
            .clear_queue_capacity => self.network.setQueueCapacity(null),
            .random_drop => |cfg| try self.network.configureRandomDrop(cfg),
            .clear_random_drop => self.network.clearRandomDrop(),
            .release_fifo => self.network.useFifoRelease(),
            .release_random => |seed| self.network.useRandomRelease(seed),
        }
    }

    pub fn heal(self: *ManagedHttpClusterSimulation, fault: Fault) void {
        switch (fault) {
            .partition_node => |node_id| self.network.healNode(node_id),
            .partition_link => |link| self.network.healLink(link),
            .route_unavailable => |node_id| self.network.restoreRoute(node_id),
            .drop_next, .drop_burst, .reset_next, .duplicate_next, .delay_next_ticks => self.network.clearOneShotFaults(),
            .queue_capacity, .clear_queue_capacity => self.network.setQueueCapacity(null),
            .random_drop, .clear_random_drop => self.network.clearRandomDrop(),
            .release_fifo, .release_random => self.network.useFifoRelease(),
        }
    }

    pub fn healAll(self: *ManagedHttpClusterSimulation) void {
        self.network.clearOneShotFaults();
        self.network.clearRandomDrop();
        self.network.setQueueCapacity(null);
        self.network.useFifoRelease();
        self.network.healAll();
    }

    pub fn restartNode(self: *ManagedHttpClusterSimulation, index: usize) !void {
        if (index >= self.nodes.len) return error.InvalidNodeIndex;
        const node_id = self.configs[index].host.http.host.local_node_id;
        self.network.unregisterNode(node_id);
        if (self.node_live[index]) {
            if (self.started) self.nodes[index].stop();
            self.nodes[index].deinit();
            self.node_live[index] = false;
        }
        var cfg = self.configs[index];
        cfg.async_transport = false;
        self.nodes[index] = try ManagedHttpHostSimulation.init(self.alloc, cfg, self.deps[index]);
        self.node_live[index] = true;
        errdefer {
            self.network.unregisterNode(node_id);
            self.node_live[index] = false;
            self.nodes[index].deinit();
        }
        try self.nodes[index].useVirtualBaseUri(node_id);
        try self.network.registerNode(node_id, self.nodes[index].serverRequestExecutor());
        if (self.started) try self.nodes[index].start();
    }

    pub fn waitForLeader(self: *ManagedHttpClusterSimulation, group_id: u64, max_rounds: usize) !?u64 {
        const Context = struct {
            group_id: u64,
            leader_id: ?u64 = null,

            fn done(cluster: *ManagedHttpClusterSimulation, ptr: *anyopaque) !bool {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                for (cluster.nodes, cluster.node_live) |*sim, live| {
                    if (!live) continue;
                    if (sim.raftStatus(ctx.group_id)) |status| {
                        if (status.soft.role == .leader) {
                            ctx.leader_id = status.id;
                            return true;
                        }
                    }
                }
                return false;
            }
        };

        var ctx = Context{ .group_id = group_id };
        if (try self.runUntil(max_rounds, &ctx, Context.done)) return ctx.leader_id;
        return null;
    }

    pub fn waitForLeaderId(
        self: *ManagedHttpClusterSimulation,
        group_id: u64,
        expected_leader_id: u64,
        max_rounds: usize,
    ) !bool {
        const Context = struct {
            group_id: u64,
            expected_leader_id: u64,

            fn done(cluster: *ManagedHttpClusterSimulation, ptr: *anyopaque) !bool {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                for (cluster.nodes, cluster.node_live) |*sim, live| {
                    if (!live) continue;
                    if (sim.raftStatus(ctx.group_id)) |status| {
                        if (status.soft.role == .leader and status.id == ctx.expected_leader_id) return true;
                    }
                }
                return false;
            }
        };

        var ctx = Context{ .group_id = group_id, .expected_leader_id = expected_leader_id };
        return try self.runUntil(max_rounds, &ctx, Context.done);
    }

    pub fn waitForLastIndex(
        self: *ManagedHttpClusterSimulation,
        store: *raft_engine.core.MemoryStorage,
        target_index: u64,
        max_rounds: usize,
    ) !bool {
        const Context = struct {
            store: *raft_engine.core.MemoryStorage,
            target_index: u64,

            fn done(_: *ManagedHttpClusterSimulation, ptr: *anyopaque) !bool {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                return (try ctx.store.storage().lastIndex()) >= ctx.target_index;
            }
        };

        var ctx = Context{ .store = store, .target_index = target_index };
        return try self.runUntil(max_rounds, &ctx, Context.done);
    }

    pub fn validateMirroredMergePair(
        self: *ManagedHttpClusterSimulation,
        donor: data_mod.MergeTransitionStatus,
        receiver: data_mod.MergeTransitionStatus,
    ) transition_checker.MergeTransitionCheckError!void {
        _ = self;
        try transition_checker.validateMirroredMergePair(donor, receiver);
    }

    pub fn validateSplitTransitionEnrichment(
        self: *ManagedHttpClusterSimulation,
        status: data_mod.SplitTransitionStatus,
        destination_owns_transition_range: bool,
    ) transition_checker.TransitionEnrichmentCheckError!void {
        _ = self;
        try transition_checker.validateSplitEnrichment(status, destination_owns_transition_range);
    }

    pub fn validateMergeTransitionEnrichment(
        self: *ManagedHttpClusterSimulation,
        donor: data_mod.MergeTransitionStatus,
        receiver: data_mod.MergeTransitionStatus,
        donor_owns_merged_range: bool,
        receiver_owns_merged_range: bool,
    ) transition_checker.TransitionEnrichmentCheckError!void {
        _ = self;
        try transition_checker.validateMergeEnrichment(
            donor,
            receiver,
            donor_owns_merged_range,
            receiver_owns_merged_range,
        );
    }

    pub fn driveSplitTransition(
        self: *ManagedHttpClusterSimulation,
        runtime: transition_runtime_mod.TransitionRuntime,
        record: *metadata_mod.SplitTransitionRecord,
        max_rounds: usize,
    ) !void {
        var rounds: usize = 0;
        var runtime_mut = runtime;
        const metadata_runtime = runtime_mut.metadataRuntime();
        while (rounds < max_rounds and record.phase != .finalized and record.phase != .rolled_back) : (rounds += 1) {
            _ = try metadata_mod.TransitionDriver.stepSplit(metadata_runtime, record);
            try self.stepAll();
        }
    }

    pub fn driveMergeTransition(
        self: *ManagedHttpClusterSimulation,
        runtime: transition_runtime_mod.TransitionRuntime,
        record: *metadata_mod.MergeTransitionRecord,
        max_rounds: usize,
    ) !void {
        var rounds: usize = 0;
        var runtime_mut = runtime;
        const metadata_runtime = runtime_mut.metadataRuntime();
        while (rounds < max_rounds and record.phase != .finalized and record.phase != .rolled_back) : (rounds += 1) {
            _ = try metadata_mod.TransitionDriver.stepMerge(metadata_runtime, record);
            try self.stepAll();
        }
    }
};

fn splitTransitionInactive(observation: ?metadata_mod.SplitObservation) bool {
    const observed = observation orelse return true;
    return switch (observed.status.phase) {
        .finalized, .rolled_back => true,
        else => false,
    };
}

fn mergeTransitionInactive(observation: ?metadata_mod.MergeObservation) bool {
    const observed = observation orelse return true;
    return switch (observed.receiver.phase) {
        .finalized, .rolled_back => true,
        else => false,
    };
}

fn expectSplitTransitionInactive(cluster: *ManagedHttpClusterSimulation, node_index: usize, transition_id: u64) !void {
    try std.testing.expect(splitTransitionInactive(try cluster.node(node_index).observeSplitTransition(transition_id)));
}

fn expectMergeTransitionInactive(cluster: *ManagedHttpClusterSimulation, node_index: usize, transition_id: u64) !void {
    try std.testing.expect(mergeTransitionInactive(try cluster.node(node_index).observeMergeTransition(transition_id)));
}

const StorageRecorder = struct {
    alloc: std.mem.Allocator,
    stores: std.AutoHashMapUnmanaged(u64, *raft_engine.core.MemoryStorage) = .empty,

    pub fn deinit(self: *StorageRecorder) void {
        self.stores.deinit(self.alloc);
        self.* = undefined;
    }

    fn registerStore(self: *StorageRecorder, group_id: u64, store: *raft_engine.core.MemoryStorage) !void {
        try self.stores.put(self.alloc, group_id, store);
    }

    fn iface(self: *StorageRecorder) raft_engine.runtime.storage_iface.GroupStorage {
        return .{
            .ptr = self,
            .vtable = &.{
                .persist_ready = persistReady,
                .compact_snapshot = compactSnapshot,
            },
        };
    }

    fn persistReady(ptr: *anyopaque, group_id: u64, ready: raft_engine.core.Ready) !void {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        const store = self.stores.get(group_id) orelse return error.UnknownGroup;
        if (ready.snapshot) |snapshot| try store.applySnapshot(snapshot);
        if (ready.hard_state) |hard_state| store.setHardState(hard_state);
        if (ready.conf_state) |conf_state| try store.setConfState(conf_state);
        if (ready.entries.len > 0) try store.append(ready.entries);
    }

    fn compactSnapshot(ptr: *anyopaque, group_id: u64, snapshot: raft_engine.core.types.Snapshot, compact_index: u64) !void {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        const store = self.stores.get(group_id) orelse return error.UnknownGroup;
        try store.compactToSnapshot(snapshot, compact_index);
    }
};

pub const SimulationDescriptorFactory = struct {
    alloc: std.mem.Allocator,
    store: *raft_engine.core.MemoryStorage,
    peers: []const raft_engine.core.types.NodeId,
    fetch_from: ?u64 = null,
    fetch_snapshot_id: ?[]const u8 = null,
    fetch_uri: ?[]const u8 = null,

    pub fn iface(self: *@This()) host.ReplicaDescriptorFactory {
        return .{
            .ptr = self,
            .vtable = &.{
                .build_descriptor = buildDescriptor,
                .free_descriptor = freeDescriptor,
            },
        };
    }

    fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, self.peers);
        errdefer self.alloc.free(peers);

        const desc = raft_engine.runtime.ReplicaDescriptor{
            .group = .{
                .group_id = record.group_id,
                .local_node_id = record.local_node_id,
                .raft_config = .{
                    .id = record.local_node_id,
                    .group_id = record.group_id,
                    .peers = peers[0..],
                    .election_tick = 5,
                    .heartbeat_tick = 1,
                    .pre_vote = false,
                    .check_quorum = true,
                },
                .storage = self.store.storage(),
            },
            .bootstrap = switch (record.bootstrap_mode) {
                .quepaxa_genesis => unreachable,
                .empty => .empty,
                .persisted => .persisted,
                .native_raft_return => return error.ReplicaAdmissionRejected,
                .fetch_snapshot => blk: {
                    if (record.snapshot_bootstrap) |pin| break :blk .{ .fetch_snapshot = try pin.toRuntime(self.alloc) };
                    const from = self.fetch_from orelse return error.MissingSnapshotBootstrap;
                    const snapshot_id = self.fetch_snapshot_id orelse return error.MissingSnapshotBootstrap;
                    const uri = self.fetch_uri orelse return error.MissingSnapshotBootstrap;
                    break :blk .{
                        .fetch_snapshot = .{
                            .from = from,
                            .locator = .{
                                .snapshot_id = try self.alloc.dupe(u8, snapshot_id),
                                .uri = try self.alloc.dupe(u8, uri),
                            },
                            .fetch_immediately = true,
                        },
                    };
                },
            },
        };
        return desc;
    }

    fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        _ = alloc;
        self.alloc.free(desc.group.raft_config.peers);
        switch (desc.bootstrap) {
            .empty, .persisted => {},
            .fetch_snapshot => |*snapshot| {
                if (snapshot.locator.snapshot_id.len > 0) self.alloc.free(snapshot.locator.snapshot_id);
                if (snapshot.locator.uri.len > 0) self.alloc.free(snapshot.locator.uri);
            },
        }
    }
};

fn stepHttpPair(a: *ManagedHttpHostSimulation, b: *ManagedHttpHostSimulation) !void {
    _ = try a.stepOnce();
    _ = try b.stepOnce();
}

fn waitForLeader(
    a: *ManagedHttpHostSimulation,
    b: *ManagedHttpHostSimulation,
    group_id: u64,
    max_rounds: usize,
) !?u64 {
    var i: usize = 0;
    while (i < max_rounds) : (i += 1) {
        try stepHttpPair(a, b);
        try sleepForNanos(std.time.ns_per_ms);
        if (a.raftStatus(group_id)) |status| {
            if (status.soft.role == .leader) return status.id;
        }
        if (b.raftStatus(group_id)) |status| {
            if (status.soft.role == .leader) return status.id;
        }
    }
    return null;
}

fn waitForLastIndex(
    a: *ManagedHttpHostSimulation,
    b: *ManagedHttpHostSimulation,
    store: *raft_engine.core.MemoryStorage,
    target_index: u64,
    max_rounds: usize,
) !bool {
    var i: usize = 0;
    while (i < max_rounds) : (i += 1) {
        if (try store.storage().lastIndex() >= target_index) return true;
        try stepHttpPair(a, b);
        try sleepForNanos(std.time.ns_per_ms);
    }
    return (try store.storage().lastIndex()) >= target_index;
}

fn waitForLastIndexInCluster(
    cluster: *ManagedHttpClusterSimulation,
    store: *raft_engine.core.MemoryStorage,
    target_index: u64,
    max_rounds: usize,
) !bool {
    var i: usize = 0;
    while (i < max_rounds) : (i += 1) {
        if (try store.storage().lastIndex() >= target_index) return true;
        try cluster.stepAll();
    }
    return (try store.storage().lastIndex()) >= target_index;
}

fn waitForSnapshotIndexInCluster(
    cluster: *ManagedHttpClusterSimulation,
    store: *raft_engine.core.MemoryStorage,
    target_index: u64,
    max_rounds: usize,
) !bool {
    var i: usize = 0;
    while (i < max_rounds) : (i += 1) {
        var snapshot = try store.storage().snapshot(std.testing.allocator);
        const reached = snapshot.metadata.index >= target_index;
        snapshot.deinit(std.testing.allocator);
        if (reached) return true;
        try cluster.stepAll();
    }
    var snapshot = try store.storage().snapshot(std.testing.allocator);
    defer snapshot.deinit(std.testing.allocator);
    return snapshot.metadata.index >= target_index;
}

fn waitForCommitIndex(
    sim: *ManagedHostSimulation,
    group_id: u64,
    target_index: u64,
    max_rounds: usize,
) !bool {
    var i: usize = 0;
    while (i < max_rounds) : (i += 1) {
        if (sim.raftStatus(group_id)) |status| {
            if (status.hard.commit_index >= target_index) return true;
        }
        _ = try sim.stepOnce();
    }
    if (sim.raftStatus(group_id)) |status| return status.hard.commit_index >= target_index;
    return false;
}

fn waitForCommitIndexInCluster(
    cluster: *ManagedHttpClusterSimulation,
    node_index: usize,
    group_id: u64,
    target_index: u64,
    max_rounds: usize,
) !bool {
    var i: usize = 0;
    while (i < max_rounds) : (i += 1) {
        if (cluster.node(node_index).raftStatus(group_id)) |status| {
            if (status.hard.commit_index >= target_index) return true;
        }
        try cluster.stepAll();
    }
    if (cluster.node(node_index).raftStatus(group_id)) |status| return status.hard.commit_index >= target_index;
    return false;
}

fn waitForAppliedIndexInCluster(
    cluster: *ManagedHttpClusterSimulation,
    node_index: usize,
    group_id: u64,
    target_index: u64,
    max_rounds: usize,
) !bool {
    var i: usize = 0;
    while (i < max_rounds) : (i += 1) {
        if (cluster.node(node_index).raftStatus(group_id)) |status| {
            if (status.applied_index >= target_index) return true;
        }
        try cluster.stepAll();
    }
    if (cluster.node(node_index).raftStatus(group_id)) |status| return status.applied_index >= target_index;
    return false;
}

test "managed host simulation drives add and peer refresh through deterministic steps" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{ record.local_node_id, 2 });
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
        .host = .{ .host = .{ .local_node_id = 1 } },
    }, .{
        .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
    });
    defer sim.deinit();

    try sim.applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{
                    .group_id = 1201,
                    .replica_id = 11,
                    .local_node_id = 1,
                },
                .peer_node_ids = &.{2},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 1201,
                .node_id = 2,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = "http://n2:9010",
                        .metadata = "",
                    },
                },
            },
        },
    });

    try std.testing.expectEqual(@as(usize, 0), sim.pendingUpdates());
    const result = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 2), result.drained_updates);
    try std.testing.expectEqual(@as(usize, 1), result.reconcile.ensured);
    try std.testing.expectEqual(@as(usize, 1), result.reconcile.refreshed_peers);
    try std.testing.expectEqual(.active, sim.status(1201));
    try std.testing.expectEqual(@as(usize, 2), sim.serviceMetrics().applied_updates);

    const metrics = sim.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), metrics.ensure_replica_calls);
    try std.testing.expectEqual(@as(usize, 1), metrics.endpoint_refreshes);

    const groups = try sim.listGroupIds(std.testing.allocator);
    defer std.testing.allocator.free(groups);
    try std.testing.expectEqualSlices(u64, &.{1201}, groups);
}

test "managed host simulation removes routes and replicas across deterministic steps" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{ record.local_node_id, 2 });
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
        .host = .{ .host = .{ .local_node_id = 1 } },
    }, .{
        .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
    });
    defer sim.deinit();

    try sim.applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{
                    .group_id = 1301,
                    .replica_id = 13,
                    .local_node_id = 1,
                },
                .peer_node_ids = &.{2},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 1301,
                .node_id = 2,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = "http://n2:9020",
                        .metadata = "",
                    },
                },
            },
        },
    });
    _ = try sim.stepOnce();

    try sim.applyBatch(&.{
        .{
            .remove_peer_route = .{
                .group_id = 1301,
                .node_id = 2,
            },
        },
        .{
            .remove_replica_intent = .{
                .group_id = 1301,
            },
        },
    });

    const result = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 2), result.drained_updates);
    try std.testing.expectEqual(@as(usize, 1), result.reconcile.removed);
    try std.testing.expectEqual(.absent, sim.status(1301));

    const metrics = sim.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), metrics.endpoint_removals);
    try std.testing.expectEqual(@as(usize, 1), metrics.remove_replica_calls);
}

test "managed host simulation restores through both raft state backends" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    const BackingCase = struct {
        backend: host.ReplicaStateBackend,
        label: []const u8,
    };
    const cases = [_]BackingCase{
        .{ .backend = .file_image, .label = "file-image" },
        .{ .backend = .wal, .label = "wal" },
    };

    for (cases, 0..) |case_cfg, case_index| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();

        const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/sim-{s}", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_root);
        const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/sim-{s}/catalog.txt", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_catalog_path);

        var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer dummy_store.deinit();
        var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

        const group_id: u64 = 1500 + case_index + 1;

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try sim.apply(.{
                .upsert_replica_intent = .{
                    .record = .{
                        .group_id = group_id,
                        .replica_id = 1,
                        .local_node_id = 1,
                        .bootstrap_mode = .persisted,
                    },
                    .peer_node_ids = &.{},
                },
            });
            _ = try sim.stepOnce();
            try sim.campaignGroup(group_id);
            _ = try sim.stepOnce();
            try sim.propose(group_id, "before-restart");
            try std.testing.expect(try waitForCommitIndex(&sim, group_id, 2, 32));
        }

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try std.testing.expectEqual(.active, sim.status(group_id));
            const baseline_commit = if (sim.raftStatus(group_id)) |status|
                status.hard.commit_index
            else
                return error.MissingRaftStatus;
            try std.testing.expect(baseline_commit >= 1);

            try sim.campaignGroup(group_id);
            _ = try sim.stepOnce();
            try sim.propose(group_id, "after-restart");
            try std.testing.expect(try waitForCommitIndex(&sim, group_id, baseline_commit + 1, 32));
        }
    }
}

test "managed host simulation keeps WAL replay debt bounded across repeated proposals" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/sim-wal-bounded-replay-debt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/sim-wal-bounded-replay-debt/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);

    var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer dummy_store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

    const group_id: u64 = 1550;
    const checkpoint_threshold: usize = 4;

    var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .host = .{
                .local_node_id = 1,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
                .replica_state_backend = .wal,
            },
            .wal_replica_state = .{
                .checkpoint_replay_records_threshold = checkpoint_threshold,
                .checkpoint_replay_bytes_threshold = 0,
            },
        },
    }, .{
        .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_replica_intent = .{
            .record = .{
                .group_id = group_id,
                .replica_id = 1,
                .local_node_id = 1,
                .bootstrap_mode = .persisted,
            },
            .peer_node_ids = &.{},
        },
    });
    _ = try sim.stepOnce();
    try sim.campaignGroup(group_id);
    _ = try sim.stepOnce();

    var proposal_index: usize = 0;
    while (proposal_index < 12) : (proposal_index += 1) {
        const payload = try std.fmt.allocPrint(std.testing.allocator, "proposal-{d}", .{proposal_index});
        defer std.testing.allocator.free(payload);

        const before = sim.raftStatus(group_id) orelse return error.MissingRaftStatus;
        try sim.propose(group_id, payload);
        try std.testing.expect(try waitForCommitIndex(&sim, group_id, before.hard.commit_index + 1, 32));
    }

    const provider = sim.runtime.svc.host.owned_wal_replica_provider orelse return error.TestExpectedEqual;
    const state = provider.stateForGroup(group_id) orelse return error.TestExpectedEqual;
    const stats = state.statsSnapshot();
    try std.testing.expect(stats.replay_debt_records < checkpoint_threshold);

    const wal_entries = try state.wal.iterateFrom(std.testing.allocator, 1);
    defer {
        for (wal_entries) |entry| std.testing.allocator.free(@constCast(entry.data));
        std.testing.allocator.free(wal_entries);
    }
    try std.testing.expect(wal_entries.len <= checkpoint_threshold);
}

test "managed host simulation persists replica removal across restart for both raft state backends" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    const BackingCase = struct {
        backend: host.ReplicaStateBackend,
        label: []const u8,
    };
    const cases = [_]BackingCase{
        .{ .backend = .file_image, .label = "file-image-remove" },
        .{ .backend = .wal, .label = "wal-remove" },
    };

    for (cases) |case_cfg| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();

        const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_root);
        const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}/catalog.txt", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_catalog_path);

        var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer dummy_store.deinit();
        var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try sim.apply(.{
                .upsert_replica_intent = .{
                    .record = .{
                        .group_id = 1601,
                        .replica_id = 1,
                        .local_node_id = 1,
                    },
                    .peer_node_ids = &.{},
                },
            });
            _ = try sim.stepOnce();
            try std.testing.expectEqual(.active, sim.status(1601));

            try sim.apply(.{ .remove_replica_intent = .{ .group_id = 1601 } });
            _ = try sim.stepOnce();
            try std.testing.expectEqual(.absent, sim.status(1601));
        }

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try std.testing.expectEqual(.absent, sim.status(1601));
            const groups = try sim.listGroupIds(std.testing.allocator);
            defer std.testing.allocator.free(groups);
            try std.testing.expectEqual(@as(usize, 0), groups.len);
        }
    }
}

test "managed host simulation drops queued metadata updates across restart for both raft state backends" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    const BackingCase = struct {
        backend: host.ReplicaStateBackend,
        label: []const u8,
    };
    const cases = [_]BackingCase{
        .{ .backend = .file_image, .label = "file-image-queued-intent" },
        .{ .backend = .wal, .label = "wal-queued-intent" },
    };

    for (cases) |case_cfg| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();

        const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_root);
        const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}/catalog.txt", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_catalog_path);

        var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer dummy_store.deinit();
        var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try sim.apply(.{
                .upsert_replica_intent = .{
                    .record = .{
                        .group_id = 1701,
                        .replica_id = 1,
                        .local_node_id = 1,
                    },
                    .peer_node_ids = &.{},
                },
            });
            try std.testing.expectEqual(.absent, sim.status(1701));
            const groups = try sim.listGroupIds(std.testing.allocator);
            defer std.testing.allocator.free(groups);
            try std.testing.expectEqual(@as(usize, 0), groups.len);
        }

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try std.testing.expectEqual(.absent, sim.status(1701));
            try std.testing.expectEqual(@as(usize, 0), sim.pendingUpdates());
            const groups = try sim.listGroupIds(std.testing.allocator);
            defer std.testing.allocator.free(groups);
            try std.testing.expectEqual(@as(usize, 0), groups.len);
        }
    }
}

test "managed host simulation does not persist proposals before a runtime round across both raft state backends" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    const BackingCase = struct {
        backend: host.ReplicaStateBackend,
        label: []const u8,
    };
    const cases = [_]BackingCase{
        .{ .backend = .file_image, .label = "file-image-unpersisted-proposal" },
        .{ .backend = .wal, .label = "wal-unpersisted-proposal" },
    };

    for (cases) |case_cfg| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();

        const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_root);
        const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}/catalog.txt", .{ tmp.sub_path, case_cfg.label });
        defer std.testing.allocator.free(replica_catalog_path);

        var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer dummy_store.deinit();
        var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

        const group_id: u64 = 1801;
        var baseline_commit: u64 = 0;

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try sim.apply(.{
                .upsert_replica_intent = .{
                    .record = .{
                        .group_id = group_id,
                        .replica_id = 1,
                        .local_node_id = 1,
                    },
                    .peer_node_ids = &.{},
                },
            });
            _ = try sim.stepOnce();
            try sim.campaignGroup(group_id);
            _ = try sim.stepOnce();

            baseline_commit = if (sim.raftStatus(group_id)) |status|
                status.hard.commit_index
            else
                return error.MissingRaftStatus;
            try std.testing.expect(baseline_commit >= 1);

            try sim.propose(group_id, "not-yet-persisted");
        }

        {
            var sim = try ManagedHostSimulation.init(std.testing.allocator, .{
                .host = .{ .host = .{
                    .local_node_id = 1,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                    .replica_state_backend = case_cfg.backend,
                } },
            }, .{
                .host = .{ .host = .{ .descriptor_factory = factory.iface() } },
            });
            defer sim.deinit();

            try std.testing.expectEqual(.active, sim.status(group_id));
            const restored_commit = if (sim.raftStatus(group_id)) |status|
                status.hard.commit_index
            else
                return error.MissingRaftStatus;
            try std.testing.expectEqual(baseline_commit, restored_commit);

            try sim.campaignGroup(group_id);
            _ = try sim.stepOnce();
            try sim.propose(group_id, "persisted-after-restart");
            try std.testing.expect(try waitForCommitIndex(&sim, group_id, baseline_commit + 1, 32));
        }
    }
}

test "managed http host simulation starts listener and applies deterministic metadata updates" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{ record.local_node_id, 2 });
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-sim-snaps", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{
                    .snapshot = .{ .root_dir = root_dir },
                },
            },
        },
    }, .{
        .host = .{ .http = .{ .host = .{ .descriptor_factory = factory.iface() } } },
    });
    defer sim.deinit();

    try sim.start();
    defer sim.stop();

    const base_uri = try sim.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);
    try std.testing.expect(std.mem.startsWith(u8, base_uri, "http://127.0.0.1:"));

    try sim.applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{
                    .group_id = 1401,
                    .replica_id = 14,
                    .local_node_id = 1,
                },
                .peer_node_ids = &.{2},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 1401,
                .node_id = 2,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = base_uri,
                        .metadata = "",
                    },
                },
            },
        },
    });

    const result = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 2), result.drained_updates);
    try std.testing.expectEqual(@as(usize, 1), result.reconcile.ensured);
    try std.testing.expectEqual(@as(usize, 1), result.reconcile.refreshed_peers);
    try std.testing.expectEqual(.active, sim.status(1401));
}

test "managed http host simulations elect and replicate over real HTTP" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    try persist_a.registerStore(2001, &store_a);
    try persist_b.registerStore(2001, &store_b);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2 },
    };

    var sim_a = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .async_transport = false,
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{
                    .snapshot = .{ .root_dir = root_a },
                },
            },
        },
    }, .{
        .host = .{
            .http = .{
                .host = .{
                    .descriptor_factory = factory_a.iface(),
                    .runtime_hooks = .{
                        .group_storage = persist_a.iface(),
                    },
                },
            },
        },
    });
    defer sim_a.deinit();

    var sim_b = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .async_transport = false,
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 2 },
                .transport = .{
                    .snapshot = .{ .root_dir = root_b },
                },
            },
        },
    }, .{
        .host = .{
            .http = .{
                .host = .{
                    .descriptor_factory = factory_b.iface(),
                    .runtime_hooks = .{
                        .group_storage = persist_b.iface(),
                    },
                },
            },
        },
    });
    defer sim_b.deinit();

    try sim_a.start();
    defer sim_a.stop();
    try sim_b.start();
    defer sim_b.stop();

    const base_a = try sim_a.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try sim_b.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);

    try sim_a.applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{
                    .group_id = 2001,
                    .replica_id = 1,
                    .local_node_id = 1,
                },
                .peer_node_ids = &.{2},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 2001,
                .node_id = 2,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = base_b,
                        .metadata = "",
                    },
                },
            },
        },
    });
    try sim_b.applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{
                    .group_id = 2001,
                    .replica_id = 2,
                    .local_node_id = 2,
                },
                .peer_node_ids = &.{1},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 2001,
                .node_id = 1,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = base_a,
                        .metadata = "",
                    },
                },
            },
        },
    });

    _ = try sim_a.stepOnce();
    _ = try sim_b.stepOnce();

    try sim_a.campaignGroup(2001);
    try sleepForNanos(20 * std.time.ns_per_ms);
    const leader = try waitForLeader(&sim_a, &sim_b, 2001, 256);
    try std.testing.expectEqual(@as(?u64, 1), leader);

    try sim_a.propose(2001, "hello-http");
    try sleepForNanos(20 * std.time.ns_per_ms);
    try std.testing.expect(try waitForLastIndex(&sim_a, &sim_b, &store_b, 2, 256));

    const entries = try store_b.storage().entries(std.testing.allocator, 1, 3, 0);
    defer raft_engine.core.types.freeEntries(std.testing.allocator, entries);
    var found_payload = false;
    for (entries) |entry| {
        if (std.mem.eql(u8, entry.data, "hello-http")) {
            found_payload = true;
            break;
        }
    }
    try std.testing.expect(found_payload);
}

test "managed bootstrap placement checks the local storage owner before opening replica files" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const peer = @import("transport/managed_snapshot_peer.zig");
    const id = peer.artifactId(@splat(1));
    const uri = "http://127.0.0.1:18080/raft/v2/snapshot/fetch/".* ++ id;
    const pin: catalog.ReplicaRecord = .{
        .group_id = 3023,
        .local_node_id = 2,
        .replica_id = 2,
        .bootstrap_mode = .fetch_snapshot,
        .snapshot_bootstrap = .{ .from_node_id = 1, .term = 3, .snapshot_id = &id, .uri = &uri, .format = .chunked_manifest_v2 },
    };
    try peer.requireBootstrapStorage(pin, true);
    var invalid = pin;
    invalid.snapshot_bootstrap.?.from_node_id = 2;
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, peer.requireBootstrapStorage(invalid, true));
    invalid = pin;
    invalid.snapshot_bootstrap.?.uri = "https://donor/raft/v2/snapshot/fetch/other";
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, peer.requireBootstrapStorage(invalid, true));
    invalid = pin;
    invalid.snapshot_bootstrap.?.snapshot_id = "managed-79-truncated";
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, peer.requireBootstrapStorage(invalid, false));
    invalid = pin;
    invalid.snapshot_bootstrap.?.snapshot_id = "legacy-checkpoint";
    try peer.requireBootstrapStorage(invalid, false);

    for ([_]host.ReplicaStateBackend{ .wal, .file_image }) |backend| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(path);
        const catalog_path = try std.fs.path.join(a, &.{ path, "catalog" });
        defer a.free(catalog_path);
        var base = raft_engine.core.MemoryStorage.init(a);
        defer base.deinit();
        var factory: SimulationDescriptorFactory = .{ .alloc = a, .store = &base, .peers = &.{ 1, 2 } };
        var sim = try ManagedHostSimulation.init(a, .{ .host = .{ .host = .{ .local_node_id = 2, .replica_root_dir = path, .replica_catalog_path = catalog_path, .replica_state_backend = backend } } }, .{ .host = .{ .host = .{ .descriptor_factory = factory.iface() } } });
        defer sim.deinit();
        const service_host = sim.runtime.svc.host.host;
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, service_host.ensureReplica(pin));
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, service_host.prepareReplicaAdmissionValidation(pin));
        try std.testing.expect(!service_host.hasReplica(pin.group_id));
        try std.testing.expect(!service_host.deps.replica_catalog.?.containsReplica(pin.group_id));
        var layout = try @import("storage/mod.zig").ReplicaPathLayout.initForLocalNode(a, path, pin.group_id, 2);
        defer layout.deinit(a);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, layout.root_dir, .{}));
    }
}

test "three voter encrypted Raft quorum commits over HTTP and cold reopens each replica" {
    try encryptedHttpQuorum(.original);
}

test "three voter encrypted Raft quorum cold reopens in explicit joint consensus" {
    try encryptedHttpQuorum(.joint);
}

test "three voter encrypted Raft quorum retains the demoted learner after leaving joint consensus" {
    try encryptedHttpQuorum(.stable);
}

test "three voter encrypted Raft quorum recovers the learner promotion in joint consensus" {
    try encryptedHttpQuorum(.promoting);
}

test "three voter encrypted Raft quorum restores all voters after learner promotion" {
    try encryptedHttpQuorum(.restored);
}

test "three voter encrypted Raft quorum cold reopens during a voter swap" {
    try encryptedHttpQuorum(.swapping);
}

test "three voter encrypted Raft quorum cold reopens after a voter swap" {
    try encryptedHttpQuorum(.swapped);
}

const EncryptedQuorumCut = enum { original, joint, stable, promoting, restored, staged, swapping, swapped };

test "three voter encrypted Raft quorum resumes committed joint voter swap after all hosts restart" {
    try encryptedHttpQuorumWithRestart(.swapped, .joint);
}

test "three voter encrypted Raft quorum rotates each disk across a committed joint voter swap" {
    try encryptedHttpQuorumWithRestart(.swapped, .rolling);
}

fn encryptedHttpQuorum(cut: EncryptedQuorumCut) !void {
    try encryptedHttpQuorumWithRestart(cut, .none);
}

const EncryptedRestart = enum { none, joint, rolling };

fn encryptedHttpQuorumWithRestart(cut: EncryptedQuorumCut, restart_mode: EncryptedRestart) !void {
    const local = @import("antfly_local_sources");
    const physical = @import("../data/storage/apply_store.zig");
    const storage = @import("storage/mod.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const group: u64 = 3021;
    const swapping = cut == .swapping or cut == .swapped;
    const voters = [_]u64{ 1, 2, 3 };
    const all_nodes = [_]u64{ 1, 2, 3, 4 };
    const initial_voters: []const u64 = if (swapping) &all_nodes else &voters;
    const marker = "private-quorum-row-88c037";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const paths = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(io, ".", paths);

    const Node = struct {
        directory: []const u8 = "",
        owner: []const u8 = "",
        keys: local.common_secret_keyring.Keyring = undefined,
        cfg: physical.RaftApplyStoreConfig = undefined,
        projection: ?physical.RaftApplyStore = null,
        descriptor_store: raft_engine.core.MemoryStorage = undefined,
        factory: SimulationDescriptorFactory = undefined,
        sim: ?ManagedHttpHostSimulation = null,
        started: bool = false,

        fn close(self: *@This()) void {
            if (self.sim) |*sim| {
                if (self.started) sim.stop();
                sim.deinit();
                self.sim = null;
            }
            self.started = false;
            if (self.projection) |*pstore| pstore.deinit();
            self.projection = null;
        }

        fn expectEncryptedFiles(path: []const u8) !void {
            const alloc = std.testing.allocator;
            const file_io = std.testing.io;
            var dir = try std.Io.Dir.cwd().openDir(file_io, path, .{ .iterate = true });
            defer dir.close(file_io);
            var walk = try dir.walk(alloc);
            defer walk.deinit();
            var saw_key = false;
            while (try walk.next(file_io)) |entry| {
                if (entry.kind != .file) continue;
                if (std.mem.eql(u8, entry.basename, "directory.key")) saw_key = true;
                const bytes = try dir.readFileAlloc(file_io, entry.path, alloc, .limited(16 * 1024 * 1024));
                defer alloc.free(bytes);
                try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
            }
            try std.testing.expect(saw_key);
        }

        fn hasRow(self: *@This()) !bool {
            return self.contains("doc", marker);
        }

        fn contains(self: *@This(), key: []const u8, value: []const u8) !bool {
            var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer scratch.deinit();
            const rows = try self.projection.?.groupState(scratch.allocator(), group);
            for (rows) |row| if (std.mem.eql(u8, row.key, key) and std.mem.eql(u8, row.value, value)) return true;
            return false;
        }

        fn matches(conf: raft_engine.core.ConfState, phase: EncryptedQuorumCut) bool {
            const incoming: []const u64 = switch (phase) {
                .joint, .stable => voters[0..2],
                .swapping, .swapped => &.{ 1, 2, 4 },
                else => &voters,
            };
            const outgoing: []const u64 = if (phase == .joint or phase == .swapping) &voters else if (phase == .promoting) voters[0..2] else &.{};
            const next: []const u64 = if (phase == .joint or phase == .swapping) &.{3} else &.{};
            const learners: []const u64 = if (phase == .stable or phase == .swapped) &.{3} else if (phase == .staged) &.{4} else &.{};
            return !conf.auto_leave and std.mem.eql(u64, conf.voters, incoming) and
                std.mem.eql(u64, conf.voters_outgoing, outgoing) and
                std.mem.eql(u64, conf.learners_next, next) and std.mem.eql(u64, conf.learners, learners);
        }

        // Drive real HTTP, Ready and WAL processing directly. The normal
        // placement reconciler would immediately propose leaving joint state.
        fn progress(self: *@This(), heartbeat: bool) !void {
            const host_ptr = &self.sim.?.runtime.svc.host;
            if (heartbeat) {
                _ = try host_ptr.runRound(1, 64);
            } else {
                _ = try host_ptr.runProgressRoundBounded(64, 64);
            }
        }

        // With 2 paused, 1 and 3 have only the outgoing majority on
        // demotion and only the incoming majority on promotion.
        fn checkJointWrite(peers: []@This(), phase: EncryptedQuorumCut, follower: usize, comptime key: []const u8) !void {
            const value = marker ++ "-" ++ key;
            const prior = peers[0].sim.?.raftStatus(group).?.hard.commit_index;
            try peers[0].sim.?.propose(group, "put:" ++ key ++ "=" ++ value);
            for (0..64) |_| {
                try peers[0].progress(false);
                try peers[follower].progress(false);
                try sleepForNanos(std.time.ns_per_ms);
            }
            try std.testing.expect(peers[follower].sim.?.raftStatus(group).?.last_index > prior);
            try std.testing.expectEqual(prior, peers[0].sim.?.raftStatus(group).?.hard.commit_index);
            for (peers) |*node| try std.testing.expect(!try node.contains(key, value));
            try waitForCut(peers, phase, key, value);
        }

        fn open(self: *@This(), path_alloc: std.mem.Allocator, id: u64, peer_ids: []const u64, create: bool) !void {
            self.projection = try physical.RaftApplyStore.init(a, self.cfg);
            self.factory = .{ .alloc = a, .store = &self.descriptor_store, .peers = peer_ids };
            self.sim = try ManagedHttpHostSimulation.init(a, .{ .async_transport = false, .host = .{
                .http = .{ .host = .{ .local_node_id = id, .replica_root_dir = self.directory, .replica_state_backend = .wal }, .transport = .{ .snapshot = .{ .root_dir = try std.fs.path.join(path_alloc, &.{ self.directory, "artifacts" }) } } },
                .wal_replica_state = .{ .wal = .{ .backend = .lsm, .directory_keyring = .{ .owner = self.owner, .keyring_path = self.keys.path, .create_if_missing = create } }, .applied_watermark_persist_interval = 1 },
            } }, .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = self.factory.iface() } }, .data_snapshot_builder = self.projection.?.snapshotBuilder() } });
        }

        fn elect(peers: []@This()) !void {
            const leader = &peers[0].sim.?;
            try leader.campaignGroup(group);
            for (0..256) |_| {
                for (peers) |*peer| try peer.progress(false);
                if (leader.raftStatus(group).?.soft.role == .leader) break;
                try sleepForNanos(std.time.ns_per_ms);
            } else return error.EncryptedQuorumDidNotConverge;
        }

        fn reopen(self: *@This(), alloc: std.mem.Allocator, id: u64) !void {
            self.descriptor_store.deinit();
            self.descriptor_store = raft_engine.core.MemoryStorage.init(a);
            try self.open(alloc, id, &all_nodes, false);
            try self.sim.?.start();
            self.started = true;
            _ = try self.sim.?.runtime.svc.host.http_host.ensureReplica(swapIntent(id).record);
            self.sim.?.runtime.svc.host.owned_wal_replica_provider.?.bindPlacements(&.{}, &.{targetIntent(id)});
        }

        fn rotateDisk(self: *@This(), alloc: std.mem.Allocator, id: u64) !void {
            try std.testing.expect(self.sim == null and self.projection == null);
            const next_path = try std.fs.path.join(alloc, &.{ self.directory, "successor" });
            var next: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = next_path };
            var secret: [32]u8 = undefined;
            io.random(&secret);
            defer std.crypto.secureZero(u8, &secret);
            const json = try std.fmt.allocPrint(alloc, "{{\"active\":\"next\",\"keys\":[{{\"id\":\"next\",\"key\":\"{x}\"}}]}}", .{&secret});
            defer std.crypto.secureZero(u8, json);
            try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = next_path, .data = json });
            var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.directory, group, id);
            defer layout.deinit(a);
            const managed = self.cfg.managed_keys.?;
            const dirs = [_][]const u8{
                try std.fs.path.join(alloc, &.{ layout.log_dir, "state-wal" }),
                try std.fs.path.join(alloc, &.{ self.cfg.root_dir, "data-apply-store" }),
                try std.fmt.allocPrint(alloc, "{s}/data-apply-groups/group-{d}", .{ self.cfg.root_dir, group }),
            };
            const owners = [_][]const u8{ self.owner, (try managed.directory(alloc, null)).owner, (try managed.directory(alloc, group)).owner };
            for (dirs, owners) |dir, owner| {
                const envelope = try std.fs.path.join(alloc, &.{ dir, "directory.key" });
                const verify = local.common_backup_files.verifyDirectoryKey;
                const current: local.storage_lsm_backend.DirectoryKey = .{ .io = io, .provider = self.keys.provider(), .owner = owner };
                const rewrap = local.storage_lsm_backend.Backend.rewrapClosedDirectoryKeyTo;
                try rewrap(a, dir, current, next.provider(), "next");
                const receipt = try verify(alloc, io, envelope, owner, next_path);
                // A lost completion must be safe to retry with the original ring.
                try rewrap(a, dir, current, next.provider(), "next");
                try std.testing.expectEqualStrings(receipt, try verify(alloc, io, envelope, owner, next_path));
                try std.testing.expectError(error.Unavailable, verify(a, io, envelope, owner, self.keys.path));
            }
            self.keys.path = next_path;
            self.cfg.create_if_missing = false;
        }

        fn roll(peers: []@This(), alloc: std.mem.Allocator, phase: EncryptedQuorumCut, leader_index: usize, offline: usize, comptime key: []const u8) !void {
            const node = &peers[offline];
            const id = offline + 1;
            const leader = &peers[leader_index].sim.?;
            const value = marker ++ "-" ++ key;
            const collector = if (phase == .swapping) std.c.getenv("ANTFLY_TEST_RAFT_ROLLING_DIR") else null;
            if (collector) |dir| try servePlacement(peers, alloc, std.mem.span(dir), .{ .label = key ++ "-before" });
            node.close();
            try node.rotateDisk(alloc, id);
            // Require a new committed and applied write with the disk offline.
            // In joint consensus the remaining voters must satisfy both sides.
            try leader.propose(group, "put:" ++ key ++ "=" ++ value);
            for (0..512) |round| {
                var ready = true;
                for (peers, 0..) |*peer, i| {
                    if (i == offline) continue;
                    try peer.progress(i == leader_index and round % 8 == 0);
                    try std.testing.expect(matches(peer.sim.?.raftStatus(group).?.conf_state, phase));
                    if (!try peer.contains(key, value)) ready = false;
                }
                if (ready) break;
                try sleepForNanos(std.time.ns_per_ms);
            } else return error.EncryptedOfflineQuorumDidNotConverge;
            if (collector) |dir| try servePlacement(peers, alloc, std.mem.span(dir), .{ .label = key ++ "-during", .offline = offline });
            try node.reopen(alloc, id);
            try std.testing.expect(matches(node.sim.?.raftStatus(group).?.conf_state, phase));
            try std.testing.expect(try node.hasRow());
            try std.testing.expect(!try node.contains(key, value));
            const address = try node.sim.?.baseUri(alloc);
            for (peers, 0..) |*other, i| {
                if (i == offline) continue;
                _ = try node.sim.?.upsertPeerRoute(group, i + 1, &.{.{ .protocol = .http, .address = try other.sim.?.baseUri(alloc), .metadata = "" }});
                _ = try other.sim.?.upsertPeerRoute(group, id, &.{.{ .protocol = .http, .address = address, .metadata = "" }});
            }
            try waitForLeaderCut(peers, phase, key, value, leader_index);
            if (collector) |dir| try servePlacement(peers, alloc, std.mem.span(dir), .{ .label = key ++ "-after" });
        }

        fn resumeJoint(peers: []@This(), alloc: std.mem.Allocator, membership_index: u64) !void {
            for (peers) |*peer| peer.close();
            for (peers, 0..) |*peer, i| {
                try peer.reopen(alloc, i + 1);
                const state = peer.sim.?.raftStatus(group).?;
                try std.testing.expect(matches(state.conf_state, .swapping));
                try std.testing.expect(state.hard.commit_index >= membership_index and state.applied_index >= membership_index);
                try std.testing.expect(try peer.hasRow());
            }
            for (peers, 0..) |*peer, i| {
                for (peers, 0..) |*other, j| {
                    if (i == j) continue;
                    _ = try peer.sim.?.upsertPeerRoute(group, j + 1, &.{.{ .protocol = .http, .address = try other.sim.?.baseUri(alloc), .metadata = "" }});
                }
            }
            try elect(peers);
            // Drain the new term's no-op before isolating either majority.
            // Otherwise an election acknowledgement could advance commit
            // during the next write without committing the write itself.
            const barrier = peers[0].sim.?.raftStatus(group).?.last_index;
            try std.testing.expect(barrier > membership_index);
            for (0..512) |round| {
                var ready = true;
                for (peers, 0..) |*peer, i| {
                    try peer.progress(i == 0 and round % 8 == 0);
                    const status = peer.sim.?.raftStatus(group).?;
                    try std.testing.expect(matches(status.conf_state, .swapping));
                    if (status.applied_index < barrier) ready = false;
                }
                if (ready) break;
                try sleepForNanos(std.time.ns_per_ms);
            } else return error.EncryptedQuorumDidNotConverge;
        }

        fn swapIntent(id: u64) @import("reconciler.zig").PlacementIntent {
            return .{ .record = .{ .group_id = group, .replica_id = id, .local_node_id = id }, .peer_node_ids = &all_nodes };
        }

        fn targetIntent(id: u64) @import("reconciler.zig").PlacementIntent {
            var intent = swapIntent(id);
            intent.peer_node_ids = &.{ 1, 2, 4 };
            intent.learner_node_ids = &.{3};
            return intent;
        }

        const Boundary = struct {
            label: []const u8,
            offline: ?usize = null,
        };

        // Keep the operator endpoints live across the reconciliation round.
        fn servePlacement(peers: []@This(), alloc: std.mem.Allocator, directory: []const u8, boundary: ?Boundary) !void {
            const Api = @import("../api/http_server.zig").ApiHttpServer;
            const Runtime = @import("../api/http_test_runtime.zig").Runtime;
            const Owner = struct {
                data_raft_reconcile_mutex: std.atomic.Mutex = .unlocked,
                data_raft_mutex: std.atomic.Mutex = .unlocked,
                last_data_raft_local_intents: [1]@import("reconciler.zig").PlacementIntent,
                data_raft: ?*service.ManagedHttpHostService,
            };
            const secret = std.mem.span(std.c.getenv("ANTFLY_INTERNAL_SERVICE_SECRET") orelse return error.MissingFixtureSecret);
            const issuer = std.mem.span(std.c.getenv("ANTFLY_INTERNAL_SERVICE_ISSUER") orelse return error.MissingFixtureIssuer);
            var owners: [4]Owner = undefined;
            const servers = try alloc.alloc(Api, peers.len);
            var listeners: [4]Runtime = undefined;
            var urls: [4][]const u8 = undefined;
            var count: usize = 0;
            defer for (listeners[0..count], servers[0..count]) |*listener, *api| {
                listener.deinit();
                api.deinit();
            };
            for (peers, 0..) |*peer, i| {
                if (boundary != null and boundary.?.offline == i) {
                    try std.testing.expect(peer.sim == null);
                    urls[i] = "";
                    continue;
                }
                const slot = count;
                owners[i] = .{ .last_data_raft_local_intents = .{targetIntent(i + 1)}, .data_raft = &peer.sim.?.runtime.svc };
                servers[slot] = Api.init(a, .{
                    .internal_service_secret = secret,
                    .internal_service_issuer = issuer,
                    .internal_service_accept_legacy_unauthenticated = true,
                    .raft_placement = @import("../internal/raft_placement.zig").Reader.bind(&owners[i]),
                }, .{ .ptr = undefined, .vtable = &.{ .status = undefined } }, null, null);
                listeners[slot] = Runtime.startOwned(a, &servers[slot]) catch |err| {
                    servers[slot].deinit();
                    return err;
                };
                count += 1;
                urls[i] = try listeners[slot].baseUri(alloc);
            }
            const endpoints = try std.json.Stringify.valueAlloc(alloc, &urls, .{});
            const cwd = std.Io.Dir.cwd();
            if (boundary) |cut_point| {
                try cwd.writeFile(io, .{ .sub_path = try std.fs.path.join(alloc, &.{ directory, cut_point.label }), .data = endpoints });
                try waitForCollector(alloc, directory, try std.fmt.allocPrint(alloc, "{s}.done", .{cut_point.label}));
                return;
            }
            try cwd.writeFile(io, .{ .sub_path = try std.fs.path.join(alloc, &.{ directory, "joint" }), .data = endpoints });
            try waitForCollector(alloc, directory, "joint.done");
            {
                // Hold the same exclusion as a live control pass. The client
                // must see a busy response before we let the proposal proceed.
                var locked: usize = 0;
                defer for (owners[0..locked]) |*owner| owner.data_raft_mutex.unlock();
                for (&owners) |*owner| {
                    if (!owner.data_raft_mutex.tryLock()) return error.UnexpectedPlacementReader;
                    locked += 1;
                }
                try cwd.writeFile(io, .{ .sub_path = try std.fs.path.join(alloc, &.{ directory, "stable" }), .data = endpoints });
                try waitForCollector(alloc, directory, "stable.busy");
                try settleSwap(peers, alloc, true);
            }
            try waitForCollector(alloc, directory, "stable.done");
        }

        fn waitForCollector(alloc: std.mem.Allocator, directory: []const u8, label: []const u8) !void {
            const done = try std.fs.path.join(alloc, &.{ directory, label });
            for (0..3000) |_| {
                std.Io.Dir.cwd().access(io, done, .{}) catch |err| switch (err) {
                    error.FileNotFound => {
                        try sleepForNanos(10 * std.time.ns_per_ms);
                        continue;
                    },
                    else => return err,
                };
                return;
            }
            return error.PlacementCollectionTimeout;
        }

        fn reportPlacement(peers: []@This(), alloc: std.mem.Allocator, phase: EncryptedQuorumCut, expected_index: u64) !void {
            var reports: [4]storage.WalReplicaProvider.CommittedPlacement = undefined;
            var count: usize = 0;
            for (peers, 0..) |*peer, i| {
                const state = peer.sim.?.raftStatus(group).?;
                try std.testing.expect(matches(state.conf_state, phase));
                const provider = peer.sim.?.runtime.svc.host.owned_wal_replica_provider orelse return error.TestExpectedEqual;
                const intent = swapIntent(i + 1);
                try std.testing.expectError(error.PlacementIdentityMismatch, provider.committedPlacement(state, swapIntent(i + 2)));
                if (phase == .swapped and state.id == 3) {
                    try std.testing.expectError(error.PlacementNotVoter, provider.committedPlacement(state, intent));
                    continue;
                }
                var lagging = state;
                lagging.applied_index = expected_index - 1;
                try std.testing.expectError(error.PlacementNotReady, provider.committedPlacement(lagging, intent));
                reports[count] = try provider.committedPlacement(state, intent);
                try std.testing.expectEqual(expected_index, reports[count].membership_index);
                count += 1;
            }
            try std.testing.expectEqual(@as(usize, if (phase == .swapping) 4 else 3), count);
            const json = try std.json.Stringify.valueAlloc(alloc, reports[0..count], .{});
            const label = if (phase == .swapping) "joint" else "stable";
            std.debug.print("\nantfly-raft-{s}-reports {s}\n", .{ label, json });
        }

        fn replaceVoter(peers: []@This(), alloc: std.mem.Allocator, phase: EncryptedQuorumCut, mode: EncryptedRestart) !void {
            const restart = mode == .joint;
            // Provision all encrypted stores first, then pre-position 4 as a
            // learner. The swap itself keeps three voters on each side.
            for (peers, 0..) |*peer, i| {
                try peer.sim.?.start();
                peer.started = true;
                const intent = swapIntent(i + 1);
                try peer.sim.?.apply(.{ .upsert_replica_intent = .{ .record = intent.record, .peer_node_ids = intent.peer_node_ids } });
            }
            for (peers, 0..) |*peer, i| {
                for (peers, 0..) |*other, j| {
                    if (i == j) continue;
                    try peer.sim.?.apply(.{ .upsert_peer_route = .{ .group_id = group, .node_id = j + 1, .endpoints = &.{.{ .protocol = .http, .address = try other.sim.?.baseUri(alloc), .metadata = "" }} } });
                }
                _ = try peer.sim.?.stepOnce();
            }
            const leader = &peers[0].sim.?;
            try elect(peers);
            try leader.propose(group, "put:doc=" ++ marker);
            var preposition = [_]raft_engine.core.ConfChangeSingle{.{ .change_type = .add_learner_node, .node_id = 4 }};
            try leader.proposeConfChangeV2(group, .{ .transition = .joint_implicit, .changes = &preposition });
            try waitForCut(peers, .staged, "doc", marker);
            if (mode == .rolling) try roll(peers, alloc, .staged, 0, 3, "learner");
            var changes = [_]raft_engine.core.ConfChangeSingle{
                .{ .change_type = .add_node, .node_id = 4 },
                .{ .change_type = .add_learner_node, .node_id = 3 },
            };
            for (peers, 0..) |*peer, i| {
                peer.sim.?.runtime.svc.host.owned_wal_replica_provider.?.bindPlacements(&.{}, &.{targetIntent(i + 1)});
            }
            const membership_index = leader.raftStatus(group).?.last_index + 1;
            try leader.proposeConfChangeV2(group, .{ .transition = .joint_explicit, .changes = &changes });
            try waitForCut(peers, .swapping, "doc", marker);
            try std.testing.expectEqual(membership_index, leader.raftStatus(group).?.last_index);
            if (restart) try resumeJoint(peers, alloc, membership_index);
            if (mode == .rolling) {
                try roll(peers, alloc, .swapping, 0, 2, "departing");
                try roll(peers, alloc, .swapping, 0, 1, "continuing");
            }
            // Neither the outgoing-only pair (1,3) nor the incoming-only
            // pair (1,4) can publish a row until the other voters resume.
            try checkJointWrite(peers, .swapping, 2, "outgoing");
            try checkJointWrite(peers, .swapping, 3, "incoming");
            if (phase != .swapped) return;
            const exit_index = leader.raftStatus(group).?.last_index + 1;
            if (mode != .none) try reportPlacement(peers, alloc, .swapping, membership_index);
            const collector = if (mode != .none) std.c.getenv("ANTFLY_TEST_RAFT_PLACEMENT_DIR") else null;
            if (collector) |dir| {
                try servePlacement(peers, alloc, std.mem.span(dir), null);
            } else {
                try settleSwap(peers, alloc, mode != .none);
            }
            if (mode == .rolling) {
                try leader.transferLeader(group, 2);
                for (0..512) |_| {
                    for (peers) |*peer| try peer.progress(false);
                    if (peers[1].sim.?.raftStatus(group).?.soft.role == .leader) break;
                    try sleepForNanos(std.time.ns_per_ms);
                } else return error.EncryptedLeaderTransferFailed;
                try roll(peers, alloc, .swapped, 1, 0, "former-leader");
                // A reopened host cannot attest the prior cut from its in-memory history.
                for (peers, 0..) |*peer, i| {
                    const status = peer.sim.?.raftStatus(group).?;
                    const provider = peer.sim.?.runtime.svc.host.owned_wal_replica_provider.?;
                    const intent = targetIntent(i + 1);
                    if (i == 0) {
                        try std.testing.expectError(error.MembershipEntryUnavailable, provider.placementAt(status, intent, exit_index));
                    } else {
                        _ = try provider.placementAt(status, intent, exit_index);
                    }
                }
            }
        }

        fn settleSwap(peers: []@This(), alloc: std.mem.Allocator, restart: bool) !void {
            const leader = &peers[0].sim.?;
            const exit_index = leader.raftStatus(group).?.last_index + 1;
            const result = try leader.runtime.svc.host.reconcileMembershipOnly(&.{targetIntent(1)});
            try std.testing.expectEqual(@as(usize, 1), result.membership_proposals);
            try waitForCut(peers, .swapped, "incoming", marker ++ "-incoming");
            const replay = try leader.runtime.svc.host.reconcileMembershipOnly(&.{targetIntent(1)});
            try std.testing.expectEqual(@as(usize, 1), replay.membership_converged);
            try std.testing.expectEqual(@as(usize, 0), replay.membership_proposals);
            try leader.propose(group, "put:successor=" ++ marker ++ "-successor");
            try waitForCut(peers, .swapped, "successor", marker ++ "-successor");
            if (restart) try reportPlacement(peers, alloc, .swapped, exit_index);
            for (peers, 0..) |*peer, i| {
                const provider = peer.sim.?.runtime.svc.host.owned_wal_replica_provider.?;
                const status = peer.sim.?.raftStatus(group).?;
                const intent = targetIntent(i + 1);
                provider.bindPlacements(&.{intent}, &.{intent});
                const prior = try provider.placementAt(status, intent, exit_index);
                try std.testing.expectEqualSlices(u64, &.{ 1, 2, 3 }, prior.outgoing);
                try std.testing.expectEqualSlices(u64, &.{ 1, 2, 4 }, prior.voters);
                try std.testing.expectEqual(exit_index - 1, prior.applied_index);
                try std.testing.expectError(error.MembershipEntryUnavailable, provider.placementAt(status, intent, exit_index + 1));
                var changed = intent;
                changed.relocation_generation += 1;
                try std.testing.expectError(error.PlacementIdentityMismatch, provider.placementAt(status, changed, exit_index));
            }
        }

        fn waitForCut(peers: []@This(), phase: EncryptedQuorumCut, key: []const u8, value: []const u8) !void {
            return waitForLeaderCut(peers, phase, key, value, 0);
        }

        fn waitForLeaderCut(peers: []@This(), phase: EncryptedQuorumCut, key: []const u8, value: []const u8, leader_index: usize) !void {
            for (0..512) |round| {
                var ready = true;
                for (peers, 0..) |*peer, i| {
                    try peer.progress(i == leader_index and round % 8 == 0);
                    const status = peer.sim.?.raftStatus(group).?;
                    if (!matches(status.conf_state, phase) or !try peer.contains(key, value)) ready = false;
                }
                if (ready) return;
                try sleepForNanos(std.time.ns_per_ms);
            }
            return error.EncryptedQuorumDidNotConverge;
        }
    };

    var storage_nodes: [4]Node = @splat(.{});
    const nodes = storage_nodes[0..initial_voters.len];
    for (nodes) |*node| node.descriptor_store = raft_engine.core.MemoryStorage.init(a);
    defer for (nodes) |*node| {
        node.close();
        node.descriptor_store.deinit();
    };
    for (nodes, 0..) |*node, i| {
        const name = try std.fmt.allocPrint(paths, "node-{d}", .{i + 1});
        try tmp.dir.createDir(io, name, .default_dir);
        node.directory = try std.fs.path.join(paths, &.{ root, name });
        node.owner = try std.fmt.allocPrint(paths, "consensus/group-{d}/{s}", .{ group, name });
        const key_path = try std.fs.path.join(paths, &.{ node.directory, "keyring" });
        var secret: [64]u8 = @splat(@as(u8, 'a') + @as(u8, @intCast(i)));
        const key_json = try std.fmt.allocPrint(paths, "{{\"active\":\"k\",\"keys\":[{{\"id\":\"k\",\"key\":\"{s}\"}}]}}", .{&secret});
        defer std.crypto.secureZero(u8, &secret);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = key_path, .data = key_json });
        node.keys = .{ .alloc = a, .io = io, .path = key_path };
        node.cfg = .{ .root_dir = try std.fs.path.join(paths, &.{ node.directory, "projection" }), .managed_keys = .{ .node_scope = @splat(@intCast(i + 1)), .provider = node.keys.provider(), .io = io } };
        try node.open(paths, i + 1, initial_voters, true);
    }

    if (swapping) {
        try Node.replaceVoter(nodes, paths, cut, restart_mode);
    } else {
        for (nodes[0..2], 0..) |*node, i| {
            try node.sim.?.start();
            node.started = true;
            try node.sim.?.apply(.{ .upsert_replica_intent = .{ .record = .{ .group_id = group, .replica_id = i + 1, .local_node_id = i + 1 }, .peer_node_ids = &voters } });
        }
        for (nodes[0..2], 0..) |*node, i| {
            const other = 1 - i;
            try node.sim.?.apply(.{ .upsert_peer_route = .{ .group_id = group, .node_id = other + 1, .endpoints = &.{.{ .protocol = .http, .address = try nodes[other].sim.?.baseUri(paths), .metadata = "" }} } });
            _ = try node.sim.?.stepOnce();
        }
        try nodes[0].sim.?.campaignGroup(group);
        try std.testing.expectEqual(@as(?u64, 1), try waitForLeader(&nodes[0].sim.?, &nodes[1].sim.?, group, 256));
        try nodes[0].sim.?.propose(group, "put:doc=" ++ marker);
        for (0..256) |_| {
            try stepHttpPair(&nodes[0].sim.?, &nodes[1].sim.?);
            if (try nodes[0].hasRow() and try nodes[1].hasRow()) break;
            try sleepForNanos(std.time.ns_per_ms);
        }
        try std.testing.expect(try nodes[0].hasRow() and try nodes[1].hasRow());
        try std.testing.expect(!try nodes[2].hasRow());
        try nodes[2].sim.?.start();
        nodes[2].started = true;
        try nodes[2].sim.?.apply(.{ .upsert_replica_intent = .{ .record = .{ .group_id = group, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &voters } });
        for (nodes[0..2], 0..) |*node, i| {
            try node.sim.?.apply(.{ .upsert_peer_route = .{ .group_id = group, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = try nodes[2].sim.?.baseUri(paths), .metadata = "" }} } });
            try nodes[2].sim.?.apply(.{ .upsert_peer_route = .{ .group_id = group, .node_id = i + 1, .endpoints = &.{.{ .protocol = .http, .address = try node.sim.?.baseUri(paths), .metadata = "" }} } });
        }
        for (0..512) |_| {
            for (nodes) |*node| _ = try node.sim.?.stepOnce();
            if (try nodes[2].hasRow()) break;
            try sleepForNanos(std.time.ns_per_ms);
        }
        if (cut != .original) {
            try std.testing.expect(try nodes[2].hasRow());
            var changes = [_]raft_engine.core.ConfChangeSingle{
                .{ .change_type = .add_learner_node, .node_id = 3 },
            };
            try nodes[0].sim.?.proposeConfChangeV2(group, .{ .transition = .joint_explicit, .changes = &changes });
            try Node.waitForCut(nodes, .joint, "doc", marker);

            try Node.checkJointWrite(nodes, .joint, 2, "joint");

            if (cut != .joint) {
                try nodes[0].sim.?.proposeConfChangeV2(group, .{});
                try Node.waitForCut(nodes, .stable, "joint", marker ++ "-joint");
                try nodes[0].sim.?.propose(group, "put:stable=" ++ marker ++ "-stable");
                try Node.waitForCut(nodes, .stable, "stable", marker ++ "-stable");
            }
            if (cut == .promoting or cut == .restored) {
                changes[0].change_type = .add_node;
                try nodes[0].sim.?.proposeConfChangeV2(group, .{ .transition = .joint_explicit, .changes = &changes });
                try Node.waitForCut(nodes, .promoting, "stable", marker ++ "-stable");
                try Node.checkJointWrite(nodes, .promoting, 2, "promote");
            }
            if (cut == .restored) {
                try nodes[0].sim.?.proposeConfChangeV2(group, .{});
                try Node.waitForCut(nodes, .restored, "promote", marker ++ "-promote");
                try nodes[0].sim.?.propose(group, "put:restored=" ++ marker ++ "-restored");
                try Node.waitForCut(nodes, .restored, "restored", marker ++ "-restored");
            }
        }
    }
    for (nodes, 0..) |*node, i| {
        try std.testing.expect(try node.hasRow());
        const status = node.sim.?.raftStatus(group).?;
        try std.testing.expect(Node.matches(status.conf_state, cut));
        const committed = status.hard.commit_index;
        try std.testing.expect(committed >= 2);
        if (cut == .swapped and restart_mode != .rolling) {
            const provider = node.sim.?.runtime.svc.host.owned_wal_replica_provider.?;
            const intent = Node.targetIntent(i + 1);
            const exit = committed - 1;
            _ = try provider.placementAt(status, intent, exit);
            provider.bindPlacements(&.{intent}, &.{});
            provider.bindPlacements(&.{}, &.{intent});
            try std.testing.expectError(error.MembershipEntryUnavailable, provider.placementAt(status, intent, exit));
        }
        node.close();
        node.projection = try physical.RaftApplyStore.init(a, node.cfg);
        try std.testing.expect(try node.hasRow());
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, node.directory, group, i + 1);
        defer layout.deinit(a);
        try Node.expectEncryptedFiles(layout.log_dir);
        try Node.expectEncryptedFiles(node.cfg.root_dir);
        var wal = try storage.WalReplicaState.init(a, layout, .{ .wal = .{ .backend = .lsm, .directory_keyring = .{ .owner = node.owner, .keyring_path = node.keys.path, .create_if_missing = false } } });
        defer wal.deinit();
        try std.testing.expect(wal.completedAppliedIndex() >= committed);
        try std.testing.expect(wal.durable_hard_state.commit_index >= committed);
        var initial = try wal.storage().initialState(a);
        defer initial.deinit(a);
        try std.testing.expect(Node.matches(initial.conf_state, cut));
        if (cut == .swapped) {
            wal.bindPlacement(.{ .group_id = group, .node = i + 1, .replica = i + 1, .generation = 0 });
            try std.testing.expect(wal.observed_joint == null);
        }
        if (swapping) {
            try std.testing.expect(try node.contains("outgoing", marker ++ "-outgoing"));
            try std.testing.expect(try node.contains("incoming", marker ++ "-incoming"));
            if (cut == .swapped) try std.testing.expect(try node.contains("successor", marker ++ "-successor"));
            if (restart_mode == .rolling) {
                inline for (.{ "learner", "departing", "continuing", "former-leader" }) |key|
                    try std.testing.expect(try node.contains(key, marker ++ "-" ++ key));
            }
            continue;
        }
        if (cut != .original) try std.testing.expect(try node.contains("joint", marker ++ "-joint"));
        if (cut != .original and cut != .joint) try std.testing.expect(try node.contains("stable", marker ++ "-stable"));
        if (cut == .promoting or cut == .restored) try std.testing.expect(try node.contains("promote", marker ++ "-promote"));
        if (cut == .restored) try std.testing.expect(try node.contains("restored", marker ++ "-restored"));
    }
}

test "managed http host simulation can remove and rejoin from HTTP snapshot fetch" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-rejoin-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-rejoin-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    try persist_a.registerStore(2002, &store_a);
    try persist_b.registerStore(2002, &store_b);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2 },
    };

    var sim_a = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{
                    .snapshot = .{ .root_dir = root_a },
                },
            },
        },
    }, .{
        .host = .{
            .http = .{
                .host = .{
                    .descriptor_factory = factory_a.iface(),
                    .runtime_hooks = .{
                        .group_storage = persist_a.iface(),
                    },
                },
            },
        },
    });
    defer sim_a.deinit();

    var sim_b = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 2 },
                .transport = .{
                    .snapshot = .{ .root_dir = root_b },
                },
            },
        },
    }, .{
        .host = .{
            .http = .{
                .host = .{
                    .descriptor_factory = factory_b.iface(),
                    .runtime_hooks = .{
                        .group_storage = persist_b.iface(),
                    },
                },
            },
        },
    });
    defer sim_b.deinit();

    try sim_a.start();
    defer sim_a.stop();
    try sim_b.start();
    defer sim_b.stop();

    const base_a = try sim_a.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);

    const snapshot_id = "rejoin-2002";
    const upload_path = try transport.Routes.snapshotUploadPath(std.testing.allocator, snapshot_id);
    defer std.testing.allocator.free(upload_path);
    const fetch_path = try transport.Routes.snapshotFetchPath(std.testing.allocator, snapshot_id);
    defer std.testing.allocator.free(fetch_path);
    const upload_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}{s}", .{ base_a, upload_path });
    defer std.testing.allocator.free(upload_uri);
    const fetch_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}{s}", .{ base_a, fetch_path });
    defer std.testing.allocator.free(fetch_uri);

    const snapshot_voters = try std.testing.allocator.dupe(u64, &.{ 1, 2 });
    defer std.testing.allocator.free(snapshot_voters);
    const snapshot_data = try std.testing.allocator.dupe(u8, "snapshot-state");
    defer std.testing.allocator.free(snapshot_data);

    try sim_a.runtime.svc.host.http_host.transport_stack.snapshot_transport.transport().sendSnapshot(.{
        .group_id = 2002,
        .to = 1,
        .snapshot = .{
            .metadata = .{
                .index = 7,
                .term = 3,
                .conf_state = .{
                    .voters = snapshot_voters,
                },
            },
            .data = snapshot_data,
        },
        .locator = .{
            .snapshot_id = snapshot_id,
            .uri = upload_uri,
        },
    });

    try sim_b.applyBatch(&.{
        .{
            .upsert_peer_route = .{
                .group_id = 2002,
                .node_id = 1,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = base_a,
                        .metadata = "",
                    },
                },
            },
        },
        .{
            .upsert_replica_intent = .{
                .record = .{
                    .group_id = 2002,
                    .replica_id = 2,
                    .local_node_id = 2,
                },
                .peer_node_ids = &.{1},
            },
        },
    });
    _ = try sim_b.stepOnce();
    try std.testing.expectEqual(.active, sim_b.status(2002));

    try sim_b.apply(.{
        .remove_replica_intent = .{
            .group_id = 2002,
        },
    });
    _ = try sim_b.stepOnce();
    try std.testing.expectEqual(.absent, sim_b.status(2002));

    factory_b.fetch_from = 1;
    factory_b.fetch_snapshot_id = snapshot_id;
    factory_b.fetch_uri = fetch_uri;

    try sim_b.applyBatch(&.{
        .{
            .upsert_peer_route = .{
                .group_id = 2002,
                .node_id = 1,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = base_a,
                        .metadata = "",
                    },
                },
            },
        },
        .{
            .upsert_replica_intent = .{
                .record = .{
                    .group_id = 2002,
                    .replica_id = 2,
                    .local_node_id = 2,
                    .bootstrap_mode = .fetch_snapshot,
                },
                .peer_node_ids = &.{1},
            },
        },
    });
    _ = try sim_b.stepOnce();

    const last_index = try store_b.storage().lastIndex();
    try std.testing.expectEqual(@as(u64, 7), last_index);
    const snapshot = try store_b.storage().snapshot(std.testing.allocator);
    defer {
        var owned = snapshot;
        owned.deinit(std.testing.allocator);
    }
    try std.testing.expectEqual(@as(u64, 7), snapshot.metadata.index);
    try std.testing.expectEqualStrings("snapshot-state", snapshot.data);
}

test "managed http cluster simulation drives three-node churn and admin workflows" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-cluster-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-cluster-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-cluster-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3014, &store_a);
    try persist_b.registerStore(3014, &store_b);
    try persist_c.registerStore(3014, &store_c);
    try persist_a.registerStore(3014, &store_a);
    try persist_b.registerStore(3014, &store_b);
    try persist_c.registerStore(3014, &store_c);
    try persist_a.registerStore(3001, &store_a);
    try persist_b.registerStore(3001, &store_b);
    try persist_c.registerStore(3001, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 1 },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 3 },
                    .transport = .{ .snapshot = .{ .root_dir = root_c } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .descriptor_factory = factory_a.iface(),
                        .runtime_hooks = .{ .group_storage = persist_a.iface() },
                    },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .descriptor_factory = factory_b.iface(),
                        .runtime_hooks = .{ .group_storage = persist_b.iface() },
                    },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .descriptor_factory = factory_c.iface(),
                        .runtime_hooks = .{ .group_storage = persist_c.iface() },
                    },
                },
            },
        },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{ .group_id = 3001, .replica_id = 1, .local_node_id = 1 },
                .peer_node_ids = &.{ 2, 3 },
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 3001,
                .node_id = 2,
                .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 3001,
                .node_id = 3,
                .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }},
            },
        },
    });
    try cluster.node(1).applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{ .group_id = 3001, .replica_id = 2, .local_node_id = 2 },
                .peer_node_ids = &.{ 1, 3 },
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 3001,
                .node_id = 1,
                .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 3001,
                .node_id = 3,
                .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }},
            },
        },
    });
    try cluster.node(2).applyBatch(&.{
        .{
            .upsert_replica_intent = .{
                .record = .{ .group_id = 3001, .replica_id = 3, .local_node_id = 3 },
                .peer_node_ids = &.{ 1, 2 },
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 3001,
                .node_id = 1,
                .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }},
            },
        },
        .{
            .upsert_peer_route = .{
                .group_id = 3001,
                .node_id = 2,
                .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }},
            },
        },
    });

    try cluster.stepAll();
    try std.testing.expectEqual(.active, cluster.node(0).status(3001));
    try std.testing.expectEqual(.active, cluster.node(1).status(3001));
    try std.testing.expectEqual(.active, cluster.node(2).status(3001));

    try cluster.node(0).campaignGroup(3001);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3001, 64));

    try cluster.node(0).propose(3001, "cluster-warmup");
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_b, 2, 64));
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_c, 2, 64));

    try cluster.node(0).transferLeader(3001, 2);
    try std.testing.expect(try cluster.waitForLeaderId(3001, 2, 64));

    const conf_target = try store_b.storage().lastIndex() + 1;
    var changes = [_]raft_engine.core.ConfChangeSingle{
        .{ .change_type = .remove_node, .node_id = 3 },
    };
    try cluster.node(1).proposeConfChangeV2(3001, .{ .changes = changes[0..] });

    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_a, conf_target, 64));
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_b, conf_target, 64));
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_c, conf_target, 64));
    var membership_converged = false;
    for (0..64) |_| {
        try cluster.stepAll();
        membership_converged = true;
        for (0..3) |node_index| {
            const status = cluster.node(node_index).raftStatus(3001) orelse {
                membership_converged = false;
                break;
            };
            if (!std.mem.eql(u64, &.{ 1, 2 }, status.conf_state.voters)) {
                membership_converged = false;
                break;
            }
        }
        if (membership_converged) break;
    }
    try std.testing.expect(membership_converged);
    for (0..3) |node_index| {
        const status = cluster.node(node_index).raftStatus(3001) orelse return error.MissingRaftStatus;
        try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, status.conf_state.voters);
    }

    try cluster.node(2).applyBatch(&.{
        .{ .remove_peer_route = .{ .group_id = 3001, .node_id = 1 } },
        .{ .remove_peer_route = .{ .group_id = 3001, .node_id = 2 } },
        .{ .remove_replica_intent = .{ .group_id = 3001 } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(.absent, cluster.node(2).status(3001));
}

test "managed http cluster simulation restarts a node and catches it back up through metadata replay" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-restart-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3002, &store_a);
    try persist_b.registerStore(3002, &store_b);
    try persist_c.registerStore(3002, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3002, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });
    const initial_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(initial_c);
    try cluster.node(0).apply(.{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = initial_c, .metadata = "" }} } });

    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3002, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = initial_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3002, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3002);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3002, 64));

    try cluster.node(0).propose(3002, "before-restart");
    try std.testing.expect(try cluster.waitForLastIndex(&store_c, 2, 64));

    try cluster.restartNode(2);
    try std.testing.expectEqual(.absent, cluster.node(2).status(3002));

    const restarted_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(restarted_c);
    try cluster.node(0).apply(.{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = restarted_c, .metadata = "" }} } });
    try cluster.node(1).apply(.{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = restarted_c, .metadata = "" }} } });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3002, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3002, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try std.testing.expectEqual(.active, cluster.node(2).status(3002));

    try cluster.node(0).propose(3002, "after-restart");
    try std.testing.expect(try cluster.waitForLastIndex(&store_c, 3, 64));

    const entries = try store_c.storage().entries(std.testing.allocator, 1, 4, 0);
    defer raft_engine.core.types.freeEntries(std.testing.allocator, entries);
    var found = false;
    for (entries) |entry| {
        if (std.mem.eql(u8, entry.data, "after-restart")) {
            found = true;
            break;
        }
    }
    try std.testing.expect(found);
}

test "managed http cluster simulation restarts a node with WAL-backed raft state" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-wal-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-wal-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-wal-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);
    const catalog_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-wal-a/catalog.txt", .{tmp_a.sub_path});
    defer std.testing.allocator.free(catalog_a);
    const catalog_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-wal-b/catalog.txt", .{tmp_b.sub_path});
    defer std.testing.allocator.free(catalog_b);
    const catalog_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-wal-c/catalog.txt", .{tmp_c.sub_path});
    defer std.testing.allocator.free(catalog_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{
            .local_node_id = 1,
            .replica_root_dir = root_a,
            .replica_catalog_path = catalog_a,
            .replica_state_backend = .wal,
        }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{
            .local_node_id = 2,
            .replica_root_dir = root_b,
            .replica_catalog_path = catalog_b,
            .replica_state_backend = .wal,
        }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{
            .local_node_id = 3,
            .replica_root_dir = root_c,
            .replica_catalog_path = catalog_c,
            .replica_state_backend = .wal,
        }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface() } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface() } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface() } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3004, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });
    const initial_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(initial_c);
    try cluster.node(0).apply(.{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = initial_c, .metadata = "" }} } });

    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3004, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = initial_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3004, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3004);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3004, 64));

    try cluster.node(0).propose(3004, "before-restart");
    try std.testing.expect(try waitForCommitIndexInCluster(&cluster, 2, 3004, 2, 64));

    try cluster.restartNode(2);
    try std.testing.expectEqual(.active, cluster.node(2).status(3004));
    const baseline_commit = if (cluster.node(2).raftStatus(3004)) |status|
        status.hard.commit_index
    else
        return error.MissingRaftStatus;
    try std.testing.expect(baseline_commit >= 1);
    const leader_baseline_commit = if (cluster.node(0).raftStatus(3004)) |status|
        status.hard.commit_index
    else
        return error.MissingRaftStatus;

    const restarted_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(restarted_c);
    try cluster.node(0).apply(.{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = restarted_c, .metadata = "" }} } });
    try cluster.node(1).apply(.{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = restarted_c, .metadata = "" }} } });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3004, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3004, 64));
    try cluster.node(0).propose(3004, "after-restart");
    try std.testing.expect(try waitForCommitIndexInCluster(&cluster, 0, 3004, leader_baseline_commit + 1, 128));
}

test "managed http cluster simulation catches up lagging follower from live HTTP snapshot" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-live-snap-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-live-snap-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-live-snap-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3006, &store_a);
    try persist_b.registerStore(3006, &store_b);
    try persist_c.registerStore(3006, &store_c);

    var factory_a = SimulationDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = SimulationDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = SimulationDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const compacting_runtime: raft_engine.runtime.RuntimeConfig = .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
        .applied_log_compaction_single_node_only = false,
    };
    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1, .runtime = compacting_runtime }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2, .runtime = compacting_runtime }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3, .runtime = compacting_runtime }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3006, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3006, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3006, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });
    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3006);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3006, 64));

    try cluster.node(0).propose(3006, "live-snapshot-warmup");
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_b, 2, 64));
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_c, 2, 64));

    try cluster.inject(.{ .partition_node = 2 });
    try cluster.node(0).propose(3006, "live-snapshot-1");
    try cluster.node(0).propose(3006, "live-snapshot-2");
    try cluster.node(0).propose(3006, "live-snapshot-3");
    try cluster.node(0).propose(3006, "live-snapshot-4");
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_c, 6, 128));
    try std.testing.expect(try waitForCommitIndexInCluster(&cluster, 0, 3006, 6, 128));
    try std.testing.expect(try waitForAppliedIndexInCluster(&cluster, 0, 3006, 6, 128));
    try std.testing.expect((try store_b.storage().lastIndex()) < 6);

    const leader_status = cluster.node(0).raftStatus(3006) orelse return error.MissingRaftStatus;
    const compact_index = leader_status.hard.commit_index;
    try std.testing.expect(compact_index > try store_b.storage().lastIndex());
    try store_a.compactTo(compact_index, leader_status.conf_state);
    const leader_group = cluster.node(0).runtime.svc.host.http_host.host.runtime_host.group(3006) orelse return error.MissingRaftStatus;
    try leader_group.compactAppliedLogTo(compact_index);

    try cluster.restartNode(1);
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3006, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3006, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.stepAll();
    try std.testing.expect((try store_b.storage().lastIndex()) < compact_index);

    cluster.heal(.{ .partition_node = 2 });
    try std.testing.expect(try waitForSnapshotIndexInCluster(&cluster, &store_b, compact_index, 256));
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_b, compact_index, 128));

    var follower_snapshot = try store_b.storage().snapshot(std.testing.allocator);
    defer follower_snapshot.deinit(std.testing.allocator);
    try std.testing.expectEqual(compact_index, follower_snapshot.metadata.index);
    try std.testing.expect(std.mem.indexOfScalar(u64, follower_snapshot.metadata.conf_state.voters, 2) != null);
}

test "managed http cluster simulation can remove and rejoin a node from HTTP snapshot fetch" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3003, &store_a);
    try persist_b.registerStore(3003, &store_b);
    try persist_c.registerStore(3003, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } } } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3003, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3003, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3003, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });
    try cluster.stepAll();

    const snapshot_id = "cluster-rejoin-3003";
    const upload_path = try transport.Routes.snapshotUploadPath(std.testing.allocator, snapshot_id);
    defer std.testing.allocator.free(upload_path);
    const fetch_path = try transport.Routes.snapshotFetchPath(std.testing.allocator, snapshot_id);
    defer std.testing.allocator.free(fetch_path);
    const upload_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}{s}", .{ base_a, upload_path });
    defer std.testing.allocator.free(upload_uri);
    const fetch_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}{s}", .{ base_a, fetch_path });
    defer std.testing.allocator.free(fetch_uri);

    const snapshot_voters = try std.testing.allocator.dupe(u64, &.{ 1, 2, 3 });
    defer std.testing.allocator.free(snapshot_voters);
    const snapshot_data = try std.testing.allocator.dupe(u8, "cluster-snapshot-state");
    defer std.testing.allocator.free(snapshot_data);

    try cluster.node(0).runtime.svc.host.http_host.transport_stack.snapshot_transport.transport().sendSnapshot(.{
        .group_id = 3003,
        .to = 1,
        .snapshot = .{
            .metadata = .{
                .index = 9,
                .term = 4,
                .conf_state = .{ .voters = snapshot_voters },
            },
            .data = snapshot_data,
        },
        .locator = .{ .snapshot_id = snapshot_id, .uri = upload_uri },
    });

    try cluster.node(2).applyBatch(&.{
        .{ .remove_peer_route = .{ .group_id = 3003, .node_id = 1 } },
        .{ .remove_peer_route = .{ .group_id = 3003, .node_id = 2 } },
        .{ .remove_replica_intent = .{ .group_id = 3003 } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(.absent, cluster.node(2).status(3003));

    factory_c.fetch_from = 1;
    factory_c.fetch_snapshot_id = snapshot_id;
    factory_c.fetch_uri = fetch_uri;

    try cluster.node(2).applyBatch(&.{
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3003, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3003, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .fetch_snapshot }, .peer_node_ids = &.{ 1, 2 } } },
    });
    try cluster.stepAll();

    try std.testing.expectEqual(.active, cluster.node(2).status(3003));
    try std.testing.expectEqual(@as(u64, 9), try store_c.storage().lastIndex());
    const snapshot = try store_c.storage().snapshot(std.testing.allocator);
    defer {
        var owned = snapshot;
        owned.deinit(std.testing.allocator);
    }
    try std.testing.expectEqual(@as(u64, 9), snapshot.metadata.index);
    try std.testing.expectEqualStrings("cluster-snapshot-state", snapshot.data);
}

test "managed http cluster simulation restarts a rejoined node from persisted snapshot state across both raft state backends" {
    const BackingCase = struct {
        backend: host.ReplicaStateBackend,
        label: []const u8,
    };
    const cases = [_]BackingCase{
        .{ .backend = .file_image, .label = "file-image" },
        .{ .backend = .wal, .label = "wal" },
    };

    for (cases) |case_cfg| {
        var tmp_a = std.testing.tmpDir(.{});
        defer tmp_a.cleanup();
        var tmp_b = std.testing.tmpDir(.{});
        defer tmp_b.cleanup();
        var tmp_c = std.testing.tmpDir(.{});
        defer tmp_c.cleanup();

        const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-{s}-a", .{ tmp_a.sub_path, case_cfg.label });
        defer std.testing.allocator.free(root_a);
        const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-{s}-b", .{ tmp_b.sub_path, case_cfg.label });
        defer std.testing.allocator.free(root_b);
        const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-{s}-c", .{ tmp_c.sub_path, case_cfg.label });
        defer std.testing.allocator.free(root_c);
        const catalog_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-{s}-a/catalog.txt", .{ tmp_a.sub_path, case_cfg.label });
        defer std.testing.allocator.free(catalog_a);
        const catalog_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-{s}-b/catalog.txt", .{ tmp_b.sub_path, case_cfg.label });
        defer std.testing.allocator.free(catalog_b);
        const catalog_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-http-snap-{s}-c/catalog.txt", .{ tmp_c.sub_path, case_cfg.label });
        defer std.testing.allocator.free(catalog_c);

        var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer store_a.deinit();
        var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer store_b.deinit();
        var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer store_c.deinit();

        var factory_a = SimulationDescriptorFactory{
            .alloc = std.testing.allocator,
            .store = &store_a,
            .peers = &.{ 1, 2, 3 },
        };
        var factory_b = SimulationDescriptorFactory{
            .alloc = std.testing.allocator,
            .store = &store_b,
            .peers = &.{ 1, 2, 3 },
        };
        var factory_c = SimulationDescriptorFactory{
            .alloc = std.testing.allocator,
            .store = &store_c,
            .peers = &.{ 1, 2, 3 },
        };

        const configs = [_]ManagedHttpHostSimulationConfig{
            .{ .host = .{ .http = .{ .host = .{
                .local_node_id = 1,
                .replica_root_dir = root_a,
                .replica_catalog_path = catalog_a,
                .replica_state_backend = case_cfg.backend,
            }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
            .{ .host = .{ .http = .{ .host = .{
                .local_node_id = 2,
                .replica_root_dir = root_b,
                .replica_catalog_path = catalog_b,
                .replica_state_backend = case_cfg.backend,
            }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
            .{ .host = .{ .http = .{ .host = .{
                .local_node_id = 3,
                .replica_root_dir = root_c,
                .replica_catalog_path = catalog_c,
                .replica_state_backend = case_cfg.backend,
            }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
        };
        const deps = [_]ManagedHttpHostSimulationDeps{
            .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface() } } } },
            .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface() } } } },
            .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface() } } } },
        };

        var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
        defer cluster.deinit();
        try cluster.startAll();
        defer cluster.stopAll();

        const base_a = try cluster.node(0).baseUri(std.testing.allocator);
        defer std.testing.allocator.free(base_a);
        const base_b = try cluster.node(1).baseUri(std.testing.allocator);
        defer std.testing.allocator.free(base_b);
        const base_c = try cluster.node(2).baseUri(std.testing.allocator);
        defer std.testing.allocator.free(base_c);

        try cluster.node(0).applyBatch(&.{
            .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3005, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
        });
        try cluster.node(1).applyBatch(&.{
            .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3005, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
        });
        try cluster.node(2).applyBatch(&.{
            .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3005, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        });
        try cluster.stepAll();

        const snapshot_id = "cluster-rejoin-3005";
        const upload_path = try transport.Routes.snapshotUploadPath(std.testing.allocator, snapshot_id);
        defer std.testing.allocator.free(upload_path);
        const fetch_path = try transport.Routes.snapshotFetchPath(std.testing.allocator, snapshot_id);
        defer std.testing.allocator.free(fetch_path);
        const upload_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}{s}", .{ base_a, upload_path });
        defer std.testing.allocator.free(upload_uri);
        const fetch_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}{s}", .{ base_a, fetch_path });
        defer std.testing.allocator.free(fetch_uri);

        const snapshot_voters = try std.testing.allocator.dupe(u64, &.{ 1, 2, 3 });
        defer std.testing.allocator.free(snapshot_voters);
        const snapshot_data = try data_shard_state_store.encodeGroupStateSnapshot(
            std.testing.allocator,
            .{ .start = "", .end = "" },
            &.{},
            &.{},
        );
        defer std.testing.allocator.free(snapshot_data);

        try cluster.node(0).runtime.svc.host.http_host.transport_stack.snapshot_transport.transport().sendSnapshot(.{
            .group_id = 3005,
            .to = 1,
            .snapshot = .{
                .metadata = .{
                    .index = 9,
                    .term = 4,
                    .conf_state = .{ .voters = snapshot_voters },
                },
                .data = snapshot_data,
            },
            .locator = .{ .snapshot_id = snapshot_id, .uri = upload_uri },
        });

        try cluster.node(2).applyBatch(&.{
            .{ .remove_peer_route = .{ .group_id = 3005, .node_id = 1 } },
            .{ .remove_peer_route = .{ .group_id = 3005, .node_id = 2 } },
            .{ .remove_replica_intent = .{ .group_id = 3005 } },
        });
        try cluster.stepAll();
        try std.testing.expectEqual(.absent, cluster.node(2).status(3005));

        factory_c.fetch_from = 1;
        factory_c.fetch_snapshot_id = snapshot_id;
        factory_c.fetch_uri = fetch_uri;

        try cluster.node(2).applyBatch(&.{
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
            .{ .upsert_peer_route = .{ .group_id = 3005, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
            .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3005, .replica_id = 3, .local_node_id = 3, .bootstrap_mode = .fetch_snapshot }, .peer_node_ids = &.{ 1, 2 } } },
        });
        try cluster.stepAll();
        try std.testing.expectEqual(.active, cluster.node(2).status(3005));

        try cluster.restartNode(2);
        try std.testing.expectEqual(.active, cluster.node(2).status(3005));
        if (cluster.node(2).raftStatus(3005)) |status| {
            try std.testing.expect(status.hard.commit_index >= 1);
        } else return error.MissingRaftStatus;
    }
}

test "simulation harness module compiles" {
    _ = ManagedHostSimulationConfig;
    _ = ManagedHostSimulationDeps;
    _ = ManagedHostSimulation;
    _ = ManagedHttpHostSimulationConfig;
    _ = ManagedHttpHostSimulationDeps;
    _ = ManagedHttpHostSimulation;
    _ = ManagedHttpClusterSimulation;
    _ = StorageRecorder;
    _ = SimulationDescriptorFactory;
}

test "cluster simulation validates mirrored merge pair invariants" {
    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, &.{}, &.{});
    defer cluster.deinit();

    const donor = data_mod.storage.range_transition.deriveMergeStatus(
        41,
        42,
        true,
        true,
        7,
        7,
        false,
        false,
        false,
    );
    const receiver = data_mod.storage.range_transition.deriveMergeStatus(
        41,
        42,
        true,
        true,
        7,
        7,
        false,
        false,
        false,
    );

    try cluster.validateMirroredMergePair(donor, receiver);
}

test "cluster simulation validates split transition enrichment invariants" {
    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, &.{}, &.{});
    defer cluster.deinit();

    const replay = data_mod.storage.range_transition.deriveSplitStatus(.splitting, true, 9, 8);
    try std.testing.expectError(
        error.DestinationOwnsTransitionRangeBeforeCutover,
        cluster.validateSplitTransitionEnrichment(replay, true),
    );

    const cutover = data_mod.storage.range_transition.deriveSplitStatus(.splitting, true, 9, 9);
    try cluster.validateSplitTransitionEnrichment(cutover, true);
    try cluster.validateSplitTransitionEnrichment(cutover, false);

    const rolled_back = data_mod.storage.range_transition.deriveSplitStatus(.rolling_back, true, 9, 9);
    try std.testing.expectError(
        error.DestinationOwnsTransitionRangeBeforeCutover,
        cluster.validateSplitTransitionEnrichment(rolled_back, true),
    );
}

test "cluster simulation validates merge transition enrichment invariants" {
    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, &.{}, &.{});
    defer cluster.deinit();

    const replay_donor = data_mod.storage.range_transition.deriveMergeStatus(
        51,
        52,
        true,
        true,
        7,
        6,
        false,
        false,
        false,
    );
    const replay_receiver = data_mod.storage.range_transition.deriveMergeStatus(
        51,
        52,
        true,
        true,
        7,
        6,
        false,
        false,
        false,
    );
    try std.testing.expectError(
        error.ReceiverOwnsMergedRangeBeforeCutover,
        cluster.validateMergeTransitionEnrichment(replay_donor, replay_receiver, false, true),
    );

    const finalized_donor = data_mod.storage.range_transition.deriveMergeStatus(
        51,
        52,
        true,
        true,
        7,
        7,
        false,
        true,
        false,
    );
    const finalized_receiver = data_mod.storage.range_transition.deriveMergeStatus(
        51,
        52,
        true,
        true,
        7,
        7,
        false,
        true,
        false,
    );
    try std.testing.expectError(
        error.DonorOwnsMergedRangeAfterFinalize,
        cluster.validateMergeTransitionEnrichment(finalized_donor, finalized_receiver, true, true),
    );
    try cluster.validateMergeTransitionEnrichment(finalized_donor, finalized_receiver, false, true);
}

test "cluster simulation drives split transition actions deterministically" {
    const StatefulSplit = struct {
        status: data_mod.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data_mod.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "prepare");
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn startSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "start");
            self.status = .{
                .phase = .bootstrap_peer,
                .source_split_phase = .splitting,
                .bootstrapped = false,
                .replay_required = true,
                .replay_caught_up = false,
                .cutover_ready = false,
                .destination_ready_for_reads = false,
                .source_delta_sequence = 1,
                .dest_delta_sequence = 0,
            };
            return true;
        }

        fn bootstrapDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "bootstrap");
            self.status = .{
                .phase = .replay_deltas,
                .source_split_phase = .splitting,
                .bootstrapped = true,
                .replay_required = true,
                .replay_caught_up = false,
                .cutover_ready = false,
                .destination_ready_for_reads = false,
                .source_delta_sequence = 2,
                .dest_delta_sequence = 1,
            };
            return true;
        }

        fn catchUpDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "catchup");
            self.status = .{
                .phase = .cutover_ready,
                .source_split_phase = .finalizing,
                .bootstrapped = true,
                .replay_required = true,
                .replay_caught_up = true,
                .cutover_ready = true,
                .destination_ready_for_reads = true,
                .source_delta_sequence = 2,
                .dest_delta_sequence = 2,
            };
            return 1;
        }

        fn finalizeSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "finalize");
            self.status = .{
                .phase = .finalized,
                .source_split_phase = .none,
                .bootstrapped = true,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = true,
                .destination_ready_for_reads = true,
                .source_delta_sequence = 2,
                .dest_delta_sequence = 2,
            };
            return true;
        }

        fn rollbackSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "rollback");
            self.status = .{
                .phase = .rolled_back,
                .source_split_phase = .none,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .destination_ready_for_reads = false,
                .source_delta_sequence = 0,
                .dest_delta_sequence = 0,
            };
            return true;
        }
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, &.{}, &.{});
    defer cluster.deinit();

    var split = StatefulSplit{};
    defer split.deinit(std.testing.allocator);

    const runtime = transition_runtime_mod.TransitionRuntime{ .split = split.iface() };
    var record = metadata_mod.SplitTransitionRecord{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9001,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 102,
    };

    try cluster.driveSplitTransition(runtime, &record, 8);

    try std.testing.expectEqual(metadata_mod.TransitionPhase.finalized, record.phase);
    try std.testing.expectEqual(@as(usize, 4), split.calls.items.len);
    try std.testing.expectEqualStrings("start", split.calls.items[0]);
    try std.testing.expectEqualStrings("bootstrap", split.calls.items[1]);
    try std.testing.expectEqualStrings("catchup", split.calls.items[2]);
    try std.testing.expectEqualStrings("finalize", split.calls.items[3]);
}

test "http host simulation drives queued split transitions through the service lane" {
    const StatefulSplit = struct {
        status: data_mod.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data_mod.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "prepare");
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn startSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "start");
            self.status.phase = .bootstrap_peer;
            self.status.source_split_phase = .splitting;
            self.status.replay_required = true;
            self.status.source_delta_sequence = 1;
            return true;
        }

        fn bootstrapDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "bootstrap");
            self.status.phase = .replay_deltas;
            self.status.bootstrapped = true;
            self.status.source_delta_sequence = 2;
            self.status.dest_delta_sequence = 1;
            return true;
        }

        fn catchUpDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "catchup");
            self.status.phase = .cutover_ready;
            self.status.replay_caught_up = true;
            self.status.cutover_ready = true;
            self.status.destination_ready_for_reads = true;
            self.status.dest_delta_sequence = 2;
            return 1;
        }

        fn finalizeSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "finalize");
            self.status.phase = .finalized;
            self.status.source_split_phase = .none;
            self.status.replay_required = false;
            return true;
        }

        fn rollbackSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }
    };

    var split = StatefulSplit{};
    defer split.deinit(std.testing.allocator);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{
                    .snapshot = .{ .root_dir = snapshot_root },
                },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .split = split.iface() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9101,
            .attempt_epoch = 1,
            .source_group_id = 101,
            .destination_group_id = 102,
        },
    });

    _ = try sim.stepOnce();
    const observed = (try sim.observeSplitTransition(9101)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(.bootstrap_peer, observed.status.phase);
    const described = (try sim.describeSplitTransition(9101)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.SplitExecutionStateTag.bootstrapping_destination, described.tag);
    try std.testing.expect(described.actionable());
    try std.testing.expect(described.action == .bootstrap_split_destination);
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();

    const metrics = sim.serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.awaiting_split_source_start);
    try std.testing.expectEqual(@as(usize, 1), metrics.bootstrapping_split_destination);
    try std.testing.expectEqual(@as(usize, 1), metrics.split_replay_blocked);
    try std.testing.expectEqual(@as(usize, 1), metrics.split_ready_to_finalize);
    try std.testing.expectEqual(@as(usize, 4), split.calls.items.len);
    try std.testing.expectEqualStrings("start", split.calls.items[0]);
    try std.testing.expectEqualStrings("bootstrap", split.calls.items[1]);
    try std.testing.expectEqualStrings("catchup", split.calls.items[2]);
    try std.testing.expectEqualStrings("finalize", split.calls.items[3]);
}

test "http host simulation rolls back and retries queued split transitions through the service lane" {
    const StatefulSplit = struct {
        status: data_mod.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn reset(self: *@This()) void {
            self.status = .{
                .phase = .prepare,
                .source_split_phase = .prepare,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .destination_ready_for_reads = false,
                .source_delta_sequence = 0,
                .dest_delta_sequence = 0,
            };
        }

        fn iface(self: *@This()) transition_runtime_mod.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data_mod.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "prepare");
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn startSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "start");
            self.status.phase = .bootstrap_peer;
            self.status.source_split_phase = .splitting;
            self.status.replay_required = true;
            self.status.source_delta_sequence = 1;
            return true;
        }

        fn bootstrapDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "bootstrap");
            self.status.phase = .cutover_ready;
            self.status.source_split_phase = .finalizing;
            self.status.bootstrapped = true;
            self.status.replay_required = true;
            self.status.replay_caught_up = true;
            self.status.cutover_ready = true;
            self.status.destination_ready_for_reads = true;
            self.status.source_delta_sequence = 1;
            self.status.dest_delta_sequence = 1;
            return true;
        }

        fn catchUpDestination(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            return 0;
        }

        fn finalizeSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "finalize");
            self.status.phase = .finalized;
            self.status.source_split_phase = .none;
            self.status.replay_required = false;
            return true;
        }

        fn rollbackSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "rollback");
            self.status.phase = .rolled_back;
            self.status.source_split_phase = .none;
            self.status.bootstrapped = false;
            self.status.replay_required = false;
            self.status.replay_caught_up = false;
            self.status.cutover_ready = false;
            self.status.destination_ready_for_reads = false;
            self.status.source_delta_sequence = 0;
            self.status.dest_delta_sequence = 0;
            return true;
        }
    };

    var split = StatefulSplit{};
    defer split.deinit(std.testing.allocator);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-split-rollback", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{ .snapshot = .{ .root_dir = snapshot_root } },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .split = split.iface() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9151,
            .attempt_epoch = 1,
            .source_group_id = 151,
            .destination_group_id = 152,
            .rollback_reason = "operator abort",
        },
    });
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), split.calls.items.len);
    try std.testing.expectEqualStrings("rollback", split.calls.items[0]);

    split.reset();
    try sim.apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9151,
            .attempt_epoch = 2,
            .source_group_id = 151,
            .destination_group_id = 152,
        },
    });
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();

    const metrics = sim.serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 2), metrics.completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 4), split.calls.items.len);
    try std.testing.expectEqualStrings("rollback", split.calls.items[0]);
    try std.testing.expectEqualStrings("start", split.calls.items[1]);
    try std.testing.expectEqualStrings("bootstrap", split.calls.items[2]);
    try std.testing.expectEqualStrings("finalize", split.calls.items[3]);
}

test "http host simulation removes queued split transition mid-flight" {
    const StatefulSplit = struct {
        status: data_mod.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data_mod.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "prepare");
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn startSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "start");
            self.status.phase = .bootstrap_peer;
            self.status.source_split_phase = .splitting;
            self.status.replay_required = true;
            return true;
        }

        fn bootstrapDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "bootstrap");
            self.status.phase = .replay_deltas;
            self.status.bootstrapped = true;
            return true;
        }

        fn catchUpDestination(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            return 0;
        }

        fn finalizeSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }

        fn rollbackSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }
    };

    var split = StatefulSplit{};
    defer split.deinit(std.testing.allocator);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-split-remove", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{ .snapshot = .{ .root_dir = snapshot_root } },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .split = split.iface() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9152,
            .attempt_epoch = 1,
            .source_group_id = 161,
            .destination_group_id = 162,
        },
    });
    _ = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), split.calls.items.len);
    try std.testing.expectEqualStrings("start", split.calls.items[0]);

    try sim.apply(.{ .remove_split_transition = .{ .transition_id = 9152 } });
    _ = try sim.stepOnce();

    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), split.calls.items.len);
}

test "http host simulation updates split transition to rollback mid-flight" {
    const StatefulSplit = struct {
        status: data_mod.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data_mod.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "prepare");
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn startSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "start");
            self.status.phase = .bootstrap_peer;
            self.status.source_split_phase = .splitting;
            self.status.replay_required = true;
            return true;
        }

        fn bootstrapDestination(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }

        fn catchUpDestination(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            return 0;
        }

        fn finalizeSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }

        fn rollbackSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "rollback");
            self.status.phase = .rolled_back;
            self.status.source_split_phase = .none;
            self.status.replay_required = false;
            return true;
        }
    };

    var split = StatefulSplit{};
    defer split.deinit(std.testing.allocator);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-split-rollback-update", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{ .snapshot = .{ .root_dir = snapshot_root } },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .split = split.iface() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9153,
            .attempt_epoch = 1,
            .source_group_id = 171,
            .destination_group_id = 172,
        },
    });
    _ = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().queued_split_transitions);

    try sim.apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9153,
            .attempt_epoch = 1,
            .source_group_id = 171,
            .destination_group_id = 172,
            .rollback_reason = "operator abort",
        },
    });
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();

    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 2), split.calls.items.len);
    try std.testing.expectEqualStrings("start", split.calls.items[0]);
    try std.testing.expectEqualStrings("rollback", split.calls.items[1]);
}

test "http host simulation drives queued split transitions through the service lane with real split coordinator" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-real-snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);
    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-real-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-real-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9102:1:102:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 101,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9102,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 101,
        .dest_group_id = 102,
    });
    defer split.deinit();

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{
                    .snapshot = .{ .root_dir = snapshot_root },
                },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .split = split.runtime() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9102,
            .attempt_epoch = 1,
            .source_group_id = 101,
            .destination_group_id = 102,
        },
    });

    const first = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 1), first.drained_updates);
    const after_start = (try sim.describeSplitTransition(9102)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.SplitExecutionStateTag.bootstrapping_destination, after_start.tag);

    _ = try sim.stepOnce();
    const after_bootstrap = (try sim.describeSplitTransition(9102)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.SplitExecutionStateTag.ready_to_finalize, after_bootstrap.tag);

    var rounds: usize = 0;
    while (rounds < 8 and sim.serviceMetrics().completed_split_transitions == 0) : (rounds += 1) {
        _ = try sim.stepOnce();
    }

    const metrics = sim.serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.awaiting_split_source_start);
    try std.testing.expectEqual(@as(usize, 1), metrics.bootstrapping_split_destination);
    try std.testing.expectEqual(@as(usize, 0), metrics.split_replay_blocked);
    try std.testing.expectEqual(@as(usize, 1), metrics.split_ready_to_finalize);

    var dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, dst_root);
    defer dest.deinit();
    const range = dest.getRange();
    try std.testing.expectEqualStrings("doc:m", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const right = (try dest.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(right);
    try std.testing.expectEqualStrings("{\"v\":\"right-0\"}", right);
}

test "cluster simulation drives merge transition actions deterministically" {
    const StatefulMerge = struct {
        status: data_mod.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 201,
            .receiver_group_id = 202,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .record_doc_identity_reassignment = recordDocIdentityReassignment,
                    .accept_receiver = acceptReceiver,
                    .catch_up_receiver = catchUpReceiver,
                    .finalize_merge = finalizeMerge,
                    .rollback_merge = rollbackMerge,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data_mod.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn recordDocIdentityReassignment(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "record_identity");
            self.status.allow_doc_identity_reassignment = true;
        }

        fn acceptReceiver(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "accept");
            self.status = .{
                .phase = .bootstrap_peer,
                .donor_group_id = 201,
                .receiver_group_id = 202,
                .receiver_accepts_donor_range = true,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .receiver_ready_for_reads = false,
                .donor_delta_sequence = 0,
                .receiver_delta_sequence = 0,
            };
        }

        fn catchUpReceiver(ptr: *anyopaque, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "catchup");
            self.status = .{
                .phase = .cutover_ready,
                .donor_group_id = 201,
                .receiver_group_id = 202,
                .receiver_accepts_donor_range = true,
                .bootstrapped = true,
                .replay_required = true,
                .replay_caught_up = true,
                .cutover_ready = true,
                .receiver_ready_for_reads = true,
                .donor_delta_sequence = 3,
                .receiver_delta_sequence = 3,
            };
            return 1;
        }

        fn finalizeMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "finalize");
            self.status = .{
                .phase = .finalized,
                .donor_group_id = 201,
                .receiver_group_id = 202,
                .receiver_accepts_donor_range = true,
                .bootstrapped = true,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = true,
                .receiver_ready_for_reads = true,
                .donor_delta_sequence = 3,
                .receiver_delta_sequence = 3,
            };
            return true;
        }

        fn rollbackMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "rollback");
            self.status = .{
                .phase = .rolled_back,
                .donor_group_id = 201,
                .receiver_group_id = 202,
                .receiver_accepts_donor_range = false,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .receiver_ready_for_reads = false,
                .donor_delta_sequence = 0,
                .receiver_delta_sequence = 0,
            };
            return true;
        }
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, &.{}, &.{});
    defer cluster.deinit();

    var merge = StatefulMerge{};
    defer merge.deinit(std.testing.allocator);

    const runtime = transition_runtime_mod.TransitionRuntime{ .merge = merge.iface() };
    var record = metadata_mod.MergeTransitionRecord{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9002,
        .donor_group_id = 201,
        .receiver_group_id = 202,
    };

    try cluster.driveMergeTransition(runtime, &record, 8);

    try std.testing.expectEqual(metadata_mod.TransitionPhase.finalized, record.phase);
    try std.testing.expectEqual(@as(usize, 3), merge.calls.items.len);
    try std.testing.expectEqualStrings("accept", merge.calls.items[0]);
    try std.testing.expectEqualStrings("catchup", merge.calls.items[1]);
    try std.testing.expectEqualStrings("finalize", merge.calls.items[2]);
}

test "cluster simulation drives queued split transitions through service-owned metadata updates" {
    const StatefulSplit = struct {
        status: data_mod.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data_mod.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "prepare");
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn startSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "start");
            self.status.phase = .bootstrap_peer;
            self.status.source_split_phase = .splitting;
            self.status.replay_required = true;
            self.status.source_delta_sequence = 1;
            return true;
        }

        fn bootstrapDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "bootstrap");
            self.status.phase = .replay_deltas;
            self.status.bootstrapped = true;
            self.status.source_delta_sequence = 2;
            self.status.dest_delta_sequence = 1;
            return true;
        }

        fn catchUpDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "catchup");
            self.status.phase = .cutover_ready;
            self.status.replay_caught_up = true;
            self.status.cutover_ready = true;
            self.status.destination_ready_for_reads = true;
            self.status.dest_delta_sequence = 2;
            return 1;
        }

        fn finalizeSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "finalize");
            self.status.phase = .finalized;
            self.status.source_split_phase = .none;
            self.status.replay_required = false;
            return true;
        }

        fn rollbackSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }
    };

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();

    const snapshot_root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(snapshot_root_a);
    const snapshot_root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(snapshot_root_b);

    var split = StatefulSplit{};
    defer split.deinit(std.testing.allocator);

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 1 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .service = .{ .transition_runtime = .{ .split = split.iface() } } },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    try cluster.node(0).apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9201,
            .attempt_epoch = 1,
            .source_group_id = 401,
            .destination_group_id = 402,
        },
    });

    var rounds: usize = 0;
    while (rounds < 8 and cluster.node(0).serviceMetrics().completed_split_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 4), split.calls.items.len);
    try std.testing.expectEqualStrings("start", split.calls.items[0]);
    try std.testing.expectEqualStrings("bootstrap", split.calls.items[1]);
    try std.testing.expectEqualStrings("catchup", split.calls.items[2]);
    try std.testing.expectEqualStrings("finalize", split.calls.items[3]);
}

test "cluster simulation drives queued split transitions through service-owned metadata updates with real split coordinator" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split = std.testing.tmpDir(.{});
    defer tmp_split.cleanup();

    const snapshot_root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-real-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(snapshot_root_a);
    const snapshot_root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-real-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(snapshot_root_b);
    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-real-src", .{tmp_split.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-real-dst", .{tmp_split.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9201:1:402:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 401,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9201,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 401,
        .dest_group_id = 402,
    });
    defer split.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 1 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .service = .{ .transition_runtime = .{ .split = split.runtime() } } },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    try cluster.node(0).apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9201,
            .attempt_epoch = 1,
            .source_group_id = 401,
            .destination_group_id = 402,
        },
    });

    var rounds: usize = 0;
    while (rounds < 8 and cluster.node(0).serviceMetrics().completed_split_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.awaiting_split_source_start);
    try std.testing.expectEqual(@as(usize, 1), metrics.bootstrapping_split_destination);
    try std.testing.expectEqual(@as(usize, 0), metrics.split_replay_blocked);
    try std.testing.expectEqual(@as(usize, 1), metrics.split_ready_to_finalize);

    var dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, dst_root);
    defer dest.deinit();
    const range = dest.getRange();
    try std.testing.expectEqualStrings("doc:m", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const right = (try dest.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(right);
    try std.testing.expectEqualStrings("{\"v\":\"right-0\"}", right);
}

test "cluster simulation resumes queued split transitions after node restart with real split coordinator" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split = std.testing.tmpDir(.{});
    defer tmp_split.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-restart-src", .{tmp_split.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-restart-dst", .{tmp_split.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9401:1:1702:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 1701,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9401,
            .attempt_epoch = 1,
            .source_group_id = 1701,
            .destination_group_id = 1702,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9401,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 1701,
        .dest_group_id = 1702,
    });
    defer split.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .split = split.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const metadata_store_before = cluster.node(0).runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
    const projected_before = try metadata_store_before.listSplitTransitions(std.testing.allocator, 1300);
    defer metadata_store_before.freeSplitTransitions(std.testing.allocator, projected_before);
    try std.testing.expectEqual(@as(usize, 1), projected_before.len);
    try std.testing.expectEqual(@as(u64, 9401), projected_before[0].transition_id);

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeSplitTransition(9401)) |state| {
            if (state.tag == .bootstrapping_destination) break;
        }
    }
    const before_restart = (try cluster.node(0).describeSplitTransition(9401)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.SplitExecutionStateTag.bootstrapping_destination, before_restart.tag);

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 16 and cluster.node(0).serviceMetrics().queued_split_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_split_transitions);
    var resumed_observation: ?metadata_mod.SplitExecutionState = null;
    rounds = 0;
    while (rounds < 16 and resumed_observation == null) : (rounds += 1) {
        try cluster.stepAll();
        resumed_observation = try cluster.node(0).describeSplitTransition(9401);
    }
    const resumed = resumed_observation orelse return error.TestExpectedEqual;
    try std.testing.expect(resumed.tag == .bootstrapping_destination or resumed.tag == .ready_to_finalize);

    rounds = 0;
    while (rounds < 16 and cluster.node(0).serviceMetrics().completed_split_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_split_transitions);

    var dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, dst_root);
    defer dest.deinit();
    const range = dest.getRange();
    try std.testing.expectEqualStrings("doc:m", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const right = (try dest.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(right);
    try std.testing.expectEqualStrings("{\"v\":\"right-0\"}", right);
}

test "cluster simulation ignores active split removal and rolls back explicitly across restart" {
    const SplitProgress = struct {
        node_index: usize,
        transition_id: u64,

        fn rolledBack(cluster: *ManagedHttpClusterSimulation, ptr: *anyopaque) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const metrics = cluster.node(self.node_index).serviceMetrics();
            return metrics.queued_split_transitions == 0 and
                metrics.completed_split_transitions == 1 and
                splitTransitionInactive(try cluster.node(self.node_index).observeSplitTransition(self.transition_id));
        }

        fn absentAfterRestart(cluster: *ManagedHttpClusterSimulation, ptr: *anyopaque) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const metrics = cluster.node(self.node_index).serviceMetrics();
            return metrics.queued_split_transitions == 0 and
                metrics.completed_split_transitions == 0 and
                (try cluster.node(self.node_index).observeSplitTransition(self.transition_id)) == null;
        }
    };

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split = std.testing.tmpDir(.{});
    defer tmp_split.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-remove-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-remove-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-remove-restart-src", .{tmp_split.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-remove-restart-dst", .{tmp_split.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9501:1:1902:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 1901,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9501,
            .attempt_epoch = 1,
            .source_group_id = 1901,
            .destination_group_id = 1902,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9501,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 1901,
        .dest_group_id = 1902,
    });
    defer split.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .split = split.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeSplitTransition(9501)) |state| {
            if (state.tag == .bootstrapping_destination) break;
        }
    }
    const before_remove = (try cluster.node(0).describeSplitTransition(9501)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.SplitExecutionStateTag.bootstrapping_destination, before_remove.tag);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 4, &.{
        .{ .remove_split_transition = .{ .transition_id = 9501 } },
    });
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().completed_split_transitions);

    const rollback_record = metadata_mod.SplitTransitionRecord{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9501,
        .attempt_epoch = 1,
        .source_group_id = 1901,
        .destination_group_id = 1902,
        .phase = .prepare,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .rollback_reason = "operator abort",
    };
    try cluster.node(0).applyCommittedTransitionCommands(1300, 5, &.{
        .{ .upsert_split_transition = rollback_record },
    });
    var progress = SplitProgress{ .node_index = 0, .transition_id = rollback_record.transition_id };
    try cluster.assertProgress("split-rollback-before-cutover", 64, &progress, SplitProgress.rolledBack);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().completed_split_transitions);
    try cluster.node(0).retireRolledBackSplitTransition(1300, 6, rollback_record);

    try cluster.restartNode(0);

    try cluster.assertProgress("retired-split-absent-after-restart", 64, &progress, SplitProgress.absentAfterRestart);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().completed_split_transitions);
    try std.testing.expectEqual(@as(?metadata_mod.SplitObservation, null), try cluster.node(0).observeSplitTransition(9501));
    {
        var dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, dst_root);
        defer dest.deinit();
        try std.testing.expectEqual(@as(?[]u8, null), try dest.get(std.testing.allocator, "doc:t"));
    }

    split.deinit();
    split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9502,
        .attempt_epoch = 2,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 1901,
        .dest_group_id = 1902,
    });

    try cluster.node(0).applyCommittedTransitionCommands(1300, 7, &.{
        .{ .admit_split_transition = .{
            .expected_source_epoch = 1,
            .record = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9502,
                .attempt_epoch = 2,
                .source_group_id = 1901,
                .destination_group_id = 1902,
                .phase = .prepare,
                .split_key = "doc:m",
                .source_range_end = "doc:z",
            },
        } },
    });

    rounds = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeSplitTransition(9502)) |state| {
            switch (state.tag) {
                .awaiting_source_start, .replay_blocked => continue,
                .bootstrapping_destination, .ready_to_finalize => break,
                else => return error.TestUnexpectedResult,
            }
        }
        if (try cluster.node(0).observeSplitTransition(9502)) |observation| {
            if (observation.status.phase == .finalized) break;
        }
    }
    if (try cluster.node(0).describeSplitTransition(9502)) |retried_split| {
        try std.testing.expect(retried_split.tag == .awaiting_source_start or
            retried_split.tag == .bootstrapping_destination or
            retried_split.tag == .replay_blocked or
            retried_split.tag == .ready_to_finalize);
    } else {
        const observation = (try cluster.node(0).observeSplitTransition(9502)) orelse return error.TestExpectedEqual;
        try std.testing.expectEqual(data_mod.RangeTransitionPhase.finalized, observation.status.phase);
    }
}

test "cluster simulation rolls back queued split transition mid-flight across node restart" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split = std.testing.tmpDir(.{});
    defer tmp_split.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-rollback-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-rollback-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-rollback-restart-src", .{tmp_split.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-rollback-restart-dst", .{tmp_split.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9511:1:1912:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 1911,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9511,
            .attempt_epoch = 1,
            .source_group_id = 1911,
            .destination_group_id = 1912,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9511,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 1911,
        .dest_group_id = 1912,
    });
    defer split.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .split = split.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeSplitTransition(9511)) |state| {
            if (state.tag == .bootstrapping_destination) break;
        }
    }
    const before_rollback = (try cluster.node(0).describeSplitTransition(9511)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.SplitExecutionStateTag.bootstrapping_destination, before_rollback.tag);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 4, &.{
        .{ .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9511,
            .attempt_epoch = 1,
            .source_group_id = 1911,
            .destination_group_id = 1912,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
            .rollback_reason = "operator abort",
        } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_split_transitions);

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 16 and cluster.node(0).serviceMetrics().completed_split_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_split_transitions);
    try expectSplitTransitionInactive(&cluster, 0, 9511);
    try cluster.node(0).retireRolledBackSplitTransition(1300, 5, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9511,
        .attempt_epoch = 1,
        .source_group_id = 1911,
        .destination_group_id = 1912,
        .phase = .prepare,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .rollback_reason = "operator abort",
    });

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root, .read_only = true });
        defer source.deinit();
        const source_range = try source.currentRange(std.testing.allocator, 1911);
        defer {
            std.testing.allocator.free(source_range.start);
            std.testing.allocator.free(source_range.end);
        }
        try std.testing.expectEqualStrings("doc:a", source_range.start);
        try std.testing.expectEqualStrings("doc:z", source_range.end);
        const source_split = try source.currentSplitState(std.testing.allocator, 1911);
        defer if (source_split) |state| {
            std.testing.allocator.free(@constCast(state.split_key));
            std.testing.allocator.free(@constCast(state.original_range_end));
        };
        try std.testing.expect(source_split == null);
    }

    {
        var dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, dst_root);
        defer dest.deinit();
        try std.testing.expectEqual(@as(?[]u8, null), try dest.get(std.testing.allocator, "doc:t"));
        const range = dest.getRange();
        try std.testing.expectEqualStrings("", range.start);
        try std.testing.expectEqualStrings("", range.end);
    }

    split.deinit();
    split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9511,
        .attempt_epoch = 2,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 1911,
        .dest_group_id = 1912,
    });

    try cluster.node(0).applyCommittedTransitionCommands(1300, 6, &.{
        .{ .admit_split_transition = .{
            .expected_source_epoch = 1,
            .record = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9511,
                .attempt_epoch = 2,
                .source_group_id = 1911,
                .destination_group_id = 1912,
                .phase = .prepare,
                .split_key = "doc:m",
                .source_range_end = "doc:z",
            },
        } },
    });

    rounds = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeSplitTransition(9511)) |state| {
            try std.testing.expect(state.tag == .awaiting_source_start or state.tag == .bootstrapping_destination or state.tag == .ready_to_finalize);
            if (state.tag != .awaiting_source_start) break;
        }
    }
    const retried_split = (try cluster.node(0).describeSplitTransition(9511)) orelse return error.TestExpectedEqual;
    try std.testing.expect(retried_split.tag == .bootstrapping_destination or retried_split.tag == .ready_to_finalize);
}

test "cluster simulation survives repeated same-id split overwrites across restart" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split = std.testing.tmpDir(.{});
    defer tmp_split.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-overwrite-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-overwrite-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-overwrite-restart-src", .{tmp_split.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-split-overwrite-restart-dst", .{tmp_split.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9521:1:1922:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 1921,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9521,
            .attempt_epoch = 1,
            .source_group_id = 1921,
            .destination_group_id = 1922,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9521,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 1921,
        .dest_group_id = 1922,
    });
    defer split.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .split = split.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeSplitTransition(9521)) |state| {
            if (state.tag == .bootstrapping_destination) break;
        }
    }
    const before_rollback = (try cluster.node(0).describeSplitTransition(9521)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.SplitExecutionStateTag.bootstrapping_destination, before_rollback.tag);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 4, &.{
        .{ .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9521,
            .attempt_epoch = 1,
            .source_group_id = 1921,
            .destination_group_id = 1922,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
            .rollback_reason = "operator abort 1",
        } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_split_transitions);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 5, &.{
        .{ .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9521,
            .attempt_epoch = 1,
            .source_group_id = 1921,
            .destination_group_id = 1922,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
            .rollback_reason = "operator abort 2",
        } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().completed_split_transitions);
    try expectSplitTransitionInactive(&cluster, 0, 9521);
    try cluster.node(0).retireRolledBackSplitTransition(1300, 6, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9521,
        .attempt_epoch = 1,
        .source_group_id = 1921,
        .destination_group_id = 1922,
        .phase = .prepare,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .rollback_reason = "operator abort 2",
    });

    try cluster.restartNode(0);

    split.deinit();
    split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9521,
        .attempt_epoch = 2,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 1921,
        .dest_group_id = 1922,
    });

    try cluster.node(0).applyCommittedTransitionCommands(1300, 7, &.{
        .{ .admit_split_transition = .{
            .expected_source_epoch = 1,
            .record = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9521,
                .attempt_epoch = 2,
                .source_group_id = 1921,
                .destination_group_id = 1922,
                .phase = .prepare,
                .split_key = "doc:m",
                .source_range_end = "doc:z",
            },
        } },
    });

    rounds = 0;
    while (rounds < 24 and cluster.node(0).serviceMetrics().completed_split_transitions < 2) : (rounds += 1) {
        try cluster.stepAll();
    }
    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_split_transitions);
    try expectSplitTransitionInactive(&cluster, 0, 9521);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root, .read_only = true });
        defer source.deinit();
        const source_range = try source.currentRange(std.testing.allocator, 1921);
        defer {
            std.testing.allocator.free(source_range.start);
            std.testing.allocator.free(source_range.end);
        }
        try std.testing.expectEqualStrings("doc:a", source_range.start);
        try std.testing.expectEqualStrings("doc:m", source_range.end);
        const source_state = try source.groupState(std.testing.allocator, 1921);
        defer {
            for (source_state) |entry| {
                std.testing.allocator.free(entry.key);
                std.testing.allocator.free(entry.value);
            }
            std.testing.allocator.free(source_state);
        }
        try std.testing.expectEqual(@as(usize, 1), source_state.len);
        try std.testing.expectEqualStrings("doc:b", source_state[0].key);
        try std.testing.expectEqualStrings("{\"v\":\"left-0\"}", source_state[0].value);
    }

    var dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, dst_root);
    defer dest.deinit();
    const dest_range = dest.getRange();
    try std.testing.expectEqualStrings("doc:m", dest_range.start);
    try std.testing.expectEqualStrings("doc:z", dest_range.end);
    const right = (try dest.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(right);
    try std.testing.expectEqualStrings("{\"v\":\"right-0\"}", right);
}

test "cluster simulation drives queued merge transitions through service-owned metadata updates" {
    const StatefulMerge = struct {
        status: data_mod.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 501,
            .receiver_group_id = 502,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .record_doc_identity_reassignment = recordDocIdentityReassignment,
                    .accept_receiver = acceptReceiver,
                    .catch_up_receiver = catchUpReceiver,
                    .finalize_merge = finalizeMerge,
                    .rollback_merge = rollbackMerge,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data_mod.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn recordDocIdentityReassignment(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "record_identity");
            self.status.allow_doc_identity_reassignment = true;
        }

        fn acceptReceiver(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "accept");
            self.status.phase = .bootstrap_peer;
            self.status.receiver_accepts_donor_range = true;
        }

        fn catchUpReceiver(ptr: *anyopaque, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "catchup");
            self.status.phase = .cutover_ready;
            self.status.bootstrapped = true;
            self.status.replay_required = true;
            self.status.replay_caught_up = true;
            self.status.cutover_ready = true;
            self.status.receiver_ready_for_reads = true;
            self.status.donor_delta_sequence = 3;
            self.status.receiver_delta_sequence = 3;
            return 1;
        }

        fn finalizeMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "finalize");
            self.status.phase = .finalized;
            self.status.replay_required = false;
            return true;
        }

        fn rollbackMerge(_: *anyopaque, _: u64, _: u64) !bool {
            return true;
        }
    };

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();

    const snapshot_root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(snapshot_root_a);
    const snapshot_root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(snapshot_root_b);

    var merge = StatefulMerge{};
    defer merge.deinit(std.testing.allocator);

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 1 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .service = .{ .transition_runtime = .{ .merge = merge.iface() } } },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    try cluster.node(0).apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9202,
            .donor_group_id = 501,
            .receiver_group_id = 502,
            .allow_doc_identity_reassignment = true,
        },
    });

    var rounds: usize = 0;
    while (rounds < 8 and cluster.node(0).serviceMetrics().completed_merge_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 6), merge.calls.items.len);
    try std.testing.expectEqualStrings("record_identity", merge.calls.items[0]);
    try std.testing.expectEqualStrings("accept", merge.calls.items[1]);
    try std.testing.expectEqualStrings("record_identity", merge.calls.items[2]);
    try std.testing.expectEqualStrings("catchup", merge.calls.items[3]);
    try std.testing.expectEqualStrings("record_identity", merge.calls.items[4]);
    try std.testing.expectEqualStrings("finalize", merge.calls.items[5]);
    try std.testing.expect(merge.status.allow_doc_identity_reassignment);
}

test "http host simulation drives queued merge transitions through the service lane with real merge coordinator" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-real-merge-snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);
    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-real-merge-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-real-merge-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);
    const old_receiver_namespace = doc_identity.Namespace{ .table_id = 9, .shard_id = 202, .range_id = 9202 };
    const target_receiver_namespace = doc_identity.Namespace{ .table_id = 9, .shard_id = 202, .range_id = 9302 };

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 201,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{
            .root_dir = receiver_root,
            .db = .{ .identity_namespace = old_receiver_namespace },
        });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 201,
        .receiver_group_id = 202,
        .receiver = .{
            .root_dir = "",
            .db = .{
                .identity_namespace = old_receiver_namespace,
                .prefer_existing_identity_namespace = true,
            },
        },
        .receiver_identity_reassignment_namespace = target_receiver_namespace,
    });
    defer merge.deinit();

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{
                    .snapshot = .{ .root_dir = snapshot_root },
                },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .merge = merge.runtime() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9302,
            .donor_group_id = 201,
            .receiver_group_id = 202,
            .allow_doc_identity_reassignment = true,
        },
    });

    const first = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 1), first.drained_updates);
    const after_accept = (try sim.describeMergeTransition(9302)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.MergeExecutionStateTag.bootstrapping_receiver, after_accept.tag);

    var rounds: usize = 0;
    while (rounds < 8 and sim.serviceMetrics().completed_merge_transitions == 0) : (rounds += 1) {
        _ = try sim.stepOnce();
    }

    const metrics = sim.serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.awaiting_merge_receiver_acceptance);
    try std.testing.expectEqual(@as(usize, 1), metrics.bootstrapping_merge_receiver);
    try std.testing.expectEqual(@as(usize, 0), metrics.merge_replay_blocked);
    try std.testing.expectEqual(@as(usize, 1), metrics.merge_ready_to_finalize);

    var receiver = try data_mod.SplitDestination.initQueryReadOnlyWithOptions(std.testing.allocator, receiver_root, .{
        .identity_namespace = target_receiver_namespace,
        .prefer_existing_identity_namespace = true,
    });
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const donor_doc = (try receiver.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(donor_doc);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", donor_doc);
    const stats = try receiver.db.diagnosticStats(std.testing.allocator);
    defer db_types.freeDBStats(std.testing.allocator, stats);
    try std.testing.expectEqual(target_receiver_namespace.table_id, stats.doc_identity.namespace_table_id);
    try std.testing.expectEqual(target_receiver_namespace.shard_id, stats.doc_identity.namespace_shard_id);
    try std.testing.expectEqual(target_receiver_namespace.range_id, stats.doc_identity.namespace_range_id);
    try std.testing.expectEqual(@as(u64, 2), stats.doc_identity.live_ordinals);
}

test "http host simulation rolls back and retries queued merge transitions through the service lane" {
    const StatefulMerge = struct {
        status: data_mod.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 251,
            .receiver_group_id = 252,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn reset(self: *@This()) void {
            self.status = .{
                .phase = .prepare,
                .donor_group_id = 251,
                .receiver_group_id = 252,
                .receiver_accepts_donor_range = false,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .receiver_ready_for_reads = false,
                .donor_delta_sequence = 0,
                .receiver_delta_sequence = 0,
            };
        }

        fn iface(self: *@This()) transition_runtime_mod.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .accept_receiver = acceptReceiver,
                    .catch_up_receiver = catchUpReceiver,
                    .finalize_merge = finalizeMerge,
                    .rollback_merge = rollbackMerge,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data_mod.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn acceptReceiver(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "accept");
            self.status.phase = .bootstrap_peer;
            self.status.receiver_accepts_donor_range = true;
        }

        fn catchUpReceiver(ptr: *anyopaque, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "catchup");
            self.status.phase = .cutover_ready;
            self.status.bootstrapped = true;
            self.status.replay_required = true;
            self.status.replay_caught_up = true;
            self.status.cutover_ready = true;
            self.status.receiver_ready_for_reads = true;
            self.status.donor_delta_sequence = 1;
            self.status.receiver_delta_sequence = 1;
            return 1;
        }

        fn finalizeMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "finalize");
            self.status.phase = .finalized;
            self.status.replay_required = false;
            return true;
        }

        fn rollbackMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "rollback");
            self.status.phase = .rolled_back;
            self.status.receiver_accepts_donor_range = false;
            self.status.bootstrapped = false;
            self.status.replay_required = false;
            self.status.replay_caught_up = false;
            self.status.cutover_ready = false;
            self.status.receiver_ready_for_reads = false;
            self.status.donor_delta_sequence = 0;
            self.status.receiver_delta_sequence = 0;
            return true;
        }
    };

    var merge = StatefulMerge{};
    defer merge.deinit(std.testing.allocator);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-merge-rollback", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{ .snapshot = .{ .root_dir = snapshot_root } },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .merge = merge.iface() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9251,
            .donor_group_id = 251,
            .receiver_group_id = 252,
            .rollback_reason = "operator abort",
        },
    });
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), merge.calls.items.len);
    try std.testing.expectEqualStrings("rollback", merge.calls.items[0]);

    merge.reset();
    try sim.apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9252,
            .donor_group_id = 251,
            .receiver_group_id = 252,
        },
    });
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();

    const metrics = sim.serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 2), metrics.completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 4), merge.calls.items.len);
    try std.testing.expectEqualStrings("rollback", merge.calls.items[0]);
    try std.testing.expectEqualStrings("accept", merge.calls.items[1]);
    try std.testing.expectEqualStrings("catchup", merge.calls.items[2]);
    try std.testing.expectEqualStrings("finalize", merge.calls.items[3]);
}

test "http host simulation removes queued merge transition mid-flight" {
    const StatefulMerge = struct {
        status: data_mod.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 261,
            .receiver_group_id = 262,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .accept_receiver = acceptReceiver,
                    .catch_up_receiver = catchUpReceiver,
                    .finalize_merge = finalizeMerge,
                    .rollback_merge = rollbackMerge,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data_mod.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn acceptReceiver(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "accept");
            self.status.phase = .bootstrap_peer;
            self.status.receiver_accepts_donor_range = true;
        }

        fn catchUpReceiver(_: *anyopaque, _: u64, _: u64) !usize {
            return 0;
        }

        fn finalizeMerge(_: *anyopaque, _: u64, _: u64) !bool {
            return true;
        }

        fn rollbackMerge(_: *anyopaque, _: u64, _: u64) !bool {
            return true;
        }
    };

    var merge = StatefulMerge{};
    defer merge.deinit(std.testing.allocator);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-merge-remove", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{ .snapshot = .{ .root_dir = snapshot_root } },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .merge = merge.iface() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9252,
            .donor_group_id = 261,
            .receiver_group_id = 262,
        },
    });
    _ = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), merge.calls.items.len);
    try std.testing.expectEqualStrings("accept", merge.calls.items[0]);

    try sim.apply(.{ .remove_merge_transition = .{ .transition_id = 9252 } });
    _ = try sim.stepOnce();

    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), merge.calls.items.len);
}

test "http host simulation updates merge transition to rollback mid-flight" {
    const StatefulMerge = struct {
        status: data_mod.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 271,
            .receiver_group_id = 272,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
        calls: std.ArrayListUnmanaged([]const u8) = .empty,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            self.calls.deinit(alloc);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime_mod.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .accept_receiver = acceptReceiver,
                    .catch_up_receiver = catchUpReceiver,
                    .finalize_merge = finalizeMerge,
                    .rollback_merge = rollbackMerge,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data_mod.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn acceptReceiver(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "accept");
            self.status.phase = .bootstrap_peer;
            self.status.receiver_accepts_donor_range = true;
        }

        fn catchUpReceiver(_: *anyopaque, _: u64, _: u64) !usize {
            return 0;
        }

        fn finalizeMerge(_: *anyopaque, _: u64, _: u64) !bool {
            return true;
        }

        fn rollbackMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(std.testing.allocator, "rollback");
            self.status.phase = .rolled_back;
            self.status.receiver_accepts_donor_range = false;
            return true;
        }
    };

    var merge = StatefulMerge{};
    defer merge.deinit(std.testing.allocator);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/service-lane-merge-rollback-update", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var sim = try ManagedHttpHostSimulation.init(std.testing.allocator, .{
        .host = .{
            .http = .{
                .host = .{ .local_node_id = 1 },
                .transport = .{ .snapshot = .{ .root_dir = snapshot_root } },
            },
        },
    }, .{
        .service = .{
            .transition_runtime = .{ .merge = merge.iface() },
        },
    });
    defer sim.deinit();

    try sim.apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9253,
            .donor_group_id = 271,
            .receiver_group_id = 272,
        },
    });
    _ = try sim.stepOnce();
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().queued_merge_transitions);

    try sim.apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9253,
            .donor_group_id = 271,
            .receiver_group_id = 272,
            .rollback_reason = "operator abort",
        },
    });
    _ = try sim.stepOnce();
    _ = try sim.stepOnce();

    try std.testing.expectEqual(@as(usize, 0), sim.serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), sim.serviceMetrics().completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 2), merge.calls.items.len);
    try std.testing.expectEqualStrings("accept", merge.calls.items[0]);
    try std.testing.expectEqualStrings("rollback", merge.calls.items[1]);
}

test "cluster simulation drives queued merge transitions through service-owned metadata updates with real merge coordinator" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const snapshot_root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-real-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(snapshot_root_a);
    const snapshot_root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-real-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(snapshot_root_b);
    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-real-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-real-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 501,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 501,
        .receiver_group_id = 502,
    });
    defer merge.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 1 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = snapshot_root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .service = .{ .transition_runtime = .{ .merge = merge.runtime() } } },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    try cluster.node(0).apply(.{
        .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9303,
            .donor_group_id = 501,
            .receiver_group_id = 502,
        },
    });

    var rounds: usize = 0;
    while (rounds < 8 and cluster.node(0).serviceMetrics().completed_merge_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.awaiting_merge_receiver_acceptance);
    try std.testing.expectEqual(@as(usize, 1), metrics.bootstrapping_merge_receiver);
    try std.testing.expectEqual(@as(usize, 0), metrics.merge_replay_blocked);
    try std.testing.expectEqual(@as(usize, 1), metrics.merge_ready_to_finalize);

    var receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, receiver_root);
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const donor_doc = (try receiver.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(donor_doc);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", donor_doc);
}

test "cluster simulation resumes queued merge transitions after node restart with real merge coordinator" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-restart-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-restart-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 1801,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9402,
            .donor_group_id = 1801,
            .receiver_group_id = 1802,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 1801,
        .receiver_group_id = 1802,
    });
    defer merge.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .merge = merge.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const metadata_store_before = cluster.node(0).runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
    const projected_before = try metadata_store_before.listMergeTransitions(std.testing.allocator, 1300);
    defer metadata_store_before.freeMergeTransitions(std.testing.allocator, projected_before);
    try std.testing.expectEqual(@as(usize, 1), projected_before.len);
    try std.testing.expectEqual(@as(u64, 9402), projected_before[0].transition_id);

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeMergeTransition(9402)) |state| {
            if (state.tag == .bootstrapping_receiver) break;
        }
    }
    const before_restart = (try cluster.node(0).describeMergeTransition(9402)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.MergeExecutionStateTag.bootstrapping_receiver, before_restart.tag);

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 16 and cluster.node(0).serviceMetrics().queued_merge_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_merge_transitions);
    var resumed_observation: ?metadata_mod.MergeExecutionState = null;
    rounds = 0;
    while (rounds < 16 and resumed_observation == null) : (rounds += 1) {
        try cluster.stepAll();
        resumed_observation = try cluster.node(0).describeMergeTransition(9402);
    }
    const resumed = resumed_observation orelse return error.TestExpectedEqual;
    try std.testing.expect(resumed.tag == .bootstrapping_receiver or resumed.tag == .ready_to_finalize);

    rounds = 0;
    while (rounds < 16 and cluster.node(0).serviceMetrics().completed_merge_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_merge_transitions);

    var receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, receiver_root);
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const donor_doc = (try receiver.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(donor_doc);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", donor_doc);
}

test "cluster simulation rolls back queued merge transition mid-flight across node restart" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-rollback-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-rollback-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-rollback-restart-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-rollback-restart-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 1951,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9601,
            .donor_group_id = 1951,
            .receiver_group_id = 1952,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 1951,
        .receiver_group_id = 1952,
    });
    defer merge.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .merge = merge.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeMergeTransition(9601)) |state| {
            if (state.tag == .bootstrapping_receiver) break;
        }
    }
    const before_rollback = (try cluster.node(0).describeMergeTransition(9601)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.MergeExecutionStateTag.bootstrapping_receiver, before_rollback.tag);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 5, &.{
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9601,
            .donor_group_id = 1951,
            .receiver_group_id = 1952,
            .phase = .prepare,
            .rollback_reason = "operator abort",
        } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_merge_transitions);

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 16 and cluster.node(0).serviceMetrics().completed_merge_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_merge_transitions);
    try expectMergeTransitionInactive(&cluster, 0, 9601);
    try cluster.node(0).retireRolledBackMergeTransition(1300, 6, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9601,
        .donor_group_id = 1951,
        .receiver_group_id = 1952,
        .phase = .prepare,
        .rollback_reason = "operator abort",
    });

    {
        var receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, receiver_root);
        defer receiver.deinit();
        const range = receiver.getRange();
        try std.testing.expectEqualStrings("doc:a", range.start);
        try std.testing.expectEqualStrings("doc:m", range.end);
        try std.testing.expectEqual(@as(?[]u8, null), try receiver.get(std.testing.allocator, "doc:t"));
    }

    merge.deinit();
    merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 1951,
        .receiver_group_id = 1952,
    });

    try cluster.node(0).applyCommittedTransitionCommands(1300, 7, &.{
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9602,
            .donor_group_id = 1951,
            .receiver_group_id = 1952,
            .phase = .prepare,
        } },
    });

    rounds = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeMergeTransition(9602)) |state| {
            try std.testing.expect(state.tag == .awaiting_receiver_acceptance or state.tag == .bootstrapping_receiver or state.tag == .ready_to_finalize);
            if (state.tag != .awaiting_receiver_acceptance) break;
        }
    }
    const retried_merge = (try cluster.node(0).describeMergeTransition(9602)) orelse return error.TestExpectedEqual;
    try std.testing.expect(retried_merge.tag == .bootstrapping_receiver or retried_merge.tag == .ready_to_finalize);
}

test "cluster simulation survives repeated same-id merge overwrites across restart" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-overwrite-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-overwrite-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-overwrite-restart-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-overwrite-restart-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 1971,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9621,
            .donor_group_id = 1971,
            .receiver_group_id = 1972,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 1971,
        .receiver_group_id = 1972,
    });
    defer merge.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .merge = merge.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeMergeTransition(9621)) |state| {
            if (state.tag == .bootstrapping_receiver) break;
        }
    }
    const before_rollback = (try cluster.node(0).describeMergeTransition(9621)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.MergeExecutionStateTag.bootstrapping_receiver, before_rollback.tag);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 5, &.{
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9621,
            .donor_group_id = 1971,
            .receiver_group_id = 1972,
            .phase = .prepare,
            .rollback_reason = "operator abort 1",
        } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_merge_transitions);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 6, &.{
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9621,
            .donor_group_id = 1971,
            .receiver_group_id = 1972,
            .phase = .prepare,
            .rollback_reason = "operator abort 2",
        } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().completed_merge_transitions);
    try expectMergeTransitionInactive(&cluster, 0, 9621);
    try cluster.node(0).retireRolledBackMergeTransition(1300, 7, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9621,
        .donor_group_id = 1971,
        .receiver_group_id = 1972,
        .phase = .prepare,
        .rollback_reason = "operator abort 2",
    });

    try cluster.restartNode(0);

    merge.deinit();
    merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 1971,
        .receiver_group_id = 1972,
    });

    try cluster.node(0).applyCommittedTransitionCommands(1300, 8, &.{
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9621,
            .donor_group_id = 1971,
            .receiver_group_id = 1972,
            .phase = .prepare,
        } },
    });

    rounds = 0;
    while (rounds < 24 and cluster.node(0).serviceMetrics().completed_merge_transitions < 2) : (rounds += 1) {
        try cluster.stepAll();
    }
    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), metrics.completed_merge_transitions);
    try expectMergeTransitionInactive(&cluster, 0, 9621);

    var receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, receiver_root);
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const right = (try receiver.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(right);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", right);
}

test "cluster simulation isolates concurrent split removal and merge retry across restart" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split = std.testing.tmpDir(.{});
    defer tmp_split.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);

    const split_src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-split-src", .{tmp_split.sub_path});
    defer std.testing.allocator.free(split_src_root);
    const split_dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-split-dst", .{tmp_split.sub_path});
    defer std.testing.allocator.free(split_dst_root);
    const merge_donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-merge-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_donor_root);
    const merge_receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-merge-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_receiver_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9701:1:1982:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 1981,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = merge_donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:u={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 1983,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = merge_receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:c", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();

        const next_index = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9701,
            .attempt_epoch = 1,
            .source_group_id = 1981,
            .destination_group_id = 1982,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, next_index, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9702,
            .donor_group_id = 1983,
            .receiver_group_id = 1984,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9701,
        .attempt_epoch = 1,
        .source_root_dir = split_src_root,
        .dest_root_dir = split_dst_root,
        .source_group_id = 1981,
        .dest_group_id = 1982,
    });
    defer split.deinit();

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = merge_donor_root,
        .receiver_root_dir = merge_receiver_root,
        .donor_group_id = 1983,
        .receiver_group_id = 1984,
    });
    defer merge.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{
                    .split = split.runtime(),
                    .merge = merge.runtime(),
                },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 24) : (rounds += 1) {
        try cluster.stepAll();
        const split_state = try cluster.node(0).describeSplitTransition(9701);
        const merge_state = try cluster.node(0).describeMergeTransition(9702);
        if (split_state != null and merge_state != null) {
            if (split_state.?.tag != .awaiting_source_start and merge_state.?.tag != .awaiting_receiver_acceptance) break;
        }
    }
    const split_before = (try cluster.node(0).describeSplitTransition(9701)) orelse return error.TestExpectedEqual;
    const merge_before = (try cluster.node(0).describeMergeTransition(9702)) orelse return error.TestExpectedEqual;
    try std.testing.expect(split_before.tag == .bootstrapping_destination or split_before.tag == .ready_to_finalize);
    try std.testing.expect(merge_before.tag == .bootstrapping_receiver or merge_before.tag == .ready_to_finalize);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 8, &.{
        .{ .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9701,
            .attempt_epoch = 1,
            .source_group_id = 1981,
            .destination_group_id = 1982,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
            .rollback_reason = "operator abort concurrent",
        } },
        .{
            .upsert_merge_transition = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9702,
                .donor_group_id = 1983,
                .receiver_group_id = 1984,
                .phase = .prepare,
                .rollback_reason = "operator abort concurrent",
            },
        },
    });

    rounds = 0;
    while (rounds < 24) : (rounds += 1) {
        try cluster.stepAll();
        const metrics = cluster.node(0).serviceMetrics();
        if (splitTransitionInactive(try cluster.node(0).observeSplitTransition(9701)) and
            mergeTransitionInactive(try cluster.node(0).observeMergeTransition(9702)) and
            metrics.queued_split_transitions == 0 and
            metrics.queued_merge_transitions == 0)
        {
            break;
        }
    }
    try expectSplitTransitionInactive(&cluster, 0, 9701);
    try expectMergeTransitionInactive(&cluster, 0, 9702);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_merge_transitions);
    try cluster.node(0).retireRolledBackSplitTransition(1300, 10, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9701,
        .attempt_epoch = 1,
        .source_group_id = 1981,
        .destination_group_id = 1982,
        .phase = .prepare,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .rollback_reason = "operator abort concurrent",
    });
    try cluster.node(0).retireRolledBackMergeTransition(1300, 12, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9702,
        .donor_group_id = 1983,
        .receiver_group_id = 1984,
        .phase = .prepare,
        .rollback_reason = "operator abort concurrent",
    });

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();
    try expectSplitTransitionInactive(&cluster, 0, 9701);
    try expectMergeTransitionInactive(&cluster, 0, 9702);
    const merge_completions_before_retry = cluster.node(0).serviceMetrics().completed_merge_transitions;

    merge.deinit();
    merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = merge_donor_root,
        .receiver_root_dir = merge_receiver_root,
        .donor_group_id = 1983,
        .receiver_group_id = 1984,
    });

    try cluster.node(0).applyCommittedTransitionCommands(1300, 14, &.{
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9702,
            .donor_group_id = 1983,
            .receiver_group_id = 1984,
            .phase = .prepare,
        } },
    });

    rounds = 0;
    while (rounds < 24 and cluster.node(0).serviceMetrics().completed_merge_transitions == merge_completions_before_retry) : (rounds += 1) {
        try cluster.stepAll();
    }
    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 0), metrics.completed_split_transitions);
    try std.testing.expectEqual(merge_completions_before_retry + 1, metrics.completed_merge_transitions);
    try expectSplitTransitionInactive(&cluster, 0, 9701);
    try expectMergeTransitionInactive(&cluster, 0, 9702);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_src_root, .read_only = true });
        defer source.deinit();
        const source_range = try source.currentRange(std.testing.allocator, 1981);
        defer {
            std.testing.allocator.free(source_range.start);
            std.testing.allocator.free(source_range.end);
        }
        try std.testing.expectEqualStrings("doc:a", source_range.start);
        try std.testing.expectEqualStrings("doc:z", source_range.end);
        const source_state = try source.groupState(std.testing.allocator, 1981);
        defer {
            for (source_state) |entry| {
                std.testing.allocator.free(entry.key);
                std.testing.allocator.free(entry.value);
            }
            std.testing.allocator.free(source_state);
        }
        try std.testing.expectEqual(@as(usize, 2), source_state.len);
        try std.testing.expectEqualStrings("doc:b", source_state[0].key);
        try std.testing.expectEqualStrings("{\"v\":\"left-0\"}", source_state[0].value);
        try std.testing.expectEqualStrings("doc:t", source_state[1].key);
        try std.testing.expectEqualStrings("{\"v\":\"right-0\"}", source_state[1].value);
    }

    var split_dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, split_dst_root);
    defer split_dest.deinit();
    try std.testing.expectEqual(@as(?[]u8, null), try split_dest.get(std.testing.allocator, "doc:t"));

    var receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, merge_receiver_root);
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const merged = (try receiver.get(std.testing.allocator, "doc:u")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(merged);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", merged);
}

test "cluster simulation isolates concurrent merge removal and split retry across restart" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split = std.testing.tmpDir(.{});
    defer tmp_split.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-reverse-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-reverse-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);

    const split_src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-reverse-split-src", .{tmp_split.sub_path});
    defer std.testing.allocator.free(split_src_root);
    const split_dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-reverse-split-dst", .{tmp_split.sub_path});
    defer std.testing.allocator.free(split_dst_root);
    const merge_donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-reverse-merge-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_donor_root);
    const merge_receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-concurrent-reverse-merge-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_receiver_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-1\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-1\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9711:1:1992:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 1991,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = merge_donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:u={\"v\":\"donor-1\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 1993,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = merge_receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:d", .value = "{\"v\":\"receiver-1\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();

        const next_index = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9711,
            .attempt_epoch = 1,
            .source_group_id = 1991,
            .destination_group_id = 1992,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, next_index, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9712,
            .donor_group_id = 1993,
            .receiver_group_id = 1994,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9711,
        .attempt_epoch = 1,
        .source_root_dir = split_src_root,
        .dest_root_dir = split_dst_root,
        .source_group_id = 1991,
        .dest_group_id = 1992,
    });
    defer split.deinit();

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = merge_donor_root,
        .receiver_root_dir = merge_receiver_root,
        .donor_group_id = 1993,
        .receiver_group_id = 1994,
    });
    defer merge.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{
                    .split = split.runtime(),
                    .merge = merge.runtime(),
                },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 24) : (rounds += 1) {
        try cluster.stepAll();
        const split_state = try cluster.node(0).describeSplitTransition(9711);
        const merge_state = try cluster.node(0).describeMergeTransition(9712);
        if (split_state != null and merge_state != null) {
            if (split_state.?.tag != .awaiting_source_start and merge_state.?.tag != .awaiting_receiver_acceptance) break;
        }
    }
    const split_before = (try cluster.node(0).describeSplitTransition(9711)) orelse return error.TestExpectedEqual;
    const merge_before = (try cluster.node(0).describeMergeTransition(9712)) orelse return error.TestExpectedEqual;
    try std.testing.expect(split_before.tag == .bootstrapping_destination or split_before.tag == .ready_to_finalize);
    try std.testing.expect(merge_before.tag == .bootstrapping_receiver or merge_before.tag == .ready_to_finalize);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 8, &.{
        .{
            .upsert_split_transition = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9711,
                .attempt_epoch = 1,
                .source_group_id = 1991,
                .destination_group_id = 1992,
                .phase = .prepare,
                .split_key = "doc:m",
                .source_range_end = "doc:z",
                .rollback_reason = "operator abort concurrent reverse",
            },
        },
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9712,
            .donor_group_id = 1993,
            .receiver_group_id = 1994,
            .phase = .prepare,
            .rollback_reason = "operator abort concurrent reverse",
        } },
    });

    rounds = 0;
    while (rounds < 24) : (rounds += 1) {
        try cluster.stepAll();
        const metrics = cluster.node(0).serviceMetrics();
        if (splitTransitionInactive(try cluster.node(0).observeSplitTransition(9711)) and
            mergeTransitionInactive(try cluster.node(0).observeMergeTransition(9712)) and
            metrics.queued_split_transitions == 0 and
            metrics.queued_merge_transitions == 0)
        {
            break;
        }
    }
    try expectSplitTransitionInactive(&cluster, 0, 9711);
    try expectMergeTransitionInactive(&cluster, 0, 9712);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_merge_transitions);
    try cluster.node(0).retireRolledBackSplitTransition(1300, 10, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9711,
        .attempt_epoch = 1,
        .source_group_id = 1991,
        .destination_group_id = 1992,
        .phase = .prepare,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .rollback_reason = "operator abort concurrent reverse",
    });
    try cluster.node(0).retireRolledBackMergeTransition(1300, 12, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9712,
        .donor_group_id = 1993,
        .receiver_group_id = 1994,
        .phase = .prepare,
        .rollback_reason = "operator abort concurrent reverse",
    });

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();
    try expectSplitTransitionInactive(&cluster, 0, 9711);
    try expectMergeTransitionInactive(&cluster, 0, 9712);
    const split_completions_before_retry = cluster.node(0).serviceMetrics().completed_split_transitions;

    split.deinit();
    split = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9711,
        .attempt_epoch = 2,
        .source_root_dir = split_src_root,
        .dest_root_dir = split_dst_root,
        .source_group_id = 1991,
        .dest_group_id = 1992,
    });

    try cluster.node(0).applyCommittedTransitionCommands(1300, 14, &.{
        .{ .admit_split_transition = .{
            .expected_source_epoch = 1,
            .record = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9711,
                .attempt_epoch = 2,
                .source_group_id = 1991,
                .destination_group_id = 1992,
                .phase = .prepare,
                .split_key = "doc:m",
                .source_range_end = "doc:z",
            },
        } },
    });

    rounds = 0;
    while (rounds < 24 and cluster.node(0).serviceMetrics().completed_split_transitions == split_completions_before_retry) : (rounds += 1) {
        try cluster.stepAll();
    }
    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(split_completions_before_retry + 1, metrics.completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), metrics.completed_merge_transitions);
    try expectSplitTransitionInactive(&cluster, 0, 9711);
    try expectMergeTransitionInactive(&cluster, 0, 9712);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_src_root, .read_only = true });
        defer source.deinit();
        const source_range = try source.currentRange(std.testing.allocator, 1991);
        defer {
            std.testing.allocator.free(source_range.start);
            std.testing.allocator.free(source_range.end);
        }
        try std.testing.expectEqualStrings("doc:a", source_range.start);
        try std.testing.expectEqualStrings("doc:m", source_range.end);
    }

    var split_dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, split_dst_root);
    defer split_dest.deinit();
    const split_range = split_dest.getRange();
    try std.testing.expectEqualStrings("doc:m", split_range.start);
    try std.testing.expectEqualStrings("doc:z", split_range.end);
    const right = (try split_dest.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(right);
    try std.testing.expectEqualStrings("{\"v\":\"right-1\"}", right);

    var receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, merge_receiver_root);
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:m", range.end);
    try std.testing.expectEqual(@as(?[]u8, null), try receiver.get(std.testing.allocator, "doc:u"));
}

test "cluster simulation drives multiple concurrent real transition ids through multiplexed runtime" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split_a = std.testing.tmpDir(.{});
    defer tmp_split_a.cleanup();
    var tmp_split_b = std.testing.tmpDir(.{});
    defer tmp_split_b.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-concurrent-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-concurrent-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);

    const split_a_src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-split-a-src", .{tmp_split_a.sub_path});
    defer std.testing.allocator.free(split_a_src_root);
    const split_a_dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-split-a-dst", .{tmp_split_a.sub_path});
    defer std.testing.allocator.free(split_a_dst_root);
    const split_b_src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-split-b-src", .{tmp_split_b.sub_path});
    defer std.testing.allocator.free(split_b_src_root);
    const split_b_dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-split-b-dst", .{tmp_split_b.sub_path});
    defer std.testing.allocator.free(split_b_dst_root);
    const merge_donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-merge-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_donor_root);
    const merge_receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-multi-merge-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_receiver_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_a_src_root });
        defer source.deinit();
        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-a\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-a\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9801:1:2002:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 2001,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_b_src_root });
        defer source.deinit();
        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:c={\"v\":\"left-b\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:u={\"v\":\"right-b\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9802:1:2004:doc:p") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 2003,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = merge_donor_root });
        defer donor.deinit();
        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:y={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 2005,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = merge_receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:e", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        var next_index = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9801,
            .attempt_epoch = 1,
            .source_group_id = 2001,
            .destination_group_id = 2002,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
        next_index = try seedSimulationSplitTransition(&metadata_store, 1300, next_index, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9802,
            .attempt_epoch = 1,
            .source_group_id = 2003,
            .destination_group_id = 2004,
            .phase = .prepare,
            .split_key = "doc:p",
            .source_range_end = "doc:z",
        });
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, next_index, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9803,
            .donor_group_id = 2005,
            .receiver_group_id = 2006,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split_a = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9801,
        .attempt_epoch = 1,
        .source_root_dir = split_a_src_root,
        .dest_root_dir = split_a_dst_root,
        .source_group_id = 2001,
        .dest_group_id = 2002,
    });
    defer split_a.deinit();
    var split_b = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9802,
        .attempt_epoch = 1,
        .source_root_dir = split_b_src_root,
        .dest_root_dir = split_b_dst_root,
        .source_group_id = 2003,
        .dest_group_id = 2004,
    });
    defer split_b.deinit();
    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = merge_donor_root,
        .receiver_root_dir = merge_receiver_root,
        .donor_group_id = 2005,
        .receiver_group_id = 2006,
    });
    defer merge.deinit();

    var multiplex = transition_runtime_mod.MultiplexedTransitionRuntime.init(std.testing.allocator);
    defer multiplex.deinit();
    try multiplex.addSplit(9801, 1, 2001, 2002, split_a.runtime());
    try multiplex.addSplit(9802, 1, 2003, 2004, split_b.runtime());
    try multiplex.addMerge(2005, 2006, merge.runtime());

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = multiplex.runtime(),
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 32) : (rounds += 1) {
        try cluster.stepAll();
        const split_a_state = try cluster.node(0).describeSplitTransition(9801);
        const split_b_state = try cluster.node(0).describeSplitTransition(9802);
        const merge_state = try cluster.node(0).describeMergeTransition(9803);
        if (split_a_state != null and split_b_state != null and merge_state != null) {
            if (split_a_state.?.tag != .awaiting_source_start and split_b_state.?.tag != .awaiting_source_start and merge_state.?.tag != .awaiting_receiver_acceptance) break;
        }
    }

    try cluster.node(0).applyCommittedTransitionCommands(1300, 11, &.{
        .{ .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9801,
            .attempt_epoch = 1,
            .source_group_id = 2001,
            .destination_group_id = 2002,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
            .rollback_reason = "operator abort multi",
        } },
        .{
            .upsert_split_transition = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9802,
                .attempt_epoch = 1,
                .source_group_id = 2003,
                .destination_group_id = 2004,
                .phase = .prepare,
                .split_key = "doc:p",
                .source_range_end = "doc:z",
                .rollback_reason = "operator abort multi",
            },
        },
    });

    rounds = 0;
    while (rounds < 32) : (rounds += 1) {
        try cluster.stepAll();
        const split_a_obs = try cluster.node(0).observeSplitTransition(9801);
        const split_b_obs = try cluster.node(0).observeSplitTransition(9802);
        if (splitTransitionInactive(split_a_obs) and splitTransitionInactive(split_b_obs)) break;
    }
    try expectSplitTransitionInactive(&cluster, 0, 9801);
    try expectSplitTransitionInactive(&cluster, 0, 9802);
    try cluster.node(0).retireRolledBackSplitTransition(1300, 13, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9801,
        .attempt_epoch = 1,
        .source_group_id = 2001,
        .destination_group_id = 2002,
        .phase = .prepare,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .rollback_reason = "operator abort multi",
    });
    try cluster.node(0).retireRolledBackSplitTransition(1300, 15, .{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9802,
        .attempt_epoch = 1,
        .source_group_id = 2003,
        .destination_group_id = 2004,
        .phase = .prepare,
        .split_key = "doc:p",
        .source_range_end = "doc:z",
        .rollback_reason = "operator abort multi",
    });

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();
    try expectSplitTransitionInactive(&cluster, 0, 9801);
    try expectSplitTransitionInactive(&cluster, 0, 9802);
    const split_completions_before_retry = cluster.node(0).serviceMetrics().completed_split_transitions;
    const merge_completions_before_retry = cluster.node(0).serviceMetrics().completed_merge_transitions;

    split_b.deinit();
    split_b = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9802,
        .attempt_epoch = 2,
        .source_root_dir = split_b_src_root,
        .dest_root_dir = split_b_dst_root,
        .source_group_id = 2003,
        .dest_group_id = 2004,
    });
    try multiplex.addSplit(9802, 2, 2003, 2004, split_b.runtime());

    try cluster.node(0).applyCommittedTransitionCommands(1300, 17, &.{
        .{ .admit_split_transition = .{
            .expected_source_epoch = 1,
            .record = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9802,
                .attempt_epoch = 2,
                .source_group_id = 2003,
                .destination_group_id = 2004,
                .phase = .prepare,
                .split_key = "doc:p",
                .source_range_end = "doc:z",
            },
        } },
    });

    rounds = 0;
    while (rounds < 48 and
        (cluster.node(0).serviceMetrics().completed_split_transitions == split_completions_before_retry or
            cluster.node(0).serviceMetrics().completed_merge_transitions == merge_completions_before_retry)) : (rounds += 1)
    {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(split_completions_before_retry + 1, metrics.completed_split_transitions);
    try std.testing.expectEqual(merge_completions_before_retry, metrics.completed_merge_transitions);
    try expectSplitTransitionInactive(&cluster, 0, 9801);
    try expectSplitTransitionInactive(&cluster, 0, 9802);
    try expectMergeTransitionInactive(&cluster, 0, 9803);

    var split_a_dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, split_a_dst_root);
    defer split_a_dest.deinit();
    try std.testing.expectEqual(@as(?[]u8, null), try split_a_dest.get(std.testing.allocator, "doc:t"));

    var split_b_dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, split_b_dst_root);
    defer split_b_dest.deinit();
    const split_b_range = split_b_dest.getRange();
    try std.testing.expectEqualStrings("doc:p", split_b_range.start);
    try std.testing.expectEqualStrings("doc:z", split_b_range.end);
    const split_b_doc = (try split_b_dest.get(std.testing.allocator, "doc:u")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(split_b_doc);
    try std.testing.expectEqualStrings("{\"v\":\"right-b\"}", split_b_doc);

    var merge_receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, merge_receiver_root);
    defer merge_receiver.deinit();
    const merge_range = merge_receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", merge_range.start);
    try std.testing.expectEqualStrings("doc:z", merge_range.end);
    const merged = (try merge_receiver.get(std.testing.allocator, "doc:y")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(merged);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", merged);
}

test "cluster simulation isolates overlapping same-id split overwrites while other transitions complete" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_split_a = std.testing.tmpDir(.{});
    defer tmp_split_a.cleanup();
    var tmp_split_b = std.testing.tmpDir(.{});
    defer tmp_split_b.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);

    const split_a_src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-split-a-src", .{tmp_split_a.sub_path});
    defer std.testing.allocator.free(split_a_src_root);
    const split_a_dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-split-a-dst", .{tmp_split_a.sub_path});
    defer std.testing.allocator.free(split_a_dst_root);
    const split_b_src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-split-b-src", .{tmp_split_b.sub_path});
    defer std.testing.allocator.free(split_b_src_root);
    const split_b_dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-split-b-dst", .{tmp_split_b.sub_path});
    defer std.testing.allocator.free(split_b_dst_root);
    const merge_donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-merge-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_donor_root);
    const merge_receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-overlap-merge-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(merge_receiver_root);

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_a_src_root });
        defer source.deinit();
        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-a2\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-a2\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9811:1:2012:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 2011,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var source = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = split_b_src_root });
        defer source.deinit();
        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:c={\"v\":\"left-b2\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:u={\"v\":\"right-b2\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:9812:1:2014:doc:p") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 2013,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = merge_donor_root });
        defer donor.deinit();
        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:y={\"v\":\"donor-2\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 2015,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = merge_receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:f", .value = "{\"v\":\"receiver-2\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        var next_index = try seedSimulationSplitTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9811,
            .attempt_epoch = 1,
            .source_group_id = 2011,
            .destination_group_id = 2012,
            .phase = .prepare,
            .split_key = "doc:m",
            .source_range_end = "doc:z",
        });
        next_index = try seedSimulationSplitTransition(&metadata_store, 1300, next_index, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9812,
            .attempt_epoch = 1,
            .source_group_id = 2013,
            .destination_group_id = 2014,
            .phase = .prepare,
            .split_key = "doc:p",
            .source_range_end = "doc:z",
        });
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, next_index, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9813,
            .donor_group_id = 2015,
            .receiver_group_id = 2016,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var split_a = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9811,
        .attempt_epoch = 1,
        .source_root_dir = split_a_src_root,
        .dest_root_dir = split_a_dst_root,
        .source_group_id = 2011,
        .dest_group_id = 2012,
    });
    defer split_a.deinit();
    var split_b = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9812,
        .attempt_epoch = 1,
        .source_root_dir = split_b_src_root,
        .dest_root_dir = split_b_dst_root,
        .source_group_id = 2013,
        .dest_group_id = 2014,
    });
    defer split_b.deinit();
    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = merge_donor_root,
        .receiver_root_dir = merge_receiver_root,
        .donor_group_id = 2015,
        .receiver_group_id = 2016,
    });
    defer merge.deinit();

    var multiplex = transition_runtime_mod.MultiplexedTransitionRuntime.init(std.testing.allocator);
    defer multiplex.deinit();
    try multiplex.addSplit(9811, 1, 2011, 2012, split_a.runtime());
    try multiplex.addSplit(9812, 1, 2013, 2014, split_b.runtime());
    try multiplex.addMerge(2015, 2016, merge.runtime());

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = multiplex.runtime(),
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 32) : (rounds += 1) {
        try cluster.stepAll();
        const split_a_state = try cluster.node(0).describeSplitTransition(9811);
        const split_b_state = try cluster.node(0).describeSplitTransition(9812);
        const merge_state = try cluster.node(0).describeMergeTransition(9813);
        if (split_a_state != null and split_b_state != null and merge_state != null) {
            if (split_a_state.?.tag != .awaiting_source_start and split_b_state.?.tag != .awaiting_source_start and merge_state.?.tag != .awaiting_receiver_acceptance) break;
        }
    }

    try cluster.node(0).applyCommittedTransitionCommands(1300, 11, &.{
        .{ .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9812,
            .attempt_epoch = 1,
            .source_group_id = 2013,
            .destination_group_id = 2014,
            .phase = .prepare,
            .split_key = "doc:p",
            .source_range_end = "doc:z",
            .rollback_reason = "operator abort overlap 1",
        } },
    });
    try cluster.stepAll();

    try cluster.node(0).applyCommittedTransitionCommands(1300, 12, &.{
        .{ .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9812,
            .attempt_epoch = 1,
            .source_group_id = 2013,
            .destination_group_id = 2014,
            .phase = .prepare,
            .split_key = "doc:p",
            .source_range_end = "doc:z",
            .rollback_reason = "operator abort overlap 2",
        } },
    });

    rounds = 0;
    while (rounds < 48) : (rounds += 1) {
        try cluster.stepAll();
        const split_a_done = splitTransitionInactive(try cluster.node(0).observeSplitTransition(9811));
        const split_b_done = splitTransitionInactive(try cluster.node(0).observeSplitTransition(9812));
        const merge_done = mergeTransitionInactive(try cluster.node(0).observeMergeTransition(9813));
        if (split_a_done and split_b_done and merge_done) break;
    }
    try expectSplitTransitionInactive(&cluster, 0, 9811);
    try expectSplitTransitionInactive(&cluster, 0, 9812);
    try expectMergeTransitionInactive(&cluster, 0, 9813);

    try cluster.restartNode(0);

    split_b.deinit();
    split_b = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9812,
        .attempt_epoch = 2,
        .source_root_dir = split_b_src_root,
        .dest_root_dir = split_b_dst_root,
        .source_group_id = 2013,
        .dest_group_id = 2014,
    });
    try multiplex.addSplit(9812, 2, 2013, 2014, split_b.runtime());

    try cluster.node(0).applyCommittedTransitionCommands(1300, 13, &.{
        .{ .admit_split_transition = .{
            .expected_source_epoch = 1,
            .record = .{
                .table_contract = simulation_transition_table_contract,
                .transition_id = 9812,
                .attempt_epoch = 2,
                .source_group_id = 2013,
                .destination_group_id = 2014,
                .phase = .prepare,
                .split_key = "doc:p",
                .source_range_end = "doc:z",
            },
        } },
    });
    rounds = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();
    const split_completions_before_retry = cluster.node(0).serviceMetrics().completed_split_transitions;
    const merge_completions_before_retry = cluster.node(0).serviceMetrics().completed_merge_transitions;

    split_b.deinit();
    split_b = try transition_runtime_mod.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 9812,
        .attempt_epoch = 2,
        .source_root_dir = split_b_src_root,
        .dest_root_dir = split_b_dst_root,
        .source_group_id = 2013,
        .dest_group_id = 2014,
    });
    try multiplex.addSplit(9812, 2, 2013, 2014, split_b.runtime());

    try cluster.node(0).apply(.{
        .upsert_split_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9812,
            .attempt_epoch = 2,
            .source_group_id = 2013,
            .destination_group_id = 2014,
            .split_key = "doc:p",
            .source_range_end = "doc:z",
        },
    });

    rounds = 0;
    while (rounds < 48 and cluster.node(0).serviceMetrics().completed_split_transitions == split_completions_before_retry) : (rounds += 1) {
        try cluster.stepAll();
    }

    const metrics = cluster.node(0).serviceMetrics();
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_split_transitions);
    try std.testing.expectEqual(@as(usize, 0), metrics.queued_merge_transitions);
    try std.testing.expectEqual(split_completions_before_retry + 1, metrics.completed_split_transitions);
    try std.testing.expectEqual(merge_completions_before_retry, metrics.completed_merge_transitions);
    try expectSplitTransitionInactive(&cluster, 0, 9811);
    try expectSplitTransitionInactive(&cluster, 0, 9812);
    try expectMergeTransitionInactive(&cluster, 0, 9813);

    var split_a_dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, split_a_dst_root);
    defer split_a_dest.deinit();
    const split_a_range = split_a_dest.getRange();
    try std.testing.expectEqualStrings("doc:m", split_a_range.start);
    try std.testing.expectEqualStrings("doc:z", split_a_range.end);
    const split_a_doc = (try split_a_dest.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(split_a_doc);
    try std.testing.expectEqualStrings("{\"v\":\"right-a2\"}", split_a_doc);

    var split_b_dest = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, split_b_dst_root);
    defer split_b_dest.deinit();
    const split_b_range = split_b_dest.getRange();
    try std.testing.expectEqualStrings("doc:p", split_b_range.start);
    try std.testing.expectEqualStrings("doc:z", split_b_range.end);
    const split_b_doc = (try split_b_dest.get(std.testing.allocator, "doc:u")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(split_b_doc);
    try std.testing.expectEqualStrings("{\"v\":\"right-b2\"}", split_b_doc);

    var merge_receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, merge_receiver_root);
    defer merge_receiver.deinit();
    const merge_range = merge_receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", merge_range.start);
    try std.testing.expectEqualStrings("doc:z", merge_range.end);
    const merged = (try merge_receiver.get(std.testing.allocator, "doc:y")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(merged);
    try std.testing.expectEqualStrings("{\"v\":\"donor-2\"}", merged);
}

test "cluster simulation ignores active merge removal and rolls back explicitly across restart" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_merge = std.testing.tmpDir(.{});
    defer tmp_merge.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-remove-restart-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-remove-restart-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const replica_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/replicas", .{root_a});
    defer std.testing.allocator.free(replica_root_a);
    const replica_catalog_path_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/catalog.txt", .{root_a});
    defer std.testing.allocator.free(replica_catalog_path_a);
    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-remove-restart-donor", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/queued-merge-remove-restart-receiver", .{tmp_merge.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 1961,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data_mod.SplitDestination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var metadata_store = try metadata_mod.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = replica_root_a });
        defer metadata_store.deinit();
        _ = try seedSimulationMergeTransition(&metadata_store, 1300, 1, .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9611,
            .donor_group_id = 1961,
            .receiver_group_id = 1962,
            .phase = .prepare,
        });
    }

    var metadata_descriptor_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer metadata_descriptor_store.deinit();
    var metadata_factory = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &metadata_descriptor_store,
        .peers = &.{1},
    };

    var merge = try transition_runtime_mod.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 1961,
        .receiver_group_id = 1962,
    });
    defer merge.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{
            .host = .{
                .http = .{
                    .host = .{
                        .local_node_id = 1,
                        .metadata_group_id = 1300,
                        .replica_root_dir = replica_root_a,
                        .replica_catalog_path = replica_catalog_path_a,
                    },
                    .transport = .{ .snapshot = .{ .root_dir = root_a } },
                },
            },
        },
        .{
            .host = .{
                .http = .{
                    .host = .{ .local_node_id = 2 },
                    .transport = .{ .snapshot = .{ .root_dir = root_b } },
                },
            },
        },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{
            .host = .{
                .http = .{ .host = .{ .descriptor_factory = metadata_factory.iface() } },
            },
            .service = .{
                .transition_runtime = .{ .merge = merge.runtime() },
                .transition_authority = simulationTransitionAuthority(),
            },
        },
        .{},
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();

    var rounds: usize = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeMergeTransition(9611)) |state| {
            if (state.tag == .bootstrapping_receiver) break;
        }
    }
    const before_remove = (try cluster.node(0).describeMergeTransition(9611)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata_mod.MergeExecutionStateTag.bootstrapping_receiver, before_remove.tag);

    try cluster.node(0).applyCommittedTransitionCommands(1300, 5, &.{
        .{ .remove_merge_transition = .{ .transition_id = 9611 } },
    });
    try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().completed_merge_transitions);

    const rollback_record = metadata_mod.MergeTransitionRecord{
        .table_contract = simulation_transition_table_contract,
        .transition_id = 9611,
        .donor_group_id = 1961,
        .receiver_group_id = 1962,
        .phase = .prepare,
        .rollback_reason = "operator abort",
    };
    try cluster.node(0).applyCommittedTransitionCommands(1300, 6, &.{
        .{ .upsert_merge_transition = rollback_record },
    });
    rounds = 0;
    while (rounds < 16 and cluster.node(0).serviceMetrics().completed_merge_transitions == 0) : (rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().completed_merge_transitions);
    try cluster.node(0).retireRolledBackMergeTransition(1300, 7, rollback_record);

    try cluster.restartNode(0);

    rounds = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 0), cluster.node(0).serviceMetrics().completed_merge_transitions);
    try expectMergeTransitionInactive(&cluster, 0, 9611);
    var receiver = try data_mod.SplitDestination.initReadOnly(std.testing.allocator, receiver_root);
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:m", range.end);
    try std.testing.expectEqual(@as(?[]u8, null), try receiver.get(std.testing.allocator, "doc:t"));

    try cluster.node(0).applyCommittedTransitionCommands(1300, 9, &.{
        .{ .upsert_merge_transition = .{
            .table_contract = simulation_transition_table_contract,
            .transition_id = 9612,
            .donor_group_id = 1961,
            .receiver_group_id = 1962,
            .phase = .prepare,
        } },
    });

    rounds = 0;
    while (rounds < 16) : (rounds += 1) {
        try cluster.stepAll();
        if (try cluster.node(0).describeMergeTransition(9612)) |state| {
            try std.testing.expect(state.tag == .bootstrapping_receiver or state.tag == .ready_to_finalize);
            break;
        }
    }
    const retried_merge = (try cluster.node(0).describeMergeTransition(9612)) orelse return error.TestExpectedEqual;
    try std.testing.expect(retried_merge.tag == .bootstrapping_receiver or retried_merge.tag == .ready_to_finalize);
}

test "managed http cluster simulation emits leadership gain and loss events across transfer" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-transfer-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-transfer-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-transfer-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3010, &store_a);
    try persist_b.registerStore(3010, &store_b);
    try persist_c.registerStore(3010, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    var exec_a = enrichment_runtime.SimulatedExecutor.init(std.testing.allocator);
    defer exec_a.deinit();
    var exec_b = enrichment_runtime.SimulatedExecutor.init(std.testing.allocator);
    defer exec_b.deinit();
    var leader_runtime_a = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_a.executor());
    var leader_runtime_b = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_b.executor());

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } }, .leader_observer = leader_runtime_a.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } }, .leader_observer = leader_runtime_b.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3010, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3010, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3010, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3010, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3010, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3010, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3010, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3010, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3010, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3010);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3010, 64));

    try cluster.node(0).propose(3010, "leader-transfer-warmup");
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_b, 2, 64));

    try cluster.node(0).transferLeader(3010, 2);
    try std.testing.expect(try cluster.waitForLeaderId(3010, 2, 64));

    var settle_rounds: usize = 0;
    while (settle_rounds < 64 and (!leader_runtime_b.isActive(3010) or leader_runtime_a.isActive(3010))) : (settle_rounds += 1) {
        try cluster.stepAll();
    }

    try std.testing.expect(!leader_runtime_a.isActive(3010));
    try std.testing.expect(leader_runtime_b.isActive(3010));
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.gained_events);
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.lost_events);
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_b.metrics.gained_events);
    try std.testing.expectEqual(@as(u64, 0), leader_runtime_b.metrics.lost_events);
}

test "managed http cluster simulation gates enrichment on explicit readable lease" {
    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/lease-gated-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/lease-gated-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/lease-gated-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    var exec_a = enrichment_runtime.SimulatedExecutor.init(std.testing.allocator);
    defer exec_a.deinit();
    var exec_b = enrichment_runtime.SimulatedExecutor.init(std.testing.allocator);
    defer exec_b.deinit();
    try persist_a.registerStore(3014, &store_a);
    try persist_b.registerStore(3014, &store_b);
    try persist_c.registerStore(3014, &store_c);
    var lease_runtime_a = enrichment_runtime.LeaseGatedLeaderEnrichmentRuntime.init(std.testing.allocator, exec_a.executor());
    defer lease_runtime_a.deinit();
    var lease_runtime_b = enrichment_runtime.LeaseGatedLeaderEnrichmentRuntime.init(std.testing.allocator, exec_b.executor());
    defer lease_runtime_b.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{
            .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } },
            .leader_observer = lease_runtime_a.observer(),
            .read_state_observer = lease_runtime_a.readStateObserver(),
        } },
        .{ .host = .{
            .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } },
            .leader_observer = lease_runtime_b.observer(),
            .read_state_observer = lease_runtime_b.readStateObserver(),
        } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3014, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3014, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3014, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3014, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3014, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3014, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3014, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3014, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3014, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3014);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3014, 64));
    var leader_settle: usize = 0;
    while (leader_settle < 64 and lease_runtime_a.state(3014) == .follower) : (leader_settle += 1) {
        try cluster.stepAll();
    }
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_a.state(3014));
    try std.testing.expect(!lease_runtime_a.isActive(3014));

    try cluster.node(0).enrichmentReadIndexes().requestSearch(3014, .read_index);
    var readable_settle: usize = 0;
    while (readable_settle < 64 and !lease_runtime_a.isActive(3014)) : (readable_settle += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_a.isActive(3014));
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().read_index_requests);

    try cluster.node(0).propose(3014, "lease-gated-transfer");
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_b, 2, 64));
    try cluster.node(0).transferLeader(3014, 2);
    try std.testing.expect(try cluster.waitForLeaderId(3014, 2, 64));

    var settle_rounds: usize = 0;
    while (settle_rounds < 64 and (lease_runtime_a.isActive(3014) or lease_runtime_b.state(3014) != .awaiting_readable)) : (settle_rounds += 1) {
        try cluster.stepAll();
    }

    try std.testing.expect(!lease_runtime_a.isActive(3014));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.follower, lease_runtime_a.state(3014));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_b.state(3014));
    try std.testing.expect(!lease_runtime_b.isActive(3014));

    try cluster.node(1).enrichmentReadIndexes().requestSearch(3014, .read_index);
    readable_settle = 0;
    while (readable_settle < 64 and !lease_runtime_b.isActive(3014)) : (readable_settle += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_b.isActive(3014));
    try std.testing.expectEqual(@as(usize, 1), cluster.node(1).serviceMetrics().read_index_requests);

    try std.testing.expect(try lease_runtime_b.revokeReadable(3014));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_b.state(3014));
    try std.testing.expect(!lease_runtime_b.isActive(3014));

    try cluster.node(1).enrichmentReadIndexes().requestLookup(3014, .read_index);
    readable_settle = 0;
    while (readable_settle < 64 and !lease_runtime_b.isActive(3014)) : (readable_settle += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_b.isActive(3014));
    try std.testing.expectEqual(@as(usize, 2), cluster.node(1).serviceMetrics().read_index_requests);

    try std.testing.expect(try lease_runtime_b.revokeReadable(3014));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_b.state(3014));
    try std.testing.expect(!lease_runtime_b.isActive(3014));

    try cluster.node(1).enrichmentReadIndexes().requestScan(3014, .read_index);
    readable_settle = 0;
    while (readable_settle < 64 and !lease_runtime_b.isActive(3014)) : (readable_settle += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_b.isActive(3014));
    try std.testing.expectEqual(@as(usize, 3), cluster.node(1).serviceMetrics().read_index_requests);
}

test "managed http cluster simulation gates real db enrichment runtimes on read index" {
    const embedder_mod = @import("antfly_local_sources").storage_db_enrichment_embedder;

    const Resolver = struct {
        root: []const u8,

        fn iface(self: *@This()) db_enrichment_runtime_factory.GroupDbPathResolver {
            return .{
                .ptr = self,
                .vtable = &.{
                    .resolve_path = resolvePath,
                },
            };
        }

        fn resolvePath(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try std.fmt.allocPrint(alloc, "{s}/group-{d}", .{ self.root, group_id });
        }
    };

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/lease-gated-db-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/lease-gated-db-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/lease-gated-db-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);
    const enrich_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_a});
    defer std.testing.allocator.free(enrich_root_a);
    const enrich_root_b = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_b});
    defer std.testing.allocator.free(enrich_root_b);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3015, &store_a);
    try persist_b.registerStore(3015, &store_b);
    try persist_c.registerStore(3015, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    var deterministic_a = embedder_mod.DeterministicDenseEmbedder{};
    var deterministic_b = embedder_mod.DeterministicDenseEmbedder{};
    var resolver_a = Resolver{ .root = enrich_root_a };
    var resolver_b = Resolver{ .root = enrich_root_b };
    var db_factory_a = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-1",
                .dense_embedder = deterministic_a.interface(),
            },
        },
        .owner_id = "node-1",
    }, resolver_a.iface());
    var db_factory_b = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-2",
                .dense_embedder = deterministic_b.interface(),
            },
        },
        .owner_id = "node-2",
    }, resolver_b.iface());

    var exec_a = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_a.iface(),
    );
    defer exec_a.deinit();
    var exec_b = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_b.iface(),
    );
    defer exec_b.deinit();
    var lease_runtime_a = enrichment_runtime.LeaseGatedLeaderEnrichmentRuntime.init(std.testing.allocator, exec_a.executor());
    defer lease_runtime_a.deinit();
    var lease_runtime_b = enrichment_runtime.LeaseGatedLeaderEnrichmentRuntime.init(std.testing.allocator, exec_b.executor());
    defer lease_runtime_b.deinit();

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{
            .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } },
            .leader_observer = lease_runtime_a.observer(),
            .read_state_observer = lease_runtime_a.readStateObserver(),
        } },
        .{ .host = .{
            .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } },
            .leader_observer = lease_runtime_b.observer(),
            .read_state_observer = lease_runtime_b.readStateObserver(),
        } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3015, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3015, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3015, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3015, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3015, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3015, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3015, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3015, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3015, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3015);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3015, 64));

    var settle_rounds: usize = 0;
    while (settle_rounds < 64 and lease_runtime_a.state(3015) == .follower) : (settle_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_a.state(3015));
    try std.testing.expect(!lease_runtime_a.isActive(3015));
    try std.testing.expect(!lease_runtime_b.isActive(3015));

    try cluster.node(0).enrichmentReadIndexes().requestSearch(3015, .read_index);
    settle_rounds = 0;
    while (settle_rounds < 64 and !lease_runtime_a.isActive(3015)) : (settle_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_a.isActive(3015));
    try std.testing.expectEqual(@as(usize, 1), cluster.node(0).serviceMetrics().read_index_requests);

    try cluster.node(0).transferLeader(3015, 2);
    try std.testing.expect(try cluster.waitForLeaderId(3015, 2, 64));

    settle_rounds = 0;
    while (settle_rounds < 64 and (lease_runtime_a.isActive(3015) or lease_runtime_b.state(3015) != .awaiting_readable)) : (settle_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(!lease_runtime_a.isActive(3015));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.follower, lease_runtime_a.state(3015));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_b.state(3015));
    try std.testing.expect(!lease_runtime_b.isActive(3015));

    try cluster.node(1).enrichmentReadIndexes().requestSearch(3015, .read_index);
    settle_rounds = 0;
    while (settle_rounds < 64 and !lease_runtime_b.isActive(3015)) : (settle_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_b.isActive(3015));
    try std.testing.expectEqual(@as(usize, 1), cluster.node(1).serviceMetrics().read_index_requests);

    try std.testing.expect(try lease_runtime_b.revokeReadable(3015));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_b.state(3015));
    try std.testing.expect(!lease_runtime_b.isActive(3015));

    try cluster.node(1).enrichmentReadIndexes().requestLookup(3015, .read_index);
    settle_rounds = 0;
    while (settle_rounds < 64 and !lease_runtime_b.isActive(3015)) : (settle_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_b.isActive(3015));
    try std.testing.expectEqual(@as(usize, 2), cluster.node(1).serviceMetrics().read_index_requests);

    try std.testing.expect(try lease_runtime_b.revokeReadable(3015));
    try std.testing.expectEqual(enrichment_runtime.LeaseReadState.awaiting_readable, lease_runtime_b.state(3015));
    try std.testing.expect(!lease_runtime_b.isActive(3015));

    try cluster.node(1).enrichmentReadIndexes().requestScan(3015, .read_index);
    settle_rounds = 0;
    while (settle_rounds < 64 and !lease_runtime_b.isActive(3015)) : (settle_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(lease_runtime_b.isActive(3015));
    try std.testing.expectEqual(@as(usize, 3), cluster.node(1).serviceMetrics().read_index_requests);
}

test "managed http cluster simulation starts real db enrichment runtimes across leader transfer" {
    const embedder_mod = @import("antfly_local_sources").storage_db_enrichment_embedder;

    const Resolver = struct {
        root: []const u8,

        fn iface(self: *@This()) db_enrichment_runtime_factory.GroupDbPathResolver {
            return .{
                .ptr = self,
                .vtable = &.{
                    .resolve_path = resolvePath,
                },
            };
        }

        fn resolvePath(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try std.fmt.allocPrint(alloc, "{s}/group-{d}", .{ self.root, group_id });
        }
    };

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-transfer-db-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-transfer-db-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-transfer-db-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);
    const enrich_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_a});
    defer std.testing.allocator.free(enrich_root_a);
    const enrich_root_b = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_b});
    defer std.testing.allocator.free(enrich_root_b);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3011, &store_a);
    try persist_b.registerStore(3011, &store_b);
    try persist_c.registerStore(3011, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    var deterministic_a = embedder_mod.DeterministicDenseEmbedder{};
    var deterministic_b = embedder_mod.DeterministicDenseEmbedder{};
    var resolver_a = Resolver{ .root = enrich_root_a };
    var resolver_b = Resolver{ .root = enrich_root_b };
    var db_factory_a = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-1",
                .dense_embedder = deterministic_a.interface(),
            },
        },
        .owner_id = "node-1",
    }, resolver_a.iface());
    var db_factory_b = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-2",
                .dense_embedder = deterministic_b.interface(),
            },
        },
        .owner_id = "node-2",
    }, resolver_b.iface());

    var exec_a = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_a.iface(),
    );
    defer exec_a.deinit();
    var exec_b = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_b.iface(),
    );
    defer exec_b.deinit();
    var leader_runtime_a = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_a.executor());
    var leader_runtime_b = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_b.executor());

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } }, .leader_observer = leader_runtime_a.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } }, .leader_observer = leader_runtime_b.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } } } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3011, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3011, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3011, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3011);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3011, 64));

    try cluster.node(0).propose(3011, "leader-transfer-db-runtime");
    try std.testing.expect(try waitForLastIndexInCluster(&cluster, &store_b, 2, 64));

    try cluster.node(0).transferLeader(3011, 2);
    try std.testing.expect(try cluster.waitForLeaderId(3011, 2, 64));

    var settle_rounds: usize = 0;
    while (settle_rounds < 64 and (!leader_runtime_b.isActive(3011) or leader_runtime_a.isActive(3011))) : (settle_rounds += 1) {
        try cluster.stepAll();
    }

    try std.testing.expect(!leader_runtime_a.isActive(3011));
    try std.testing.expect(leader_runtime_b.isActive(3011));
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.gained_events);
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.lost_events);
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_b.metrics.gained_events);

    try cluster.restartNode(1);

    const restarted_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(restarted_b);

    try cluster.node(0).apply(.{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = restarted_b, .metadata = "" }} } });
    try cluster.node(2).apply(.{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = restarted_b, .metadata = "" }} } });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3011, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });

    var restart_rounds: usize = 0;
    while (restart_rounds < 96 and leader_runtime_b.isActive(3011)) : (restart_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(!leader_runtime_b.isActive(3011));
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_b.metrics.lost_events);

    const leader_after_restart = try cluster.waitForLeader(3011, 96);
    if (leader_after_restart == 1) {
        var settle_a: usize = 0;
        while (settle_a < 64 and !leader_runtime_a.isActive(3011)) : (settle_a += 1) {
            try cluster.stepAll();
        }
        try std.testing.expect(leader_runtime_a.isActive(3011));
        try std.testing.expectEqual(@as(u64, 2), leader_runtime_a.metrics.gained_events);
    } else if (leader_after_restart == 2) {
        var settle_b: usize = 0;
        while (settle_b < 64 and !leader_runtime_b.isActive(3011)) : (settle_b += 1) {
            try cluster.stepAll();
        }
        try std.testing.expect(leader_runtime_b.isActive(3011));
        try std.testing.expectEqual(@as(u64, 2), leader_runtime_b.metrics.gained_events);
    } else {
        try std.testing.expectEqual(@as(?u64, 3), leader_after_restart);
        try std.testing.expect(!leader_runtime_a.isActive(3011));
        try std.testing.expect(!leader_runtime_b.isActive(3011));
    }
}

test "managed http cluster simulation fences real db enrichment runtimes across leader restart" {
    const embedder_mod = @import("antfly_local_sources").storage_db_enrichment_embedder;

    const Resolver = struct {
        root: []const u8,

        fn iface(self: *@This()) db_enrichment_runtime_factory.GroupDbPathResolver {
            return .{
                .ptr = self,
                .vtable = &.{
                    .resolve_path = resolvePath,
                },
            };
        }

        fn resolvePath(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try std.fmt.allocPrint(alloc, "{s}/group-{d}", .{ self.root, group_id });
        }
    };

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-restart-db-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-restart-db-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-restart-db-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);
    const enrich_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_a});
    defer std.testing.allocator.free(enrich_root_a);
    const enrich_root_b = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_b});
    defer std.testing.allocator.free(enrich_root_b);
    const enrich_root_c = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_c});
    defer std.testing.allocator.free(enrich_root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3012, &store_a);
    try persist_b.registerStore(3012, &store_b);
    try persist_c.registerStore(3012, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    var deterministic_a = embedder_mod.DeterministicDenseEmbedder{};
    var deterministic_b = embedder_mod.DeterministicDenseEmbedder{};
    var deterministic_c = embedder_mod.DeterministicDenseEmbedder{};
    var resolver_a = Resolver{ .root = enrich_root_a };
    var resolver_b = Resolver{ .root = enrich_root_b };
    var resolver_c = Resolver{ .root = enrich_root_c };
    var db_factory_a = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-1",
                .dense_embedder = deterministic_a.interface(),
            },
        },
        .owner_id = "node-1",
    }, resolver_a.iface());
    var db_factory_b = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-2",
                .dense_embedder = deterministic_b.interface(),
            },
        },
        .owner_id = "node-2",
    }, resolver_b.iface());
    var db_factory_c = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-3",
                .dense_embedder = deterministic_c.interface(),
            },
        },
        .owner_id = "node-3",
    }, resolver_c.iface());

    var exec_a = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_a.iface(),
    );
    defer exec_a.deinit();
    var exec_b = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_b.iface(),
    );
    defer exec_b.deinit();
    var exec_c = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_c.iface(),
    );
    defer exec_c.deinit();
    var leader_runtime_a = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_a.executor());
    var leader_runtime_b = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_b.executor());
    var leader_runtime_c = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_c.executor());

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } }, .leader_observer = leader_runtime_a.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } }, .leader_observer = leader_runtime_b.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } }, .leader_observer = leader_runtime_c.observer() } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3012, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3012, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3012, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3012);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3012, 64));

    var leader_settle: usize = 0;
    while (leader_settle < 64 and !leader_runtime_a.isActive(3012)) : (leader_settle += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(leader_runtime_a.isActive(3012));
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.gained_events);

    try cluster.restartNode(0);

    const restarted_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(restarted_a);
    try cluster.node(1).apply(.{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = restarted_a, .metadata = "" }} } });
    try cluster.node(2).apply(.{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = restarted_a, .metadata = "" }} } });
    try cluster.node(0).applyBatch(&.{
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3012, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });

    var fence_rounds: usize = 0;
    while (fence_rounds < 96 and leader_runtime_a.isActive(3012)) : (fence_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(!leader_runtime_a.isActive(3012));
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.lost_events);

    const leader_after_restart = try cluster.waitForLeader(3012, 96);
    try std.testing.expect(leader_after_restart != null);

    if (leader_after_restart == 1) {
        var settle_a: usize = 0;
        while (settle_a < 64 and !leader_runtime_a.isActive(3012)) : (settle_a += 1) {
            try cluster.stepAll();
        }
        try std.testing.expect(leader_runtime_a.isActive(3012));
        try std.testing.expectEqual(@as(u64, 2), leader_runtime_a.metrics.gained_events);
        try std.testing.expect(!leader_runtime_b.isActive(3012));
        try std.testing.expect(!leader_runtime_c.isActive(3012));
    } else if (leader_after_restart == 2) {
        var settle_b: usize = 0;
        while (settle_b < 64 and !leader_runtime_b.isActive(3012)) : (settle_b += 1) {
            try cluster.stepAll();
        }
        try std.testing.expect(leader_runtime_b.isActive(3012));
        try std.testing.expectEqual(@as(u64, 1), leader_runtime_b.metrics.gained_events);
        try std.testing.expect(!leader_runtime_a.isActive(3012));
        try std.testing.expect(!leader_runtime_c.isActive(3012));
    } else {
        try std.testing.expectEqual(@as(?u64, 3), leader_after_restart);
        var settle_c: usize = 0;
        while (settle_c < 64 and !leader_runtime_c.isActive(3012)) : (settle_c += 1) {
            try cluster.stepAll();
        }
        try std.testing.expect(leader_runtime_c.isActive(3012));
        try std.testing.expectEqual(@as(u64, 1), leader_runtime_c.metrics.gained_events);
        try std.testing.expect(!leader_runtime_a.isActive(3012));
        try std.testing.expect(!leader_runtime_b.isActive(3012));
    }
}

test "managed http cluster simulation fences real db enrichment runtimes across ordinary leader loss" {
    const embedder_mod = @import("antfly_local_sources").storage_db_enrichment_embedder;

    const Resolver = struct {
        root: []const u8,

        fn iface(self: *@This()) db_enrichment_runtime_factory.GroupDbPathResolver {
            return .{
                .ptr = self,
                .vtable = &.{
                    .resolve_path = resolvePath,
                },
            };
        }

        fn resolvePath(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try std.fmt.allocPrint(alloc, "{s}/group-{d}", .{ self.root, group_id });
        }
    };

    var tmp_a = std.testing.tmpDir(.{});
    defer tmp_a.cleanup();
    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    var tmp_c = std.testing.tmpDir(.{});
    defer tmp_c.cleanup();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-loss-db-a", .{tmp_a.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-loss-db-b", .{tmp_b.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/leader-loss-db-c", .{tmp_c.sub_path});
    defer std.testing.allocator.free(root_c);
    const enrich_root_a = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_a});
    defer std.testing.allocator.free(enrich_root_a);
    const enrich_root_b = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_b});
    defer std.testing.allocator.free(enrich_root_b);
    const enrich_root_c = try std.fmt.allocPrint(std.testing.allocator, "{s}/enrich", .{root_c});
    defer std.testing.allocator.free(enrich_root_c);

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var persist_a = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_a.deinit();
    var persist_b = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_b.deinit();
    var persist_c = StorageRecorder{ .alloc = std.testing.allocator };
    defer persist_c.deinit();
    try persist_a.registerStore(3013, &store_a);
    try persist_b.registerStore(3013, &store_b);
    try persist_c.registerStore(3013, &store_c);

    var factory_a = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_a,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_b = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_b,
        .peers = &.{ 1, 2, 3 },
    };
    var factory_c = SimulationDescriptorFactory{
        .alloc = std.testing.allocator,
        .store = &store_c,
        .peers = &.{ 1, 2, 3 },
    };

    var deterministic_a = embedder_mod.DeterministicDenseEmbedder{};
    var deterministic_b = embedder_mod.DeterministicDenseEmbedder{};
    var deterministic_c = embedder_mod.DeterministicDenseEmbedder{};
    var resolver_a = Resolver{ .root = enrich_root_a };
    var resolver_b = Resolver{ .root = enrich_root_b };
    var resolver_c = Resolver{ .root = enrich_root_c };
    var db_factory_a = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-1",
                .dense_embedder = deterministic_a.interface(),
            },
        },
        .owner_id = "node-1",
    }, resolver_a.iface());
    var db_factory_b = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-2",
                .dense_embedder = deterministic_b.interface(),
            },
        },
        .owner_id = "node-2",
    }, resolver_b.iface());
    var db_factory_c = db_enrichment_runtime_factory.OpenDbRuntimeFactory.init(std.testing.allocator, .{
        .open_options = .{
            .enrichment = .{
                .owner_id = "node-3",
                .dense_embedder = deterministic_c.interface(),
            },
        },
        .owner_id = "node-3",
    }, resolver_c.iface());

    var exec_a = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_a.iface(),
    );
    defer exec_a.deinit();
    var exec_b = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_b.iface(),
    );
    defer exec_b.deinit();
    var exec_c = db_enrichment_executor.DbEnrichmentExecutor.init(
        std.testing.allocator,
        .{ .backend = .threaded },
        db_factory_c.iface(),
    );
    defer exec_c.deinit();
    var leader_runtime_a = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_a.executor());
    var leader_runtime_b = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_b.executor());
    var leader_runtime_c = enrichment_runtime.LeaderEnrichmentRuntime.init(exec_c.executor());

    const configs = [_]ManagedHttpHostSimulationConfig{
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 1 }, .transport = .{ .snapshot = .{ .root_dir = root_a } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 2 }, .transport = .{ .snapshot = .{ .root_dir = root_b } } } } },
        .{ .host = .{ .http = .{ .host = .{ .local_node_id = 3 }, .transport = .{ .snapshot = .{ .root_dir = root_c } } } } },
    };
    const deps = [_]ManagedHttpHostSimulationDeps{
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_a.iface(), .runtime_hooks = .{ .group_storage = persist_a.iface() } } }, .leader_observer = leader_runtime_a.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_b.iface(), .runtime_hooks = .{ .group_storage = persist_b.iface() } } }, .leader_observer = leader_runtime_b.observer() } },
        .{ .host = .{ .http = .{ .host = .{ .descriptor_factory = factory_c.iface(), .runtime_hooks = .{ .group_storage = persist_c.iface() } } }, .leader_observer = leader_runtime_c.observer() } },
    };

    var cluster = try ManagedHttpClusterSimulation.init(std.testing.allocator, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();

    const base_a = try cluster.node(0).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_a);
    const base_b = try cluster.node(1).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_b);
    const base_c = try cluster.node(2).baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_c);

    try cluster.node(0).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3013, .replica_id = 1, .local_node_id = 1 }, .peer_node_ids = &.{ 2, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3013, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3013, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(1).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3013, .replica_id = 2, .local_node_id = 2 }, .peer_node_ids = &.{ 1, 3 } } },
        .{ .upsert_peer_route = .{ .group_id = 3013, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3013, .node_id = 3, .endpoints = &.{.{ .protocol = .http, .address = base_c, .metadata = "" }} } },
    });
    try cluster.node(2).applyBatch(&.{
        .{ .upsert_replica_intent = .{ .record = .{ .group_id = 3013, .replica_id = 3, .local_node_id = 3 }, .peer_node_ids = &.{ 1, 2 } } },
        .{ .upsert_peer_route = .{ .group_id = 3013, .node_id = 1, .endpoints = &.{.{ .protocol = .http, .address = base_a, .metadata = "" }} } },
        .{ .upsert_peer_route = .{ .group_id = 3013, .node_id = 2, .endpoints = &.{.{ .protocol = .http, .address = base_b, .metadata = "" }} } },
    });

    try cluster.stepAll();
    try cluster.node(0).campaignGroup(3013);
    try std.testing.expectEqual(@as(?u64, 1), try cluster.waitForLeader(3013, 64));

    var leader_settle: usize = 0;
    while (leader_settle < 64 and !leader_runtime_a.isActive(3013)) : (leader_settle += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(leader_runtime_a.isActive(3013));
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.gained_events);

    const blackhole = [_]peer_resolver.PeerEndpoint{
        .{ .protocol = .http, .address = "http://127.0.0.1:1", .metadata = "" },
    };
    try std.testing.expectEqual(@as(usize, 1), try cluster.node(0).upsertPeerRoute(3013, 2, blackhole[0..]));
    try std.testing.expectEqual(@as(usize, 1), try cluster.node(0).upsertPeerRoute(3013, 3, blackhole[0..]));

    var loss_rounds: usize = 0;
    while (loss_rounds < 128 and leader_runtime_a.isActive(3013)) : (loss_rounds += 1) {
        try cluster.stepAll();
    }
    try std.testing.expect(!leader_runtime_a.isActive(3013));
    try std.testing.expectEqual(@as(u64, 1), leader_runtime_a.metrics.lost_events);

    const leader_after_loss = try cluster.waitForLeader(3013, 128);
    try std.testing.expect(leader_after_loss == 2 or leader_after_loss == 3);

    if (leader_after_loss == 2) {
        var settle_b: usize = 0;
        while (settle_b < 64 and !leader_runtime_b.isActive(3013)) : (settle_b += 1) {
            try cluster.stepAll();
        }
        try std.testing.expect(leader_runtime_b.isActive(3013));
        try std.testing.expectEqual(@as(u64, 1), leader_runtime_b.metrics.gained_events);
        try std.testing.expect(!leader_runtime_c.isActive(3013));
    } else {
        var settle_c: usize = 0;
        while (settle_c < 64 and !leader_runtime_c.isActive(3013)) : (settle_c += 1) {
            try cluster.stepAll();
        }
        try std.testing.expect(leader_runtime_c.isActive(3013));
        try std.testing.expectEqual(@as(u64, 1), leader_runtime_c.metrics.gained_events);
        try std.testing.expect(!leader_runtime_b.isActive(3013));
    }
}
