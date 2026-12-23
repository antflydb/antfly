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

//! Node drain lifecycle against the production metadata apply path.
//!
//! The scenario drives metadata/storage/raft_apply_store.zig with committed
//! transition commands (request/cancel/finalize shutdown, placement CAS and
//! removal, store reports) over an in-memory system keyspace, and plays the
//! operator, the placement controller and the data node itself. Their choices
//! are interleaved by the VOPR scheduler. With a trace context it writes one
//! NDJSON event per step, carrying the durable state read back after the
//! apply, for zig/specs/tla/metadata/TraceAntflyNodeDrainLifecycle.tla.
//!
//! The finalize preflight is the driver's own copy of node_operations.zig
//! nodeFinalizeUnsafe (that function is private and needs an admin
//! snapshot); everything after the proposal is production apply code.

const std = @import("std");
const vopr = @import("vopr");
const mem_backend = @import("antfly_local_sources").storage_mem_backend;
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const raft_core = @import("raft_engine").core;
const apply_store = @import("../metadata/storage/raft_apply_store.zig");
const raft_state_machine = @import("../raft/state_machine/mod.zig");
const table_manager = @import("../metadata/table_manager.zig");
const raft_reconciler = @import("../raft/reconciler.zig");

const Allocator = std.mem.Allocator;

const metadata_group: u64 = 24;
const target_node: u64 = 12;
const other_node: u64 = 13;
const group_ids = [2]u64{ 41, 42 };
const group_names = [2][]const u8{ "g1", "g2" };

fn transitionId(action: []const u8) u64 {
    return vopr.id.derive("transition", vopr.id.stable("scenario", Scenario.name), vopr.id.digest(action));
}

const Action = enum {
    request,
    retry_request,
    cancel,
    finalize_propose,
    finalize_apply,
    place_propose_g1,
    place_propose_g2,
    place_apply_g1,
    place_apply_g2,
    evacuate_g1,
    evacuate_g2,
    host_g1,
    host_g2,
    teardown_g1,
    teardown_g2,
    report,

    fn group(self: Action) ?usize {
        return switch (self) {
            .place_propose_g1, .place_apply_g1, .evacuate_g1, .host_g1, .teardown_g1 => 0,
            .place_propose_g2, .place_apply_g2, .evacuate_g2, .host_g2, .teardown_g2 => 1,
            else => null,
        };
    }

    /// Model action this step corresponds to (AntflyNodeDrainLifecycle).
    fn eventName(self: Action) []const u8 {
        return switch (self) {
            .request => "RequestShutdown",
            .retry_request => "RetryRequestShutdown",
            .cancel => "CancelShutdown",
            .finalize_propose => "FinalizePropose",
            .finalize_apply => "FinalizeApply",
            .place_propose_g1, .place_propose_g2 => "PlacementPropose",
            .place_apply_g1, .place_apply_g2 => "PlacementApply",
            .evacuate_g1, .evacuate_g2 => "EvacuateReplica",
            .host_g1, .host_g2 => "NodeHost",
            .teardown_g1, .teardown_g2 => "NodeTeardown",
            .report => "NodeReport",
        };
    }
};

const Lifecycle = enum { active, draining, finalizing, deleted };

/// Durable state of the target node, read back from the apply store.
const Durable = struct {
    lifecycle: Lifecycle = .active,
    drain: bool = false,
    placement: [2]bool = .{ false, false },
    placement_version: [2]u64 = .{ 0, 0 },
    debt: [2]bool = .{ false, false },

    fn placed(self: Durable) bool {
        return self.placement[0] or self.placement[1];
    }
    fn indebted(self: Durable) bool {
        return self.debt[0] or self.debt[1];
    }
    fn draining(self: Durable) bool {
        return self.lifecycle == .draining or self.lifecycle == .finalizing;
    }
};

pub const Scenario = struct {
    pub const name: []const u8 = "node-drain-lifecycle";
    pub const version: u32 = 1;
    const no_delete_with_placement = vopr.id.stable("property", name ++ ".no_delete_with_placement");
    const drained = vopr.id.stable("property", name ++ ".node_deleted");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = no_delete_with_placement, .name = name ++ ".no_delete_with_placement", .kind = .always },
        .{ .id = drained, .name = name ++ ".node_deleted", .kind = .reachable },
    };

    pub const TraceContext = struct { writer: *std.Io.Writer };

    const State = struct {
        allocator: Allocator,
        backend: mem_backend.Backend,
        system_store: backend_erased.Store,
        store: apply_store.RaftApplyStore,
        index: u64 = 0,
        durable: Durable = .{},
        deleted_with_placement: bool = false,
        // Driver-side state (operator, placement controller, data node).
        scale_down: bool = false,
        cancels: u8 = 0,
        finalize_pending: bool = false,
        pending_place: [2]?bool = .{ null, null },
        placed_once: [2]bool = .{ true, false },
        hosted: [2]bool = .{ true, false },
        trace: ?*std.Io.Writer = null,

        fn apply(self: *State, command: apply_store.TransitionCommand) !void {
            const data = try apply_store.encodeTransitionCommand(self.allocator, command);
            defer self.allocator.free(data);
            self.index += 1;
            const entries = try raft_state_machine.encodeCommittedEntries(self.allocator, &[_]raft_core.Entry{
                .{ .term = 1, .index = self.index, .entry_type = .normal, .data = data },
            });
            defer self.allocator.free(entries);
            try self.store.snapshotBuilder().applyBatch(.{
                .group_id = metadata_group,
                .commit_index = self.index,
                .entries_bytes = entries,
            });
        }

        fn refresh(self: *State) !void {
            var next: Durable = .{ .lifecycle = .deleted };
            const nodes = try self.store.listNodes(self.allocator, metadata_group);
            defer self.store.freeNodes(self.allocator, nodes);
            for (nodes) |node| {
                if (node.node_id != target_node) continue;
                next.lifecycle = if (table_manager.nodeLifecycleActive(node.lifecycle))
                    .active
                else if (table_manager.nodeLifecycleFinalizing(node.lifecycle))
                    .finalizing
                else
                    .draining;
            }
            const stores = try self.store.listStores(self.allocator, metadata_group);
            defer self.store.freeStores(self.allocator, stores);
            for (stores) |store| {
                if (store.node_id != target_node) continue;
                next.drain = next.drain or store.drain_requested;
                for (store.group_statuses) |status| {
                    for (group_ids, 0..) |group_id, i| {
                        if (status.group_id == group_id) next.debt[i] = true;
                    }
                }
            }
            const intents = try self.store.listPlacementIntents(self.allocator, metadata_group);
            defer self.store.freePlacementIntents(self.allocator, intents);
            for (intents) |intent| {
                if (intent.record.local_node_id != target_node) continue;
                for (group_ids, 0..) |group_id, i| {
                    if (intent.record.group_id != group_id) continue;
                    next.placement[i] = true;
                    next.placement_version[i] = intent.record.metadata_version;
                }
            }
            self.durable = next;
            if (next.lifecycle == .deleted and next.placed()) self.deleted_with_placement = true;
        }

        fn reportStore(self: *State) !void {
            var statuses: [2]table_manager.GroupStatusReport = undefined;
            var count: usize = 0;
            for (group_ids, 0..) |group_id, i| {
                if (!self.hosted[i]) continue;
                statuses[count] = .{ .group_id = group_id, .local_voter = true, .voter_count = 2, .updated_at_millis = self.index };
                count += 1;
            }
            try self.apply(.{ .upsert_store = .{
                .store_id = target_node,
                .node_id = target_node,
                .role = "data",
                .health_class = "healthy",
                .live = true,
                .group_statuses = statuses[0..count],
            } });
        }

        fn place(self: *State, i: usize, expected_drain: bool) !void {
            try self.apply(.{ .upsert_replica_intent = .{
                .expected_metadata_version = null,
                .expected_version_fence = 0,
                .expected_target_drain_requested = expected_drain,
                .replacement = .{
                    .record = .{ .group_id = group_ids[i], .replica_id = 1, .local_node_id = target_node },
                    .store_id = target_node,
                    .peer_node_ids = &.{ target_node, other_node },
                },
            } });
        }

        fn writeEvent(self: *State, event_name: []const u8, group: ?usize) void {
            const w = self.trace orelse return;
            const d = self.durable;
            w.print("{{\"tag\":\"antfly-trace\",\"event\":{{\"name\":\"{s}\",\"group\":\"{s}\",\"state\":{{\"node\":\"{s}\",\"drain\":{},\"placement\":[", .{
                event_name,
                if (group) |i| group_names[i] else "",
                @tagName(d.lifecycle),
                d.drain,
            }) catch return;
            writeGroups(w, d.placement);
            w.writeAll("],\"debt\":[") catch return;
            writeGroups(w, d.debt);
            w.writeAll("]}}}\n") catch return;
        }
    };

    fn writeGroups(w: *std.Io.Writer, set: [2]bool) void {
        var first = true;
        for (set, 0..) |member, i| {
            if (!member) continue;
            w.print("{s}\"{s}\"", .{ if (first) "" else ",", group_names[i] }) catch return;
            first = false;
        }
    }

    pub const World = struct { state: *State };

    pub fn init(allocator: Allocator) !World {
        return initWithContext(allocator, null);
    }

    pub fn initWithContext(allocator: Allocator, opaque_context: ?*anyopaque) !World {
        const state = try allocator.create(State);
        errdefer allocator.destroy(state);
        state.* = .{
            .allocator = allocator,
            .backend = mem_backend.Backend.init(allocator, .{}),
            .system_store = undefined,
            .store = undefined,
        };
        errdefer state.backend.close();
        state.system_store = try state.backend.runtimeStore(allocator, .{ .name = "node-drain-metadata" });
        errdefer state.system_store.deinit();
        state.store = try apply_store.RaftApplyStore.init(allocator, .{
            .root_dir = "node-drain-vopr",
            .borrowed_store = &state.system_store,
        });
        errdefer state.store.deinit();
        if (opaque_context) |context_ptr| {
            const context: *TraceContext = @ptrCast(@alignCast(context_ptr));
            state.trace = context.writer;
        }

        // Target node 12 hosts g1 (voters 12, 13) and has reported it; node 13
        // is the surviving voter. g2 starts unplaced.
        try state.apply(.{ .upsert_node = .{ .node_id = target_node, .role = "data", .lifecycle = table_manager.node_lifecycle_active } });
        try state.apply(.{ .upsert_node = .{ .node_id = other_node, .role = "data", .lifecycle = table_manager.node_lifecycle_active } });
        try state.reportStore();
        try state.apply(.{ .upsert_store = .{ .store_id = other_node, .node_id = other_node, .role = "data", .health_class = "healthy", .live = true } });
        try state.place(0, false);
        try state.refresh();
        state.writeEvent("Init", null);
        return .{ .state = state };
    }

    pub fn deinit(world: *World, allocator: Allocator) void {
        const state = world.state;
        state.store.deinit();
        state.system_store.deinit();
        state.backend.close();
        allocator.destroy(state);
        world.* = undefined;
    }

    fn enabled(state: *const State, action: Action) bool {
        const d = state.durable;
        const g = action.group();
        return switch (action) {
            .request => d.lifecycle != .deleted and !state.scale_down,
            .retry_request => state.scale_down and d.draining(),
            .cancel => d.draining() and state.cancels < 1,
            .finalize_propose => !state.finalize_pending and d.draining() and !d.placed() and !d.indebted(),
            .finalize_apply => state.finalize_pending,
            .place_propose_g1, .place_propose_g2 => d.lifecycle == .active and !d.drain and !d.placement[g.?] and
                state.pending_place[g.?] == null and !state.placed_once[g.?],
            .place_apply_g1, .place_apply_g2 => state.pending_place[g.?] != null,
            .evacuate_g1, .evacuate_g2 => d.draining() and d.placement[g.?],
            .host_g1, .host_g2 => d.placement[g.?] and !state.hosted[g.?],
            .teardown_g1, .teardown_g2 => state.hosted[g.?] and !d.placement[g.?],
            .report => d.lifecycle != .deleted and !std.mem.eql(bool, &d.debt, &state.hosted),
        };
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: Allocator) !void {
        inline for (comptime std.meta.tags(Action)) |action| {
            if (enabled(world.state, action)) {
                const kind: vopr.transition.Kind = switch (action) {
                    .request, .retry_request, .cancel, .finalize_propose => .workload,
                    .host_g1, .host_g2, .teardown_g1, .teardown_g2, .report => .scheduler,
                    else => .maintenance,
                };
                try list.append(allocator, .{ .id = transitionId(@tagName(action)), .name = name ++ "." ++ @tagName(action), .kind = kind });
            }
        }
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: Allocator) !vopr.outcome.TransitionOutcome {
        const state = world.state;
        const action = inline for (comptime std.meta.tags(Action)) |candidate| {
            if (selected.id == transitionId(@tagName(candidate))) break candidate;
        } else return error.InvalidNodeDrainTransition;
        if (!enabled(state, action)) return error.InvalidNodeDrainTransition;
        const g = action.group();
        switch (action) {
            .request, .retry_request => {
                try state.apply(.{ .request_node_shutdown = .{ .node_id = target_node } });
                state.scale_down = true;
            },
            .cancel => {
                try state.apply(.{ .cancel_node_shutdown = .{ .node_id = target_node } });
                state.scale_down = false;
                state.cancels += 1;
            },
            .finalize_propose => state.finalize_pending = true,
            .finalize_apply => {
                try state.apply(.{ .finalize_node_shutdown = .{ .node_id = target_node } });
                state.finalize_pending = false;
            },
            .place_propose_g1, .place_propose_g2 => state.pending_place[g.?] = state.durable.drain,
            .place_apply_g1, .place_apply_g2 => {
                try state.place(g.?, state.pending_place[g.?].?);
                state.pending_place[g.?] = null;
                state.placed_once[g.?] = true;
            },
            .evacuate_g1, .evacuate_g2 => try state.apply(.{ .remove_replica_intent = .{
                .group_id = group_ids[g.?],
                .local_node_id = target_node,
                .expected_metadata_version = state.durable.placement_version[g.?],
            } }),
            .host_g1, .host_g2 => state.hosted[g.?] = true,
            .teardown_g1, .teardown_g2 => state.hosted[g.?] = false,
            .report => try state.reportStore(),
        }
        try state.refresh();
        state.writeEvent(action.eventName(), g);
        try events.emitNamed(allocator, .domain, selected.name, @backingInt(state.durable.lifecycle));
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: Allocator) !void {
        const d = world.state.durable;
        try builder.addNamed(allocator, name ++ ".lifecycle", @backingInt(d.lifecycle));
        try builder.addNamed(allocator, name ++ ".drain", @intFromBool(d.drain));
        try builder.addNamed(allocator, name ++ ".placement", @as(i64, @intFromBool(d.placement[0])) | (@as(i64, @intFromBool(d.placement[1])) << 1));
        try builder.addNamed(allocator, name ++ ".debt", @as(i64, @intFromBool(d.debt[0])) | (@as(i64, @intFromBool(d.debt[1])) << 1));
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: Allocator) !void {
        const state = world.state;
        try sink.check(allocator, no_delete_with_placement, !state.deleted_with_placement);
        try sink.check(allocator, drained, state.durable.lifecycle == .deleted);
    }

    pub fn done(world: *World) bool {
        const state = world.state;
        return state.durable.lifecycle == .deleted and !state.hosted[0] and !state.hosted[1] and !state.finalize_pending;
    }
};

pub fn replayToTrace(allocator: Allocator, artifact: *const vopr.trace.Trace, writer: *std.Io.Writer) !vopr.trace.Trace {
    if (!std.mem.eql(u8, artifact.header.scenario, Scenario.name)) return error.UnsupportedDomainScenario;
    var context = Scenario.TraceContext{ .writer = writer };
    return vopr.replay.exactWithContext(Scenario, allocator, artifact, &context);
}
