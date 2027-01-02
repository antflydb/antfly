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

//! Distributed split/merge campaign shared by the public HTTP cluster and
//! the deterministic paired consensus cluster. Keep the choice IDs, weights,
//! batch bodies and observations together so a seed means the same history.
const std = @import("std");
const vopr = @import("vopr");

pub const split_seed_batch_body =
    \\{"inserts":{"doc:a":{"title":"alpha","body":"hello left side","status":"published"},"doc:m":{"title":"mid","body":"hello middle side","status":"published"},"doc:z":{"title":"zeta","body":"hello right side","status":"published"}}}
;
pub const split_left_cutover_body =
    \\{"deletes":["doc:m","doc:z"],"sync_level":"full_index"}
;
pub const split_post_batch_body =
    \\{"inserts":{"doc:b":{"title":"beta","body":"hello left beta","status":"published"},"doc:y":{"title":"gamma","body":"hello right gamma","status":"published"}},"sync_level":"full_text"}
;
pub const split_left_post_batch_body =
    \\{"inserts":{"doc:b":{"title":"beta","body":"hello left beta","status":"published"}},"sync_level":"full_index"}
;
pub const split_right_post_batch_body =
    \\{"inserts":{"doc:y":{"title":"gamma","body":"hello right gamma","status":"published"}},"sync_level":"full_index"}
;

pub const AutomaticSplitPublicTrafficFailureMode = enum(u8) {
    none,
    restart_metadata_leader,
    restart_source_group_leader,
    partition_metadata_leader,
    partition_then_restart_source_with_storage_crash,
};

pub const AutomaticMergePublicTrafficFailureMode = enum(u8) {
    none,
    restart_metadata_leader,
    restart_donor_group_leader,
    partition_metadata_leader,
};

pub const Schedule = extern struct {
    delayed_transport: bool,
    split_failure: AutomaticSplitPublicTrafficFailureMode,
    merge_failure: AutomaticMergePublicTrafficFailureMode,
};

pub fn Scenario(comptime Driver: type) type {
    return struct {
        pub const name: []const u8 = if (@hasDecl(Driver, "name")) Driver.name else "distributed-data-vopr";
        pub const version: u32 = if (@hasDecl(Driver, "version")) Driver.version else 2;

        const completed_property = vopr.id.stable("property", "distributed_data.split_merge_completed");
        const acknowledged_property = vopr.id.stable("property", "distributed_data.acknowledged_data_survives");
        pub const properties = &[_]vopr.property.Declaration{
            .{ .id = completed_property, .name = "distributed_data.split_merge_completed", .kind = .reachable },
            .{ .id = acknowledged_property, .name = "distributed_data.acknowledged_data_survives", .kind = .always },
        };

        const Stage = enum { transport, split_fault, merge_fault, execute, done };
        const delayed_off_id = vopr.id.stable("transition", "distributed_data.transport.immediate");
        const delayed_on_id = vopr.id.stable("transition", "distributed_data.transport.delayed");
        const split_restart_metadata_id = vopr.id.stable("transition", "distributed_data.split.restart_metadata_leader");
        const split_restart_source_id = vopr.id.stable("transition", "distributed_data.split.restart_source_leader");
        const split_partition_metadata_id = vopr.id.stable("transition", "distributed_data.split.partition_metadata_leader");
        const merge_none_id = vopr.id.stable("transition", "distributed_data.merge.no_additional_fault");
        const merge_restart_metadata_id = vopr.id.stable("transition", "distributed_data.merge.restart_metadata_leader");
        const merge_restart_donor_id = vopr.id.stable("transition", "distributed_data.merge.restart_donor_leader");
        const merge_partition_metadata_id = vopr.id.stable("transition", "distributed_data.merge.partition_metadata_leader");
        const execute_id = vopr.id.stable("transition", "distributed_data.execute_split_merge_history");

        /// Regression schedule from base seed 0xa17f5500, history 1.
        pub const partition_both = [_]vopr.id.StableId{
            delayed_on_id, split_partition_metadata_id, merge_partition_metadata_id, execute_id,
        };

        pub const World = struct {
            context: Driver.Context,
            stage: Stage = .transport,
            delayed_transport: bool = false,
            split_failure: AutomaticSplitPublicTrafficFailureMode = .partition_metadata_leader,
            merge_failure: AutomaticMergePublicTrafficFailureMode = .none,
            completed: bool = false,
        };

        pub fn init(a: std.mem.Allocator) !World {
            return initWithContext(a, null);
        }

        pub fn initWithSeed(a: std.mem.Allocator, seed: u64) !World {
            if (comptime @hasDecl(Driver, "bindSeed")) return .{ .context = Driver.bindSeed(seed) };
            return init(a);
        }

        pub fn initWithContext(_: std.mem.Allocator, ptr: ?*anyopaque) !World {
            return .{ .context = try Driver.bind(ptr) };
        }

        pub fn deinit(_: *World, _: std.mem.Allocator) void {}

        pub fn enumerate(world: *World, list: *vopr.transition.List, alloc: std.mem.Allocator) !void {
            switch (world.stage) {
                .transport => {
                    try list.append(alloc, .{ .id = delayed_off_id, .name = "distributed_data.transport.immediate", .kind = .scheduler });
                    try list.append(alloc, .{ .id = delayed_on_id, .name = "distributed_data.transport.delayed", .kind = .scheduler, .weight = 3 });
                },
                .split_fault => {
                    try list.append(alloc, .{ .id = split_restart_metadata_id, .name = "distributed_data.split.restart_metadata_leader", .kind = .fault });
                    try list.append(alloc, .{ .id = split_restart_source_id, .name = "distributed_data.split.restart_source_leader", .kind = .fault });
                    try list.append(alloc, .{ .id = split_partition_metadata_id, .name = "distributed_data.split.partition_metadata_leader", .kind = .fault, .weight = 2 });
                },
                .merge_fault => {
                    try list.append(alloc, .{ .id = merge_none_id, .name = "distributed_data.merge.no_additional_fault", .kind = .fault, .weight = 3 });
                    try list.append(alloc, .{ .id = merge_restart_metadata_id, .name = "distributed_data.merge.restart_metadata_leader", .kind = .fault });
                    try list.append(alloc, .{ .id = merge_restart_donor_id, .name = "distributed_data.merge.restart_donor_leader", .kind = .fault });
                    try list.append(alloc, .{ .id = merge_partition_metadata_id, .name = "distributed_data.merge.partition_metadata_leader", .kind = .fault });
                },
                .execute => try list.append(alloc, .{ .id = execute_id, .name = "distributed_data.execute_split_merge_history", .kind = .workload }),
                .done => {},
            }
        }

        pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, alloc: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
            switch (world.stage) {
                .transport => {
                    world.delayed_transport = selected.id == delayed_on_id;
                    if (!world.delayed_transport and selected.id != delayed_off_id) return error.InvalidDistributedDataTransportChoice;
                    world.stage = .split_fault;
                },
                .split_fault => {
                    world.split_failure = if (selected.id == split_restart_metadata_id)
                        .restart_metadata_leader
                    else if (selected.id == split_restart_source_id)
                        .restart_source_group_leader
                    else if (selected.id == split_partition_metadata_id)
                        .partition_metadata_leader
                    else
                        return error.InvalidDistributedDataSplitFaultChoice;
                    world.stage = .merge_fault;
                },
                .merge_fault => {
                    world.merge_failure = if (selected.id == merge_none_id)
                        .none
                    else if (selected.id == merge_restart_metadata_id)
                        .restart_metadata_leader
                    else if (selected.id == merge_restart_donor_id)
                        .restart_donor_group_leader
                    else if (selected.id == merge_partition_metadata_id)
                        .partition_metadata_leader
                    else
                        return error.InvalidDistributedDataMergeFaultChoice;
                    world.stage = .execute;
                },
                .execute => {
                    if (selected.id != execute_id) return error.InvalidDistributedDataExecuteChoice;
                    try Driver.run(alloc, world.context, events, .{
                        .delayed_transport = world.delayed_transport,
                        .split_failure = world.split_failure,
                        .merge_failure = world.merge_failure,
                    });
                    world.completed = true;
                    world.stage = .done;
                },
                .done => return error.DistributedDataVoprAlreadyDone,
            }
            try events.emit(alloc, .{
                .id = vopr.id.stable("event", "distributed_data.phase_completed"),
                .name = "distributed_data.phase_completed",
                .kind = if (world.completed) .client_response else .state_change,
                .payload_digest = @backingInt(world.stage),
            });
            return if (world.completed)
                vopr.outcome.TransitionOutcome.targetReached("distributed_data.split_merge_completed", @backingInt(world.stage))
            else
                vopr.outcome.TransitionOutcome.applied();
        }

        pub fn observe(world: *World, builder: *vopr.observation.Builder, alloc: std.mem.Allocator) !void {
            try builder.addNamed(alloc, "distributed_data.stage", @backingInt(world.stage));
            try builder.addNamed(alloc, "distributed_data.transport_delayed", @intFromBool(world.delayed_transport));
            try builder.addNamed(alloc, "distributed_data.split_fault", @backingInt(world.split_failure));
            try builder.addNamed(alloc, "distributed_data.merge_fault", @backingInt(world.merge_failure));
            try builder.addNamed(alloc, "distributed_data.storage_crash_required", 1);
            try builder.addNamed(alloc, "distributed_data.acknowledged_documents", if (world.completed) 5 else 0);
        }

        pub fn evaluate(world: *World, sink: *vopr.property.Sink, alloc: std.mem.Allocator) !void {
            try sink.check(alloc, completed_property, world.completed);
            // The terminal physical transition returns only after the public
            // five-document reference model and single-shard profile pass.
            try sink.check(alloc, acknowledged_property, !world.completed or world.stage == .done);
        }

        pub fn done(world: *World) bool {
            return world.stage == .done;
        }
    };
}
