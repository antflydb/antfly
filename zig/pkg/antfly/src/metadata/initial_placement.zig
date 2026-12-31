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
const record_reader = @import("antfly-json").records;
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;
const group_ids = @import("antfly_local_sources").common_group_ids;
const manager = @import("table_manager.zig");
const InitialPlacementProof = @import("fk_generation_publication.zig").InitialPlacementProof;

pub const max_bytes = 1024 * 1024;
pub const Backend = enum { raft, quepaxa };

pub const RestoreReservation = struct {
    plan_id: [16]u8,
    plan_digest: [32]u8,

    fn validate(self: RestoreReservation) !void {
        if (std.mem.allEqual(u8, &self.plan_id, 0) or std.mem.allEqual(u8, &self.plan_digest, 0))
            return error.InvalidInitialPlacement;
    }
};

const transition_state = @import("transition_state.zig");

pub const SplitReservation = struct {
    transition_id: u64,
    attempt_epoch: u64,
    source_group_id: u64,

    pub fn fromRecord(record: transition_state.SplitTransitionRecord) SplitReservation {
        return .{ .transition_id = record.transition_id, .attempt_epoch = record.attempt_epoch, .source_group_id = record.source_group_id };
    }

    pub fn allowsDestination(record: transition_state.SplitTransitionRecord) bool {
        return record.rollback_reason == null and switch (record.phase) {
            .bootstrap_peer, .replay_deltas, .cutover_pending, .finalizing => true,
            else => false,
        };
    }

    pub fn validate(self: SplitReservation, destination_group_id: u64) !void {
        try group_ids.requireDataGroupId(self.source_group_id);
        if (self.transition_id == 0 or self.attempt_epoch == 0 or self.source_group_id == destination_group_id)
            return error.InvalidInitialPlacement;
    }
};

pub const SplitOwner = struct {
    table_name: []const u8,
    start_key: []const u8,
    end_key: []const u8,
    identity: transition_state.TransitionIdentity,
    publication: ?@import("quepaxa_split_cutover.zig").Publication = null,

    pub fn jsonStringify(self: SplitOwner, writer: anytype) !void {
        try writePlacementJson(self, writer, &.{"publication"});
    }
};

pub const AdmissionRequest = struct {
    group_id: u64,
    node_id: u64,
    store_id: u64,
    restore: bool = false,
    split: ?SplitReservation = null,
    retained_merge: ?u64 = null,
    /// Return only catalog identity for a native handoff. Never grants a mount.
    native_return_source: bool = false,

    pub fn jsonStringify(self: AdmissionRequest, writer: anytype) !void {
        return writePlacementJson(self, writer, &.{ "restore", "split", "retained_merge", "native_return_source" });
    }

    pub fn validate(self: AdmissionRequest) !void {
        try group_ids.requireDataGroupId(self.group_id);
        if (self.node_id == 0 or self.store_id == 0) return error.InvalidInitialPlacement;
        if (self.native_return_source and (self.restore or self.split != null or self.retained_merge != null))
            return error.InvalidInitialPlacement;
        if (self.retained_merge) |id| if (id == 0 or self.split != null) return error.InvalidInitialPlacement;
        if (self.split) |proof| {
            if (self.restore) return error.InvalidInitialPlacement;
            try proof.validate(self.group_id);
        }
    }
};

test "native Raft return identity keeps mount admission and unsupported selectors separate" {
    const a = std.testing.allocator;
    const Initial = struct { group_id: u64, node_id: u64, store_id: u64 };
    var request: AdmissionRequest = .{ .group_id = 701, .node_id = 1, .store_id = 101 };
    const old = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(old);
    const legacy = try std.json.parseFromSlice(Initial, a, old, .{});
    defer legacy.deinit();
    try std.testing.expectEqual(request.group_id, legacy.value.group_id);
    request.native_return_source = true;
    try request.validate();
    const encoded = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(encoded);
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(Initial, a, encoded, .{}));
    const decoded = try std.json.parseFromSlice(AdmissionRequest, a, encoded, .{});
    defer decoded.deinit();
    try std.testing.expectEqualDeep(request, decoded.value);
    request.restore = true;
    try std.testing.expectError(error.InvalidInitialPlacement, request.validate());
    request.restore = false;
    request.retained_merge = 7;
    try std.testing.expectError(error.InvalidInitialPlacement, request.validate());
    request.retained_merge = null;
    request.split = .{ .source_group_id = 702, .transition_id = 1, .attempt_epoch = 1 };
    try std.testing.expectError(error.InvalidInitialPlacement, request.validate());
}

pub const PrivateInitial = struct {
    table_name: []const u8,
    start_key: []const u8,
    end_key: []const u8,
    storage: @FieldType(manager.TableRecord, "storage"),
    bootstrap: @import("antfly_local_sources").storage_db_relational_initial_child_publication.Bootstrap,

    pub fn requireReservation(self: PrivateInitial, proof: InitialPlacementProof) !void {
        try self.bootstrap.validate();
        if (self.table_name.len == 0 or self.bootstrap.namespace.table_id != proof.child_table_id or
            !std.mem.eql(u8, &self.bootstrap.plan_id, &proof.plan_id) or
            !std.mem.eql(u8, &self.bootstrap.plan_digest, &proof.plan_digest) or
            (self.end_key.len != 0 and std.mem.order(u8, self.start_key, self.end_key) != .lt))
            return error.InvalidInitialPlacement;
    }
};

pub const RestoreOwner = struct {
    table_name: []const u8,
    scope: @import("antfly_local_sources").storage_db_restore_staging_contract.Scope,
    published: bool,
};

/// Keep required field names disjoint from Admission. An older responder
/// that ignores the selector cannot authorize a source, and a source record
/// cannot admit a stopped or draining store as a live voter.
pub const NativeReturnSource = struct {
    original: Genesis,
    placement: PlacementIntent,
    successor: ?@import("quepaxa_successor_plan.zig").Serving,
};

pub const Admission = struct {
    pub const max_wire_bytes = 128 * 1024;

    genesis: Genesis,
    intent: PlacementIntent,
    private_initial: ?PrivateInitial = null,
    restore_owner: ?RestoreOwner = null,
    split_owner: ?SplitOwner = null,
    successor: ?@import("quepaxa_successor_plan.zig").Serving = null,
    retained_range: ?manager.RangeRecord = null,

    pub fn jsonStringify(self: Admission, writer: anytype) !void {
        try writePlacementJson(self, writer, &.{ "private_initial", "restore_owner", "split_owner", "successor", "retained_range" });
    }
};

pub const Genesis = struct {
    table_id: u64,
    group_id: u64,
    /// Same order as the voter roster in every published placement.
    members: []const Member,
    fk_reservation: ?InitialPlacementProof = null,
    restore_reservation: ?RestoreReservation = null,
    split_reservation: ?SplitReservation = null,

    pub fn jsonStringify(self: Genesis, writer: anytype) !void {
        try writePlacementJson(self, writer, &.{ "fk_reservation", "restore_reservation", "split_reservation" });
    }

    pub const Member = struct {
        node_id: u64,
        store_id: u64,
        root_incarnation: u128,
        root_public_key: [32]u8,

        pub fn matchesStore(self: Member, store: manager.StoreRecord) bool {
            return store.node_id == self.node_id and store.store_id == self.store_id and
                store.replica_root_incarnation == self.root_incarnation and
                std.meta.eql(store.replica_root_public_key, self.root_public_key);
        }
    };

    pub fn validate(self: Genesis) !void {
        try group_ids.requireDataGroupId(self.group_id);
        if (self.table_id == 0 or self.members.len == 0 or self.members.len > 255)
            return error.InvalidInitialPlacement;
        try validateReservation(self.table_id, self.fk_reservation);
        if (self.restore_reservation) |proof| {
            try proof.validate();
            if (self.fk_reservation != null or !supportsHostedVoterCount(self.members.len)) return error.InvalidInitialPlacement;
        }
        if (self.split_reservation) |proof| {
            try proof.validate(self.group_id);
            if (self.fk_reservation != null or self.restore_reservation != null or !supportsHostedVoterCount(self.members.len))
                return error.InvalidInitialPlacement;
        }
        for (self.members, 0..) |member, i| {
            if (member.node_id == 0 or member.store_id == 0 or member.root_incarnation == 0 or
                std.mem.allEqual(u8, &member.root_public_key, 0)) return error.InvalidInitialPlacement;
            for (self.members[0..i]) |prior| {
                if (prior.node_id == member.node_id or prior.store_id == member.store_id or
                    prior.root_incarnation == member.root_incarnation or
                    std.mem.eql(u8, &prior.root_public_key, &member.root_public_key)) return error.InvalidInitialPlacement;
            }
        }
    }

    pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Genesis) {
        if (bytes.len > max_bytes) return error.InvalidInitialPlacement;
        var parsed = try record_reader.parseFromSlice(Genesis, a, bytes, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        try parsed.value.validate();
        return parsed;
    }

    pub fn matchesPlacement(self: Genesis, placement: PlacementIntent) bool {
        return placement.record.metadata_version == 1 and
            placement.record.initial_fk_root_generation == @as(u64, @intFromBool(self.fk_reservation != null)) and
            self.matchesPlacementRoster(placement);
    }

    pub fn matchesSuccessorPlacement(self: Genesis, placement: PlacementIntent) bool {
        return placement.record.metadata_version > 1 and placement.record.initial_fk_root_generation == 0 and
            self.matchesPlacementRoster(placement);
    }

    fn matchesPlacementRoster(self: Genesis, placement: PlacementIntent) bool {
        const record = placement.record;
        if (record.group_id != self.group_id or record.bootstrap_mode != .quepaxa_genesis or
            record.replica_id == 0 or record.replica_id > self.members.len or
            record.initial_fk_root_generation != @as(u64, @intFromBool(self.fk_reservation != null and record.metadata_version == 1)) or
            record.snapshot_bootstrap != null or record.backup_restore_bootstrap != null or
            placement.peer_node_ids.len != self.members.len or placement.learner_node_ids.len != 0 or
            placement.serving_state != .serving or placement.relocation_generation != 0)
            return false;
        const member = self.members[@intCast(record.replica_id - 1)];
        if (record.local_node_id != member.node_id or placement.store_id != member.store_id) return false;
        for (self.members, placement.peer_node_ids) |peer, node_id| {
            if (peer.node_id != node_id) return false;
        }
        return true;
    }
};

pub const Command = struct {
    table_id: u64,
    group_id: u64,
    placements: []const PlacementIntent,
    fk_reservation: ?InitialPlacementProof = null,
    restore_reservation: ?RestoreReservation = null,
    split_reservation: ?SplitReservation = null,
    canceling_restore: bool = false,

    pub fn jsonStringify(self: Command, writer: anytype) !void {
        try writePlacementJson(self, writer, &.{ "fk_reservation", "restore_reservation", "split_reservation", "canceling_restore" });
    }

    pub fn validate(self: Command) !void {
        try group_ids.requireDataGroupId(self.group_id);
        if (self.table_id == 0 or self.placements.len == 0 or self.placements.len > std.math.maxInt(u16))
            return error.InvalidInitialPlacement;
        const mode = self.placements[0].record.bootstrap_mode;
        if (mode != .empty and mode != .quepaxa_genesis) return error.InvalidInitialPlacement;
        try validateReservation(self.table_id, self.fk_reservation);
        if (self.canceling_restore and self.restore_reservation == null) return error.InvalidInitialPlacement;
        if (self.restore_reservation) |proof| {
            try proof.validate();
            if (self.fk_reservation != null or (mode == .quepaxa_genesis and !supportsHostedVoterCount(self.placements.len)))
                return error.InvalidInitialPlacement;
        }
        if (self.split_reservation) |proof| {
            try proof.validate(self.group_id);
            if (self.fk_reservation != null or self.restore_reservation != null or mode != .quepaxa_genesis or !supportsHostedVoterCount(self.placements.len))
                return error.InvalidInitialPlacement;
        }
        if (mode == .quepaxa_genesis and self.placements.len > 255) return error.InvalidInitialPlacement;
        for (self.placements, 0..) |placement, i| {
            const record = placement.record;
            if (record.group_id != self.group_id or record.local_node_id == 0 or record.replica_id != i + 1 or
                placement.store_id == 0 or record.bootstrap_mode != mode or record.metadata_version != 0 or
                record.initial_fk_root_generation != 0 or record.snapshot_bootstrap != null or record.backup_restore_bootstrap != null or
                placement.serving_state != .serving or placement.learner_node_ids.len != 0 or
                placement.relocation_generation != 0 or placement.relocation_source_node_id != 0 or placement.relocation_source_store_id != 0 or
                placement.relocation_doc_count_watermark != 0 or placement.relocation_disk_bytes_watermark != 0 or
                placement.relocation_target_sequence != 0 or placement.relocation_applied_sequence != 0 or
                placement.peer_node_ids.len != self.placements.len)
                return error.InvalidInitialPlacement;
            for (placement.peer_node_ids, self.placements) |node, member| {
                if (node != member.record.local_node_id) return error.InvalidInitialPlacement;
            }
            for (self.placements[0..i]) |previous| {
                if (record.local_node_id == previous.record.local_node_id or placement.store_id == previous.store_id)
                    return error.InvalidInitialPlacement;
            }
        }
    }
};

fn validateReservation(table: u64, proof: ?InitialPlacementProof) !void {
    if (proof) |value| {
        if (value.child_table_id != table or value.range_id == 0 or
            std.mem.allEqual(u8, &value.plan_id, 0) or std.mem.allEqual(u8, &value.plan_digest, 0))
            return error.InvalidInitialPlacement;
    }
}

pub fn writePlacementJson(value: anytype, writer: anytype, comptime optional: []const []const u8) !void {
    try writer.beginObject();
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
        var include = true;
        inline for (optional) |field| {
            if (comptime std.mem.eql(u8, name, field)) {
                include = if (@TypeOf(@field(value, name)) == bool) @field(value, name) else @field(value, name) != null;
            }
        }
        if (include) {
            try writer.objectField(name);
            try writer.write(@field(value, name));
        }
    }
    try writer.endObject();
}

pub fn splitEligible(table: manager.TableRecord, source: manager.RangeRecord) bool {
    // The source is already public; a completed restore remains part of
    // its identity. Ordered split apply separately verifies that identity.
    return eligibleRestore(table, .quepaxa) and source.restore_backup_id.len == 0 and
        source.restore_artifact_backup_id.len == 0 and table.storage.engine == .local and
        table.storage_migration == null and table.sql_materialized_view_id == null;
}

pub fn splitDestination(record: transition_state.SplitTransitionRecord) ?manager.RangeRecord {
    return .{
        .group_id = record.destination_group_id,
        .range_id = record.destination_group_id,
        .table_id = record.table_contract.table_id,
        .start_key = record.split_key orelse return null,
        .end_key = record.source_range_end,
        .doc_identity_shard_id = record.table_contract.target_identity.shard_id,
        .doc_identity_range_id = record.table_contract.target_identity.range_id,
    };
}

/// The same widths select the data host, recovery reader and successor.
/// A single replica is explicitly requested by placement policy. It still
/// commits to the local WAL and has no availability if that voter is down.
pub const HostedRoster = enum(usize) {
    one = 1,
    three = 3,
    five = 5,

    pub fn fromCount(count: usize) ?HostedRoster {
        return std.enums.fromInt(HostedRoster, count);
    }
};

pub const max_hosted_voters = @backingInt(HostedRoster.five);

pub fn supportsHostedVoterCount(count: usize) bool {
    return HostedRoster.fromCount(count) != null;
}

pub fn eligibleRestore(table: manager.TableRecord, backend: Backend) bool {
    return table.sql_persistence == null and switch (backend) {
        .raft => table.desired_replica_count != 0,
        .quepaxa => supportsHostedVoterCount(table.desired_replica_count),
    };
}

pub fn eligible(table: manager.TableRecord, range: manager.RangeRecord) bool {
    return table.sql_persistence == null and table.desired_replica_count != 0 and
        range.restore_backup_id.len == 0 and range.restore_artifact_backup_id.len == 0 and
        std.mem.allEqual(u8, &range.restore_admission_fingerprint, 0) and
        std.mem.allEqual(u8, &range.completed_restore_fingerprint, 0);
}

pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
    if (bytes.len > max_bytes) return error.InvalidInitialPlacement;
    var parsed = try record_reader.parseFromSlice(Command, a, bytes, .{});
    errdefer parsed.deinit();
    try parsed.value.validate();
    return parsed;
}
