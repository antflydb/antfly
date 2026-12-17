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

//! Application identity shared by routed QuePaxa shards and metadata.
const std = @import("std");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const protocol = @import("../common/data_raft_protocol.zig");
const Blake3 = std.crypto.hash.Blake3;

pub fn start(domain: []const u8, metadata_group: u64, metadata_incarnation: [32]u8, table_id: u64) !Blake3 {
    if (table_id == 0 or metadata_group == 0 or !incarnation.isValid(metadata_incarnation))
        return error.InvalidTableBinding;
    var hash = Blake3.init(.{});
    hash.update(domain);
    hash.update(&metadata_incarnation);
    var fields: [18]u8 = undefined;
    std.mem.writeInt(u16, fields[0..2], protocol.batch_row_producer_protocol_version, .big);
    std.mem.writeInt(u64, fields[2..10], metadata_group, .big);
    std.mem.writeInt(u64, fields[10..18], table_id, .big);
    hash.update(&fields);
    return hash;
}

pub fn finish(hash: *Blake3, table: []const u8) !u64 {
    if (table.len == 0) return error.InvalidTableBinding;
    hash.update(table);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    const id = std.mem.readInt(u64, digest[0..8], .big);
    return if (id != 0) id else error.InvalidTableBinding;
}

pub const routed_domain = "antfly-quepaxa-routed-table-v1";

pub fn routed(metadata_group: u64, metadata_incarnation: [32]u8, table_id: u64, table: []const u8) !u64 {
    var hash = try start(routed_domain, metadata_group, metadata_incarnation, table_id);
    return finish(&hash, table);
}

pub fn initialForeignKey(metadata_group: u64, metadata_incarnation: [32]u8, table_id: u64, table: []const u8, proof: @import("../metadata/fk_generation_publication.zig").InitialPlacementProof) !u64 {
    if (proof.child_table_id != table_id or proof.range_id == 0 or
        std.mem.allEqual(u8, &proof.plan_id, 0) or std.mem.allEqual(u8, &proof.plan_digest, 0)) return error.InvalidTableBinding;
    var hash = try start("antfly-quepaxa-initial-fk-table-v1", metadata_group, metadata_incarnation, table_id);
    hash.update(&proof.plan_id);
    hash.update(&proof.plan_digest);
    var range: [8]u8 = undefined;
    std.mem.writeInt(u64, &range, proof.range_id, .big);
    hash.update(&range);
    return finish(&hash, table);
}

pub fn splitDestination(metadata_group: u64, metadata_incarnation: [32]u8, table_id: u64, table: []const u8, reservation: @import("../metadata/initial_placement.zig").SplitReservation, group: u64) !u64 {
    try @import("antfly_local_sources").common_group_ids.requireDataGroupId(group);
    try reservation.validate(group);
    var hash = try start("antfly-quepaxa-split-destination-v1", metadata_group, metadata_incarnation, table_id);
    for ([_]u64{ reservation.transition_id, reservation.attempt_epoch, reservation.source_group_id, group }) |value| {
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, value, .big);
        hash.update(&encoded);
    }
    return finish(&hash, table);
}

pub const RestoreOrigin = struct {
    reservation: @import("../metadata/initial_placement.zig").RestoreReservation,
    scope_digest: [32]u8,
    target: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace,

    pub fn fromScope(scope: @import("antfly_local_sources").storage_db_restore_staging_contract.Scope) !RestoreOrigin {
        try scope.validate();
        return .{
            .reservation = .{ .plan_id = scope.plan_id, .plan_digest = scope.plan_digest },
            .scope_digest = scope.digest(),
            .target = scope.target_namespace,
        };
    }

    pub fn validateFor(self: RestoreOrigin, table_id: u64, group: u64) !void {
        if (self.target.table_id != table_id or self.target.shard_id != group or
            group == 0 or self.target.range_id == 0 or std.mem.allEqual(u8, &self.scope_digest, 0) or
            std.mem.allEqual(u8, &self.reservation.plan_id, 0) or std.mem.allEqual(u8, &self.reservation.plan_digest, 0))
            return error.InvalidTableBinding;
    }

    pub fn applicationId(self: RestoreOrigin, metadata_group: u64, metadata_incarnation: [32]u8, table_id: u64, table: []const u8) !u64 {
        try self.validateFor(table_id, self.target.shard_id);
        var hash = try start("antfly-quepaxa-restore-table-v1", metadata_group, metadata_incarnation, table_id);
        hash.update(&self.scope_digest);
        hash.update(&self.reservation.plan_id);
        hash.update(&self.reservation.plan_digest);
        return finish(&hash, table);
    }
};
