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

/// Publication releases the reservation but never changes the application
/// that authenticated the original table log.
pub fn initialFk(metadata_group: u64, metadata_incarnation: [32]u8, table_id: u64, table: []const u8, proof: @import("../metadata/fk_generation_publication.zig").InitialPlacementProof) !u64 {
    if (proof.child_table_id != table_id or proof.range_id == 0 or
        std.mem.allEqual(u8, &proof.plan_id, 0) or std.mem.allEqual(u8, &proof.plan_digest, 0))
        return error.InvalidTableBinding;
    var hash = try start("antfly-quepaxa-initial-fk-table-v1", metadata_group, metadata_incarnation, table_id);
    hash.update(&proof.plan_id);
    hash.update(&proof.plan_digest);
    var range: [8]u8 = undefined;
    std.mem.writeInt(u64, &range, proof.range_id, .big);
    hash.update(&range);
    return finish(&hash, table);
}

/// A successor replays the published restore application, including its
/// original owner scope. Changing the voter set does not change this ID.
pub fn restored(metadata_group: u64, metadata_incarnation: [32]u8, table_id: u64, table: []const u8, proof: @import("../metadata/initial_placement.zig").RestoreReservation, scope_digest: [32]u8) !u64 {
    if (std.mem.allEqual(u8, &scope_digest, 0) or std.mem.allEqual(u8, &proof.plan_id, 0) or
        std.mem.allEqual(u8, &proof.plan_digest, 0)) return error.InvalidTableBinding;
    var hash = try start("antfly-quepaxa-restore-table-v1", metadata_group, metadata_incarnation, table_id);
    hash.update(&scope_digest);
    hash.update(&proof.plan_id);
    hash.update(&proof.plan_digest);
    return finish(&hash, table);
}
