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

//! Private metadata for a native encrypted table before serving admission.
const std = @import("std");
const metadata = @import("api.zig");
const records = @import("table_manager.zig");
const placement = @import("managed_primary_placement.zig");
const reconciler = @import("../raft/reconciler.zig");
const protocol = @import("topology_protocol.zig");
const readiness = @import("native_primary_readiness.zig");
const tables = @import("../api/tables.zig");
const Sha384 = std.crypto.hash.sha2.Sha384;

pub const max_command_bytes = protocol.max_transition_command_bytes - 16;
pub const max_cut_bytes = 2 * max_command_bytes;

pub const Target = struct {
    node_id: u64,
    store_id: u64,
    root_incarnation: u128,
};

pub const Reserve = struct {
    authority: placement.Authority,
    table: records.TableRecord,
    transition_generation: u64,
    /// The ith roster owns the ith initial shard.
    voters: []const []const Target,

    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Reserve) {
        if (bytes.len == 0 or bytes.len > max_command_bytes) return error.InvalidNativePrimaryReadiness;
        const parsed = std.json.parseFromSlice(Reserve, a, bytes, .{}) catch |err|
            return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
        errdefer parsed.deinit();
        const value = parsed.value;
        try validateTable(value.table);
        if (value.voters.len != value.table.min_ranges) return error.InvalidNativePrimaryReadiness;
        for (value.voters) |voters| try validateTargets(voters, value.table.desired_replica_count);
        return parsed;
    }

    pub fn digest(self: Reserve, a: std.mem.Allocator) !readiness.Digest {
        const canonical = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(canonical);
        var hash = Sha384.init(.{});
        hash.update("antfly/native-primary-birth/v1\x00");
        hash.update(canonical);
        return hash.finalResult();
    }
};

pub const Header = struct {
    authority: placement.Authority,
    table: records.TableRecord,
    transition_generation: u64,
    reservation: readiness.Digest,
};

pub const Shard = struct {
    table_id: u64,
    ordinal: u32,
    targets: []const Target,
};

/// Bounded, authoritative input that a recipient fetches independently.
pub const PreparationCut = struct {
    authority: placement.Authority,
    epoch: u64,
    table: records.TableRecord,
    range: records.RangeRecord,
    stores: []records.StoreRecord,
    placements: []reconciler.PlacementIntent,

    pub fn snapshot(self: *PreparationCut) metadata.AdminSnapshot {
        return .{
            .status = .{
                .metadata_group_id = self.authority.metadata_group_id,
                .metadata_incarnation = self.authority.metadata_incarnation,
                .metadata_epoch = self.epoch,
                .metrics = .{},
            },
            .tables = (&self.table)[0..1],
            .ranges = (&self.range)[0..1],
            .stores = self.stores,
            .placement_intents = self.placements,
            .split_transitions = &.{},
            .merge_transitions = &.{},
        };
    }
};

pub fn validateTable(table: records.TableRecord) !void {
    tables.validateInternalTableMutationName(table.name) catch return error.InvalidNativePrimaryReadiness;
    if (table.table_id == 0 or table.min_ranges == 0 or table.min_ranges > protocol.max_initial_ranges or
        table.desired_replica_count == 0 or table.desired_replica_count > readiness.max_receipts or
        table.storage.primary_key_policy_id == null or table.storage.engine != .local or
        table.storage.dense_embeddings != .primary_lsm or table.storage_migration != null or
        table.routing_storage_binding != null or table.sql_persistence != null or
        table.restore_backup_id.len != 0 or table.restore_location.len != 0 or
        (table.replication_sources_json.len != 0 and !std.mem.eql(u8, table.replication_sources_json, "[]")) or
        !std.mem.eql(u8, table.placement_role, "data")) return error.InvalidNativePrimaryReadiness;
}

pub fn validateTargets(targets: []const Target, count: u16) !void {
    if (targets.len != count or targets.len == 0 or targets.len > readiness.max_receipts) return error.InvalidNativePrimaryReadiness;
    for (targets, 0..) |target, index| {
        if (target.node_id == 0 or target.store_id == 0 or target.root_incarnation == 0) return error.InvalidNativePrimaryReadiness;
        // Node order fixes the replica ID and canonical retry digest.
        if (index != 0 and targets[index - 1].node_id >= target.node_id) return error.InvalidNativePrimaryReadiness;
        for (targets[0..index]) |earlier| {
            if (earlier.store_id == target.store_id or earlier.root_incarnation == target.root_incarnation)
                return error.InvalidNativePrimaryReadiness;
        }
    }
}

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_birth:{d}:", .{group});
}

fn child(buf: []u8, group: u64, comptime fmt: []const u8, args: anytype) ![]const u8 {
    const head = try prefix(buf, group);
    const suffix = try std.fmt.bufPrint(buf[head.len..], fmt, args);
    return buf[0 .. head.len + suffix.len];
}

pub fn tableKey(buf: []u8, group: u64, table: u64) ![]const u8 {
    return child(buf, group, "table:{d}", .{table});
}

pub fn groupKey(buf: []u8, group: u64, data_group: u64) ![]const u8 {
    return child(buf, group, "range:{d}", .{data_group});
}

pub fn nameKey(buf: []u8, group: u64, name: []const u8) ![]const u8 {
    return child(buf, group, "name:{s}", .{name});
}
