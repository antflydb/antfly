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

//! Shared storage projections for atomic table topology operations.
const std = @import("std");
const storage = @import("storage/mod.zig");
const manager = @import("table_manager.zig");
const protocol = @import("topology_protocol.zig");
const Store = storage.ApplyStore;
const native = storage.raft_apply_store;

/// The fixed-size membership value binds the covered ranges and transition
/// generation to one coherent storage view.
pub const DropAdmission = struct {
    table_id: u64,
    expected_name: []u8,
    expected_transition_generation: u64,
    range_membership: protocol.RangeMembership,
    range_group_ids: []u64,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.range_group_ids);
        alloc.free(self.expected_name);
        self.* = undefined;
    }
};

/// On snapshot install or an inconsistent derived row, repair the local
/// indexes from authoritative rows before retrying the bounded point read.
fn readIndexed(comptime Result: type, store: *Store, group: u64, comptime read: anytype, args: anytype) !Result {
    try store.ensureDerivedCatalogIndexes(group);
    return @call(.auto, read, args) catch |err| switch (err) {
        error.InvalidDerivedCatalogIndex => {
            try store.rebuildDerivedCatalogIndexes(group);
            return @call(.auto, read, args);
        },
        else => return err,
    };
}

pub fn captureDrop(store: *Store, alloc: std.mem.Allocator, group: u64, name: []const u8) !DropAdmission {
    var projection = (try readIndexed(?native.TableDropProjection, store, group, Store.captureTableDropProjection, .{ store, alloc, group, name })) orelse return error.TableNotFound;
    defer projection.deinit(alloc);
    return takeDropAdmission(alloc, &projection);
}

fn takeDropAdmission(alloc: std.mem.Allocator, projection: *native.TableDropProjection) !DropAdmission {
    if (projection.fence.active()) return error.TableTransitionActive;
    if (projection.extension_owned) return error.ExtensionOwnedObject;
    const expected_name = try alloc.dupe(u8, projection.table.name);
    const range_group_ids = projection.range_group_ids;
    projection.range_group_ids = &.{};
    return .{
        .table_id = projection.table.table_id,
        .expected_name = expected_name,
        .expected_transition_generation = projection.fence.generation,
        .range_membership = projection.fence.membership(projection.table.table_id),
        .range_group_ids = range_group_ids,
    };
}

pub fn captureCreateGeneration(store: *Store, alloc: std.mem.Allocator, group: u64, table_id: u64) !u64 {
    return readIndexed(u64, store, group, Store.captureTableCreateGeneration, .{ store, alloc, group, table_id });
}

pub fn verifyCreate(store: *Store, alloc: std.mem.Allocator, group: u64, table: manager.TableRecord, ranges: []const manager.RangeRecord) !void {
    return readIndexed(void, store, group, Store.verifyTableCreateProjectionExact, .{ store, alloc, group, table, ranges });
}

pub fn captureRestore(store: *Store, alloc: std.mem.Allocator, group: u64, table: manager.TableRecord) !native.TableRestoreAdmission {
    return readIndexed(native.TableRestoreAdmission, store, group, Store.captureTableRestoreAdmission, .{ store, alloc, group, table });
}

pub fn verifyDrop(store: *Store, alloc: std.mem.Allocator, group: u64, table_id: u64) !void {
    if (try store.getTable(alloc, group, table_id)) |table| {
        manager.freeTable(alloc, table);
        return error.TableTransitionActive;
    }
}

test "metadata service table drop admission binds compact range membership to one fence" {
    const alloc = std.testing.allocator;
    var membership: protocol.RangeMembershipAccumulator = .{};
    try membership.add(302);
    try membership.add(301);
    var projection: native.TableDropProjection = .{
        .table = .{ .table_id = 7, .name = "docs" },
        .fence = .{ .generation = 9, .range_membership = membership },
        .extension_owned = false,
        .range_group_ids = try alloc.dupe(u64, &.{ 301, 302 }),
    };
    defer alloc.free(projection.range_group_ids);
    projection.fence.active_count = 1;
    try std.testing.expectError(error.TableTransitionActive, takeDropAdmission(alloc, &projection));
    projection.fence.active_count = 0;
    projection.extension_owned = true;
    try std.testing.expectError(error.ExtensionOwnedObject, takeDropAdmission(alloc, &projection));
    projection.extension_owned = false;
    var admission = try takeDropAdmission(alloc, &projection);
    defer admission.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 7), admission.table_id);
    try std.testing.expectEqual(@as(u64, 9), admission.expected_transition_generation);
    try std.testing.expectEqualStrings("docs", admission.expected_name);
    try std.testing.expect(admission.range_membership.eql(membership.finish(7)));
    try std.testing.expectEqualSlices(u64, &.{ 301, 302 }, admission.range_group_ids);
    try std.testing.expectEqual(@as(usize, 0), projection.range_group_ids.len);
}
