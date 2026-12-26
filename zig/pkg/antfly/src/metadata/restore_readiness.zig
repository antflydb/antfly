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

//! A single catalog projection determines replica bootstrap, range
//! readiness and restore completion. All catalog slices are borrowed.
const std = @import("std");
const manager = @import("table_manager.zig");
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;

const Self = @This();
pub const Stage = enum { pending, primary_restored, complete };
pub const ActiveRange = struct {
    range: *const manager.RangeRecord,
    table_name: []const u8,
    table: *const manager.TableRecord,
    found_placement: bool = false,
    ready: bool = true,
};

alloc: std.mem.Allocator,
active: std.AutoHashMapUnmanaged(u64, ActiveRange) = .empty,
progress: std.AutoHashMapUnmanaged(manager.RestoreProgressIdentity, Stage) = .empty,

pub fn activeRange(range: *const manager.RangeRecord) bool {
    return range.restore_backup_id.len != 0 and range.restore_location.len != 0;
}

pub fn init(alloc: std.mem.Allocator, tables: []const manager.TableRecord, ranges: []const manager.RangeRecord) !Self {
    var self: Self = .{ .alloc = alloc };
    errdefer self.deinit();

    // The normal round has no restores. Allocate only for the tables
    // referenced by active intents, even on a large shared catalog.
    var names = std.AutoHashMapUnmanaged(u64, ?*const manager.TableRecord).empty;
    defer names.deinit(alloc);
    var count: usize = 0;
    for (ranges) |*range| {
        if (!activeRange(range)) continue;
        try names.put(alloc, range.table_id, null);
        count += 1;
    }
    if (count == 0) return self;
    for (tables) |*table| {
        if (names.getPtr(table.table_id)) |name| name.* = table;
    }
    try self.active.ensureTotalCapacity(alloc, @intCast(count));
    for (ranges) |*range| {
        if (!activeRange(range)) continue;
        // Skip a dangling range whose table has already been dropped.
        const table = names.get(range.table_id).? orelse continue;
        const entry = self.active.getOrPutAssumeCapacity(range.group_id);
        if (entry.found_existing) return error.InvalidRestoreProgressProjection;
        entry.value_ptr.* = .{ .range = range, .table_name = table.name, .table = table };
    }
    return self;
}

pub fn deinit(self: *Self) void {
    self.active.deinit(self.alloc);
    self.progress.deinit(self.alloc);
    self.* = undefined;
}

pub fn indexProgress(self: *Self, records: []const manager.RestoreProgressRecord) !void {
    if (self.active.count() == 0) return;
    for (records) |*record| {
        const owner = self.active.getPtr(record.group_id) orelse continue;
        const entry = try self.progress.getOrPut(self.alloc, record.identity());
        if (entry.found_existing) return error.InvalidRestoreProgressProjection;
        entry.value_ptr.* = if (!record.primary_restored or !record.matchesRange(owner.range))
            .pending
        else if (record.runtime_repair_complete)
            .complete
        else
            .primary_restored;
    }
}

pub fn stage(self: *const Self, range: *const manager.RangeRecord, node_id: u64) Stage {
    return self.progress.get(.{
        .table_id = range.table_id,
        .node_id = node_id,
        .group_id = range.group_id,
    }) orelse .pending;
}

pub fn observePlacements(self: *Self, placements: []const PlacementIntent) void {
    if (self.active.count() == 0) return;
    for (placements) |*placement| {
        const owner = self.active.getPtr(placement.record.group_id) orelse continue;
        owner.found_placement = true;
        if (self.stage(owner.range, placement.record.local_node_id) != .complete) owner.ready = false;
    }
}

pub fn complete(self: *const Self, group_id: u64) bool {
    const owner = self.active.getPtr(group_id) orelse return false;
    return owner.found_placement and owner.ready;
}

test "metadata reconciler indexes only active restore owners and rejects ambiguous progress" {
    const Case = struct {
        const tables = [_]manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
        const ranges = [_]manager.RangeRecord{
            .{ .group_id = 71, .table_id = 7, .start_key = "", .restore_backup_id = "a", .restore_location = "dir" },
            .{ .group_id = 72, .table_id = 7, .start_key = "f", .restore_backup_id = "a", .restore_location = "dir" },
            .{ .group_id = 73, .table_id = 7, .start_key = "p" },
            .{ .group_id = 81, .table_id = 8, .start_key = "", .restore_backup_id = "b", .restore_location = "dir" },
        };
        const ready: manager.RestoreProgressRecord = .{
            .group_id = 71,
            .node_id = 2,
            .table_id = 7,
            .backup_id = "a",
            .location = "dir",
            .primary_restored = true,
            .runtime_repair_complete = true,
        };

        fn run(a: std.mem.Allocator) !void {
            var index = try Self.init(a, &tables, &ranges);
            defer index.deinit();
            try std.testing.expectEqual(2, index.active.count());
            var repairing = ready;
            repairing.group_id = 72;
            repairing.runtime_repair_complete = false;
            var dropped = ready;
            dropped.group_id = 81;
            dropped.table_id = 8;
            try index.indexProgress(&.{ dropped, ready, repairing, dropped });
            try std.testing.expectEqual(2, index.progress.count());
            try std.testing.expectEqual(Stage.pending, index.stage(&ranges[0], 3));
            try std.testing.expectEqual(Stage.primary_restored, index.stage(&ranges[1], 2));
            try std.testing.expect(!index.complete(71));
            index.observePlacements(&.{
                .{ .record = .{ .group_id = 71, .replica_id = 1, .local_node_id = 2 }, .store_id = 2 },
                .{ .record = .{ .group_id = 72, .replica_id = 1, .local_node_id = 2 }, .store_id = 2 },
            });
            try std.testing.expect(index.complete(71));
            try std.testing.expect(!index.complete(72));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
    try std.testing.expectError(error.InvalidRestoreProgressProjection, Self.init(std.testing.allocator, &Case.tables, &.{ Case.ranges[0], Case.ranges[0] }));
    var index = try Self.init(std.testing.allocator, &Case.tables, &Case.ranges);
    defer index.deinit();
    try std.testing.expectError(error.InvalidRestoreProgressProjection, index.indexProgress(&.{ Case.ready, Case.ready }));
}
