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

//! Exercise a common posting above the legacy single-list ceiling without
//! retaining decoded pages between updates. Run with zig test on this file.
const std = @import("std");
const layout = @import("tenant_partitions.zig");
const a = std.testing.allocator;
const S = []const u8;

const Storage = struct {
    a: std.mem.Allocator,
    rows: std.StringHashMapUnmanaged(S) = .empty,
    reads: usize = 0,
    hits: usize = 0,

    pub fn read(self: *@This(), key: S) !?S {
        self.reads += 1;
        return self.rows.get(key);
    }
    pub fn write(self: *@This(), key: S, value: S) !void {
        const copy = try std.testing.allocator.dupe(u8, value);
        errdefer std.testing.allocator.free(copy);
        if (self.rows.getPtr(key)) |old| {
            std.testing.allocator.free(old.*);
            old.* = copy;
        } else {
            const owned = try std.testing.allocator.dupe(u8, key);
            errdefer std.testing.allocator.free(owned);
            try self.rows.put(std.testing.allocator, owned, copy);
        }
    }
    pub fn remove(self: *@This(), key: S) !void {
        const row = self.rows.fetchRemove(key) orelse return error.VersionConflict;
        std.testing.allocator.free(row.key);
        std.testing.allocator.free(row.value);
    }
    pub fn add(self: *@This(), _: S) !void {
        self.hits += 1;
    }
    fn deinit(self: *@This()) void {
        var rows = self.rows.iterator();
        while (rows.next()) |item| {
            std.testing.allocator.free(item.key_ptr.*);
            std.testing.allocator.free(item.value_ptr.*);
        }
        self.rows.deinit(std.testing.allocator);
    }
};

test "tenant partition exceeds one posting list without unbounded query work" {
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var store = Storage{ .a = scratch.allocator() };
    defer store.deinit();
    var state: layout.State = .{ .schema = 1, .generation = 1 };
    for (0..layout.max_candidates / 128) |page| {
        var batch: [128]layout.Change = undefined;
        for (&batch, 0..) |*change, i| change.* = .{
            .id = try std.fmt.allocPrint(store.a, "t/YQ/{d}", .{page * 128 + i}),
            .insert = true,
        };
        try layout.apply(&store, "common", &state, &batch);
        _ = scratch.reset(.{ .retain_with_limit = 1 << 20 });
    }
    const extra = "t/YQ/extra";
    store.reads = 0;
    try layout.apply(&store, "common", &state, &.{.{ .id = extra, .insert = true }});
    try std.testing.expectEqual(2, store.reads);
    try std.testing.expectEqual(layout.buckets + 1, store.rows.count());
    store.reads = 0;
    try std.testing.expectError(error.SqlProgramLimitExceeded, layout.collect(&store, "common", 1, &store));
    try std.testing.expectEqual(1, store.reads);
    try std.testing.expectEqual(0, store.hits);
    try layout.apply(&store, "common", &state, &.{.{ .id = extra, .insert = false }});
    try layout.collect(&store, "common", 1, &store);
    try std.testing.expectEqual(layout.max_candidates, store.hits);
}
