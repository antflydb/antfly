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

//! Frozen-shard experiment. Only physical float32 addresses are shared.
//! The builder borrows immutable bytes until finish; the result owns no payloads.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Row = struct { generation: u64, shard: u32, row: u32 };
const Content = struct { generation: u64, bytes: []const u8 };
const Context = struct {
    pub fn hash(_: Context, key: Content) u64 {
        return std.hash.Wyhash.hash(key.generation, key.bytes);
    }
    pub fn eql(_: Context, a: Content, b: Content) bool {
        return a.generation == b.generation and std.mem.eql(u8, a.bytes, b.bytes);
    }
};

pub const Aliases = std.AutoHashMapUnmanaged(Row, Row);
pub const Builder = struct {
    representatives: std.HashMapUnmanaged(Content, Row, Context, std.hash_map.default_max_load_percentage) = .empty,
    aliases: Aliases = .empty,

    pub fn add(self: *Builder, alloc: Allocator, row: Row, bytes: []const u8) !void {
        const representative = try self.representatives.getOrPut(alloc, .{ .generation = row.generation, .bytes = bytes });
        if (!representative.found_existing) {
            representative.value_ptr.* = row;
        } else {
            try self.aliases.putNoClobber(alloc, row, representative.value_ptr.*);
        }
    }

    pub fn deinit(self: *Builder, alloc: Allocator) void {
        self.representatives.deinit(alloc);
        self.aliases.deinit(alloc);
    }
};

test "payload sharing preserves generations and exact float bits across shards" {
    var builder: Builder = .{};
    defer builder.deinit(std.testing.allocator);
    const a: Row = .{ .generation = 2, .shard = 5, .row = 0 };
    const b: Row = .{ .generation = 2, .shard = 7, .row = 0 };
    const c: Row = .{ .generation = 3, .shard = 5, .row = 0 };
    const d: Row = .{ .generation = 2, .shard = 5, .row = 1 };
    try builder.add(std.testing.allocator, a, &.{ 0, 0, 0, 0 });
    try builder.add(std.testing.allocator, b, &.{ 0, 0, 0, 0 });
    try builder.add(std.testing.allocator, c, &.{ 0, 0, 0, 0 });
    try builder.add(std.testing.allocator, d, &.{ 0, 0, 0, 128 });
    try std.testing.expectEqual(@as(usize, 1), builder.aliases.count());
    try std.testing.expectEqual(a, builder.aliases.get(b).?);
}
