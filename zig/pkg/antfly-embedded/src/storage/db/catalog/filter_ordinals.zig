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

// Query-scoped reverse join. The forward cache was just visited by filter
// evaluation. Hold only the page of ranked IDs, never a second whole-shard map.
const std = @import("std");

pub const Hint = struct {
    ordinals: []const u32 = &.{},
    revision: u64 = 0,
};

pub fn resolve(alloc: std.mem.Allocator, forward: anytype, hint: Hint, ids: []const u64, out: []?u32) !bool {
    if (hint.ordinals.len == 0 or hint.ordinals.len > 65536 or ids.len > 1024 or forward.revision() != hint.revision) return false;
    var needed: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    defer needed.deinit(alloc);
    try needed.ensureTotalCapacity(alloc, @intCast(ids.len));
    for (ids, out, 0..) |id, slot, i| if (slot == null) {
        if (needed.contains(id)) return false;
        needed.putAssumeCapacity(id, i);
    };
    // Stage positions separately. A partial hit or concurrent mutation must
    // leave the entire unresolved batch for the original snapshot lookup.
    const found = try alloc.alloc(u32, ids.len);
    defer alloc.free(found);
    var remaining = needed.count();
    var pos: usize = 0;
    const Cache = @TypeOf(forward.*);
    while (pos < hint.ordinals.len and remaining > 0) {
        const part = forward.stripe(hint.ordinals[pos]);
        const page = Cache.page(hint.ordinals[pos]);
        part.gate.lockShared();
        defer part.gate.unlockShared();
        while (pos < hint.ordinals.len and Cache.page(hint.ordinals[pos]) == page) : (pos += 1) {
            const ord = hint.ordinals[pos];
            const id = part.values.get(ord) orelse continue;
            if (needed.fetchRemove(id)) |match| {
                found[match.value] = ord;
                remaining -= 1;
            }
        }
    }
    if (remaining != 0 or forward.revision() != hint.revision) return false;
    for (out, 0..) |*slot, i| if (slot.* == null) {
        slot.* = found[i];
    };
    return true;
}

test "filter hint preserves hit order and discards partial and invalidated mappings" {
    const Test = struct {
        epoch: u64 = 5,
        mutate: bool = false,
        gate: struct {
            fn lockShared(_: *@This()) void {}
            fn unlockShared(_: *@This()) void {}
        } = .{},
        values: std.AutoHashMapUnmanaged(u32, u64) = .empty,
        fn revision(s: *@This()) u64 {
            return s.epoch;
        }
        fn page(ord: u32) u32 {
            return ord >> 8;
        }
        fn stripe(s: *@This(), _: u32) *@This() {
            if (s.mutate) s.epoch += 1;
            return s;
        }
    };
    const a = std.testing.allocator;
    var cache: Test = .{};
    defer cache.values.deinit(a);
    try cache.values.put(a, 3, 71);
    try cache.values.put(a, 501, 61);
    var out = [_]?u32{ null, 4, null };
    const ids = [_]u64{ 61, 99, 71 };
    const hint: Hint = .{ .ordinals = &.{ 3, 501 }, .revision = 5 };
    try std.testing.expect(!try resolve(a, &cache, .{ .ordinals = &.{3}, .revision = 5 }, &ids, &out));
    try std.testing.expect(out[2] == null);
    try std.testing.expect(try resolve(a, &cache, hint, &ids, &out));
    try std.testing.expectEqualSlices(?u32, &.{ 501, 4, 3 }, &out);
    out = .{ null, 4, null };
    cache.mutate = true;
    try std.testing.expect(!try resolve(a, &cache, hint, &ids, &out));
    try std.testing.expectEqualSlices(?u32, &.{ null, 4, null }, &out);
}
