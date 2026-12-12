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

// Opt-in, read-only fixture. Build through the normal DB projector, including
// its privacy checks. The owner stays open and immutable through both waves.
const std = @import("std");
pub const Cover = struct {
    owner: *const anyopaque,
    generation: ?*const anyopaque = null,
    rows: std.StringHashMapUnmanaged([]const u8) = .empty,
    payload_bytes: usize = 0,
    served: std.atomic.Value(usize) = .init(0),
    pub fn add(self: *Cover, a: std.mem.Allocator, key: []const u8, projected: []const u8) !void {
        const slot = try self.rows.getOrPut(a, key);
        if (slot.found_existing) return error.DuplicateCoverKey;
        slot.value_ptr.* = projected;
        self.payload_bytes += projected.len;
    }
    pub fn load(self: *const Cover, owner: *const anyopaque, a: std.mem.Allocator, keys: []const []const u8) ![]?[]u8 {
        if (self.owner != owner) return error.StaleProjectionOwner;
        const out = try a.alloc(?[]u8, keys.len);
        @memset(out, null);
        errdefer {
            for (out) |value| if (value) |bytes| a.free(bytes);
            a.free(out);
        }
        for (keys, out) |key, *slot| slot.* = try a.dupe(u8, self.rows.get(key) orelse return error.MissingCoverKey);
        _ = @constCast(&self.served).fetchAdd(keys.len, .monotonic);
        return out;
    }
};
pub threadlocal var active: ?*const Cover = null;

test "page cover never aliases an old owner or substitutes another tenant" {
    const a = std.testing.allocator;
    var first: u8 = 0;
    var successor: u8 = 1;
    var cover: Cover = .{ .owner = &first };
    defer cover.rows.deinit(a);
    try cover.add(a, "tenant-a/doc", "one");
    try cover.add(a, "tenant-b/doc", "two");
    try std.testing.expectError(error.DuplicateCoverKey, cover.add(a, "tenant-a/doc", "invalid"));
    try std.testing.expectError(error.StaleProjectionOwner, cover.load(&successor, a, &.{"tenant-a/doc"}));
    try std.testing.expectError(error.MissingCoverKey, cover.load(&first, a, &.{ "tenant-b/doc", "doc" }));
    const rows = try cover.load(&first, a, &.{ "tenant-b/doc", "tenant-a/doc" });
    defer a.free(rows);
    defer for (rows) |row| a.free(row.?);
    try std.testing.expectEqualStrings("two", rows[0].?);
    try std.testing.expectEqualStrings("one", rows[1].?);
}
