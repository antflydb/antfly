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
    image: ?*@import("passage_cold_cover.zig").Image = null,
    prove_presence: bool = false,
    proven: std.atomic.Value(usize) = .init(0),
    served: std.atomic.Value(usize) = .init(0),
    pub fn add(self: *Cover, a: std.mem.Allocator, key: []const u8, projected: []const u8) !void {
        const slot = try self.rows.getOrPut(a, key);
        if (slot.found_existing) return error.DuplicateCoverKey;
        slot.value_ptr.* = projected;
        self.payload_bytes += projected.len;
    }
    // Only the read-only benchmark builds this image. Its builder requires
    // a physical presence result for every member before sealing the file.
    pub fn proves(self: *const Cover, owner: *const anyopaque, generation: *const anyopaque, primary: u64, hits: anytype) !bool {
        if (!self.prove_presence) return false;
        const image = self.image orelse return false;
        if (owner != self.owner or generation != self.generation or primary != image.primary) return error.StaleProjectionOwner;
        for (hits) |hit| if (hit.artifact_ref != null or hit.stored_data == null) return false;
        const bytes = try image.acquire();
        for (hits) |hit| {
            const expected = try image.lookup(bytes, hit.id);
            if (!std.mem.eql(u8, expected, hit.stored_data.?)) return error.ProjectionCoverMismatch;
        }
        _ = @constCast(&self.proven).fetchAdd(hits.len, .monotonic);
        return true;
    }
    pub fn load(self: *const Cover, owner: *const anyopaque, a: std.mem.Allocator, keys: []const []const u8) ![]?[]u8 {
        if (self.owner != owner) return error.StaleProjectionOwner;
        const out = try a.alloc(?[]u8, keys.len);
        @memset(out, null);
        errdefer {
            for (out) |value| if (value) |bytes| a.free(bytes);
            a.free(out);
        }
        if (self.image) |image| {
            const bytes = try image.acquire();
            for (keys, out) |key, *slot| slot.* = try a.dupe(u8, try image.lookup(bytes, key));
        } else {
            for (keys, out) |key, *slot| slot.* = try a.dupe(u8, self.rows.get(key) orelse return error.MissingCoverKey);
        }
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

test "frozen projection membership requires ordinary matching hits and current generations" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(std.testing.io, "rows", .{ .read = true });
    defer file.close(std.testing.io);
    var builder = try @import("passage_cold_cover.zig").Builder.init(a, 1);
    defer builder.deinit(a);
    try builder.add(a, "tenant-a/key", "one");
    var image = try builder.seal(file, 11, 12);
    defer image.deinit();
    var owner: u8 = 1;
    var generation: u8 = 2;
    var successor: u8 = 3;
    var cover: Cover = .{ .owner = &owner, .generation = &generation, .image = &image };
    const Hit = struct { id: []const u8, stored_data: ?[]const u8, artifact_ref: ?u64 = null };
    var hits = [_]Hit{.{ .id = "tenant-a/key", .stored_data = "one" }};
    try std.testing.expect(!try cover.proves(&owner, &generation, 11, &hits));
    cover.prove_presence = true;
    try std.testing.expectError(error.StaleProjectionOwner, cover.proves(&successor, &generation, 11, &hits));
    try std.testing.expectError(error.StaleProjectionOwner, cover.proves(&owner, &successor, 11, &hits));
    try std.testing.expectError(error.StaleProjectionOwner, cover.proves(&owner, &generation, 13, &hits));
    hits[0].artifact_ref = 1;
    try std.testing.expect(!try cover.proves(&owner, &generation, 11, &hits));
    hits[0].artifact_ref = null;
    hits[0].stored_data = null;
    try std.testing.expect(!try cover.proves(&owner, &generation, 11, &hits));
    hits[0].stored_data = "two";
    try std.testing.expectError(error.ProjectionCoverMismatch, cover.proves(&owner, &generation, 11, &hits));
    hits[0].stored_data = "one";
    hits[0].id = "tenant-b/key";
    try std.testing.expectError(error.MissingCoverKey, cover.proves(&owner, &generation, 11, &hits));
    hits[0].id = "tenant-a/key";
    try std.testing.expect(try cover.proves(&owner, &generation, 11, &hits));
    try std.testing.expectEqual(@as(usize, 1), cover.proven.load(.monotonic));
}
