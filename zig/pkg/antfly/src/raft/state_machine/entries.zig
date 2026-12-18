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

//! Translate Raft Ready entries at the engine boundary.
const std = @import("std");
const raft = @import("raft_engine").core;
const application = @import("../../replication/application.zig");

pub fn project(entry: raft.Entry) application.DecodedCommittedEntry {
    return .{
        .term = entry.term,
        .index = entry.index,
        .entry_type = switch (entry.entry_type) {
            .normal => .normal,
            .conf_change => .conf_change,
            .conf_change_v2 => .conf_change_v2,
        },
        .data = entry.data,
    };
}

pub fn encodeCommittedEntries(alloc: std.mem.Allocator, entries: []const raft.Entry) ![]u8 {
    return application.encodeBatch(raft.Entry, alloc, entries, project);
}

test "committed frames preserve every Raft Ready tag and byte offset" {
    const a = std.testing.allocator;
    // The complete frame fits in the exact wire length, without scratch
    // storage for translated entries or capacity growth.
    var storage: [70]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const encoded = try encodeCommittedEntries(fixed.allocator(), &.{
        .{ .term = 1, .index = 2, .data = @constCast("x") },
        .{ .term = 1, .index = 3, .entry_type = .conf_change },
        .{ .term = 2, .index = 4, .entry_type = .conf_change_v2, .data = @constCast("yz") },
    });
    try std.testing.expectEqual(@as(usize, 70), encoded.len);
    try std.testing.expectEqual(@as(u32, 3), std.mem.readInt(u32, encoded[0..4], .little));
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 0, 0, 0, 'x' }, encoded[20..26]);
    try std.testing.expectEqualSlices(u8, &.{ 1, 0, 0, 0, 0 }, encoded[42..47]);
    try std.testing.expectEqualSlices(u8, &.{ 2, 2, 0, 0, 0, 'y', 'z' }, encoded[63..]);
    const decoded = try application.decodeCommittedEntries(a, encoded);
    defer a.free(decoded);
    const again = try application.encodeCommittedEntries(a, decoded);
    defer a.free(again);
    try std.testing.expectEqualSlices(u8, encoded, again);
}
