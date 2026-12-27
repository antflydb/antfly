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

const std = @import("std");
const segment = @import("posting_segment.zig");

const All = struct {
    pub fn mayContain(_: @This(), _: usize, _: u64) bool {
        return true;
    }
};

// Force every ID through the directory, including all false positives.
// The separate lifecycle fixture uses actual generation filters.
test "compare immutable overlay probes" {
    const alloc = std.testing.allocator;
    var writer = segment.Writer.init(alloc);
    defer writer.deinit();
    for (0..16384) |i| {
        try writer.appendValueBorrowedAt(i * 2, .vector_leaf, 1, "leaf");
        try writer.appendValueBorrowedAt(i * 2, if (i % 16 == 0) .vector_metadata_tombstone else .vector_metadata, 2, "record");
    }
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var readers = [_]segment.VerifiedReader{try segment.VerifiedReader.init(alloc, bytes)};
    defer readers[0].deinit();
    var ids: [128]u64 = undefined;
    for ([_]usize{ 0, 10, 100 }) |pct| {
        var elapsed = [_]i128{ 0, 0 };
        var hits: usize = 0;
        for (0..10) |wave| {
            for (0..256) |batch_no| {
                for (&ids, 0..) |*id, slot| {
                    const present = (batch_no + slot) % 100 < pct;
                    id.* = 2 * (slot * 128 + (batch_no * 93 + slot * 37) % 128) + @as(usize, @intFromBool(!present));
                    hits += @intFromBool(present);
                }
                var values: [2][128]?[]const u8 = @splat(@splat(null));
                var resolved: [2][128]bool = @splat(@splat(false));
                for (0..2) |pos| {
                    const which = (pos + wave + batch_no) % 2;
                    const start = std.Io.Clock.awake.now(std.testing.io).nanoseconds;
                    if (which == 0) {
                        try segment.resolveMetadataDeltas(&readers, &ids, &values[0], &resolved[0]);
                    } else {
                        try segment.resolveMetadataDeltasFiltered(&readers, &ids, &values[1], &resolved[1], &ids, All{});
                    }
                    elapsed[which] += std.Io.Clock.awake.now(std.testing.io).nanoseconds - start;
                }
                try std.testing.expectEqualSlices(bool, &resolved[0], &resolved[1]);
                for (values[0], values[1], ids, resolved[0]) |a, b, id, found| {
                    try std.testing.expectEqual(id % 2 == 0, found);
                    if (a) |value| try std.testing.expectEqualStrings(value, b.?) else try std.testing.expect(b == null);
                }
            }
        }
        std.debug.print("overlay_probes lookups={} hits={} control_ns={} single_ns={}\n", .{ 10 * 256 * 128, hits, elapsed[0], elapsed[1] });
    }
}
