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
const reader = @import("serverless/query/indexed_reader.zig");
const owned = reader.FusionTest;
const Hit = reader.ScoredDoc;
const Strategy = @import("serverless/query/request.zig").QueryFusionStrategy;
const Map = std.StringArrayHashMapUnmanaged(f32);
const Allocator = std.mem.Allocator;

// Previous copying implementation. Both sides consume the same absolute
// rank prefixes so an offset never gives either side a shorter workload.
fn copyLane(alloc: Allocator, map: *Map, hits: []Hit, weight: f32, strategy: Strategy) !void {
    defer owned.release(alloc, hits);
    for (hits, 0..) |hit, rank| {
        const score = switch (strategy) {
            .weighted_rrf => weight / (owned.k + @as(f32, @floatFromInt(rank + 1))),
            .weighted_sum => weight * @as(f32, @floatFromInt(hit.score)),
        };
        if (map.getPtr(hit.doc_id)) |value| {
            value.* += score;
            continue;
        }
        try map.ensureUnusedCapacity(alloc, 1);
        map.putAssumeCapacityNoClobber(try alloc.dupe(u8, hit.doc_id), score);
    }
}

const Page = struct {
    lanes: [3][]const Hit,
    offset: usize,
    limit: usize,
    strategy: Strategy,

    pub fn run(self: Page, alloc: Allocator, comptime transfer: bool) !u64 {
        var map: Map = .empty;
        defer owned.deinit(alloc, &map);
        for (self.lanes, [_]f32{ 1, 0.5, 0.25 }) |lane, weight| {
            const hits = try owned.copy(alloc, lane, 0, self.offset +| self.limit, 0);
            if (transfer)
                try owned.consume(alloc, &map, hits, weight, self.strategy)
            else
                try copyLane(alloc, &map, hits, weight, self.strategy);
        }
        const page = try owned.finish(alloc, map, self.offset, self.limit);
        defer owned.release(alloc, page);
        if (page.len != self.limit) return error.UnexpectedPage;
        var hash: u64 = 0;
        for (page) |hit| hash = std.hash.Wyhash.hash(hash ^ hit.score, hit.doc_id);
        return hash;
    }
};

test "paired serverless fusion" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var lanes: [3][]const Hit = undefined;
    for (&lanes, 0..) |*lane, index| {
        const docs = try a.alloc(Hit, 1024);
        for (docs, 0..) |*hit, rank| hit.* = .{
            .doc_id = try std.fmt.allocPrint(a, "record-{d:0>6}", .{rank + index * 8}),
            .score = @intCast(1024 - rank / 4),
        };
        lane.* = docs;
    }
    const pairs = @import("operation_pairs");
    try pairs.measure("first-rrf", 120, Page{ .lanes = lanes, .offset = 0, .limit = 20, .strategy = .weighted_rrf });
    try pairs.measure("deep-sum", 8, Page{ .lanes = lanes, .offset = 480, .limit = 32, .strategy = .weighted_sum });
}
