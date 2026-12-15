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

//! Activation memory planning from a forward's tensor lifetimes (the
//! counterpart of `ggml_gallocr`): given when each tensor is produced and
//! released, assign every tensor an offset in one arena so that tensors
//! alive at the same time never overlap.

const std = @import("std");

pub const Event = struct { id: u64, bytes: u64, produced: bool };

pub const Placement = struct { id: u64, offset: u64, bytes: u64 };

pub const Plan = struct {
    /// Tensors with a known size.
    values: u64 = 0,
    /// Sum of all tensor sizes: the cost with no reuse at all.
    total_bytes: u64 = 0,
    /// Most bytes alive at once: the lower bound for any allocator.
    peak_live_bytes: u64 = 0,
    /// Arena size the placements need.
    arena_bytes: u64 = 0,
};

/// Lifetime events of one forward, in execution order.
pub const Recorder = struct {
    events: std.ArrayList(Event) = .empty,

    pub fn deinit(self: *Recorder, allocator: std.mem.Allocator) void {
        self.events.deinit(allocator);
    }

    pub fn reset(self: *Recorder) void {
        self.events.clearRetainingCapacity();
    }

    pub fn produced(self: *Recorder, allocator: std.mem.Allocator, id: u64, bytes: u64) !void {
        if (bytes == 0) return;
        try self.events.append(allocator, .{ .id = id, .bytes = bytes, .produced = true });
    }

    pub fn released(self: *Recorder, allocator: std.mem.Allocator, id: u64) !void {
        try self.events.append(allocator, .{ .id = id, .bytes = 0, .produced = false });
    }

    pub fn plan(self: *const Recorder, allocator: std.mem.Allocator) !Plan {
        var placements: std.ArrayList(Placement) = .empty;
        defer placements.deinit(allocator);
        return place(allocator, self.events.items, &placements);
    }
};

const Block = struct { offset: u64, bytes: u64 };

/// Place every produced tensor: best fit into a free block, else grow the
/// arena. Freed blocks merge with their neighbors. `placements` receives
/// one entry per sized tensor, in production order.
pub fn place(allocator: std.mem.Allocator, events: []const Event, placements: *std.ArrayList(Placement)) !Plan {
    var result = Plan{};
    var free_blocks: std.ArrayList(Block) = .empty;
    defer free_blocks.deinit(allocator);
    var live: std.AutoHashMapUnmanaged(u64, Block) = .empty;
    defer live.deinit(allocator);
    var live_bytes: u64 = 0;
    for (events) |event| {
        if (event.produced) {
            if (event.bytes == 0 or live.contains(event.id)) continue;
            var fit = @import("ml").graph.passes.memory.BestFit{ .required = event.bytes };
            for (free_blocks.items, 0..) |block, i| fit.consider(i, block.bytes);
            var offset: u64 = undefined;
            if (fit.index) |i| {
                const block = &free_blocks.items[i];
                offset = block.offset;
                if (block.bytes == event.bytes) {
                    _ = free_blocks.orderedRemove(i);
                } else {
                    block.offset += event.bytes;
                    block.bytes -= event.bytes;
                }
            } else if (free_blocks.items.len != 0 and free_blocks.items[free_blocks.items.len - 1].offset + free_blocks.items[free_blocks.items.len - 1].bytes == result.arena_bytes) {
                // Grow the arena from its trailing free block.
                const tail = free_blocks.pop().?;
                offset = tail.offset;
                result.arena_bytes = try std.math.add(u64, offset, event.bytes);
            } else {
                offset = result.arena_bytes;
                result.arena_bytes = try std.math.add(u64, offset, event.bytes);
            }
            try live.put(allocator, event.id, .{ .offset = offset, .bytes = event.bytes });
            try placements.append(allocator, .{ .id = event.id, .offset = offset, .bytes = event.bytes });
            result.values += 1;
            result.total_bytes = try std.math.add(u64, result.total_bytes, event.bytes);
            live_bytes += event.bytes;
            result.peak_live_bytes = @max(result.peak_live_bytes, live_bytes);
        } else if (live.fetchRemove(event.id)) |entry| {
            live_bytes -= entry.value.bytes;
            // Insert sorted by offset and merge with adjacent free blocks.
            var at: usize = 0;
            while (at < free_blocks.items.len and free_blocks.items[at].offset < entry.value.offset) at += 1;
            try free_blocks.insert(allocator, at, entry.value);
            if (at + 1 < free_blocks.items.len and free_blocks.items[at].offset + free_blocks.items[at].bytes == free_blocks.items[at + 1].offset) {
                free_blocks.items[at].bytes += free_blocks.items[at + 1].bytes;
                _ = free_blocks.orderedRemove(at + 1);
            }
            if (at > 0 and free_blocks.items[at - 1].offset + free_blocks.items[at - 1].bytes == free_blocks.items[at].offset) {
                free_blocks.items[at - 1].bytes += free_blocks.items[at].bytes;
                _ = free_blocks.orderedRemove(at);
            }
        }
    }
    return result;
}

test "arena placement reuses freed space and never overlaps live tensors" {
    const a = std.testing.allocator;
    // a(100) b(50) free a, c(60) fits in a's block, d(40) fills the rest,
    // free b, e(200) grows the arena from b's trailing block.
    const events = [_]Event{
        .{ .id = 1, .bytes = 100, .produced = true },
        .{ .id = 2, .bytes = 50, .produced = true },
        .{ .id = 1, .bytes = 0, .produced = false },
        .{ .id = 3, .bytes = 60, .produced = true },
        .{ .id = 4, .bytes = 40, .produced = true },
        .{ .id = 2, .bytes = 0, .produced = false },
        .{ .id = 5, .bytes = 200, .produced = true },
    };
    var placements: std.ArrayList(Placement) = .empty;
    defer placements.deinit(a);
    const plan = try place(a, &events, &placements);
    try std.testing.expectEqual(@as(u64, 5), plan.values);
    try std.testing.expectEqual(@as(u64, 450), plan.total_bytes);
    try std.testing.expectEqual(@as(u64, 300), plan.peak_live_bytes);
    try std.testing.expectEqual(@as(u64, 300), plan.arena_bytes);
    try std.testing.expectEqual(@as(u64, 0), placements.items[2].offset);
    try std.testing.expectEqual(@as(u64, 60), placements.items[3].offset);
    try std.testing.expectEqual(@as(u64, 100), placements.items[4].offset);

    // Tensors alive together never share bytes.
    var alive: std.AutoHashMapUnmanaged(u64, Placement) = .empty;
    defer alive.deinit(a);
    var next: usize = 0;
    for (events) |event| {
        if (!event.produced) {
            _ = alive.remove(event.id);
            continue;
        }
        const placed = placements.items[next];
        next += 1;
        var it = alive.valueIterator();
        while (it.next()) |other| try std.testing.expect(placed.offset + placed.bytes <= other.offset or other.offset + other.bytes <= placed.offset);
        try alive.put(a, event.id, placed);
    }
}
