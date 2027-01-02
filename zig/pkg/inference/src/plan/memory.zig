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

const arena = @import("ml").graph.passes.memory.Arena;
pub const Event = arena.Event;
pub const Placement = arena.Placement;
pub const Plan = arena.Plan;
pub const place = arena.place;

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
