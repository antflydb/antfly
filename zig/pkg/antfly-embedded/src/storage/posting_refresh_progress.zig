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

//! Control-safe progress for one bounded posting-repair page.
pub const Progress = struct {
    repaired: usize = 0,
    scanned: usize = 0,
    pending: bool = false,
    yield_after_page: bool = false,
    needs_write: bool = false,
};

// Only coalesce optional acceleration of a searchable base. The repair
// itself is already committed. The caller owns the index mutation lock.
pub const RepairBatch = struct {
    sequence: u64 = 0,
    generation: u64 = 0,
    first_ns: u64 = 0,
    count: u8 = 0,

    pub fn record(self: *RepairBatch, sequence: u64, generation: u64, now_ns: u64) void {
        if (self.count == 0 or self.sequence != sequence or self.generation != generation) {
            self.* = .{ .sequence = sequence, .generation = generation, .first_ns = now_ns };
        }
        self.count +|= 1;
    }

    pub fn shouldWait(self: RepairBatch, sequence: u64, generation: u64, now_ns: u64, pressure: bool) bool {
        if (self.count == 0 or self.sequence != sequence or self.generation != generation) return false;
        // A busy replay or query may use the full window. Never slide the
        // deadline on subsequent repairs, even under continuous traffic.
        const age = now_ns -| self.first_ns;
        return if (pressure) age < 5 * std.time.ns_per_s else self.count < 8 and age < 2 * std.time.ns_per_s;
    }
};

const std = @import("std");

test "optional acceleration batches one-row repairs without delaying a new source or generation" {
    var batch: RepairBatch = .{};
    const ms = std.time.ns_per_ms;
    try std.testing.expect(!batch.shouldWait(2273, 12, 0, true));
    for (0..8) |i| {
        const t = i * 100 * ms;
        batch.record(2273, 12, t);
        try std.testing.expectEqual(i < 7, batch.shouldWait(2273, 12, t, false));
        try std.testing.expect(batch.shouldWait(2273, 12, t, true));
    }
    try std.testing.expect(!batch.shouldWait(2274, 12, 800 * ms, true));
    try std.testing.expect(!batch.shouldWait(2273, 13, 800 * ms, true));
    batch.record(2273, 13, 900 * ms);
    try std.testing.expectEqual(@as(u8, 1), batch.count);
    try std.testing.expect(!batch.shouldWait(2273, 13, 2900 * ms, false));
}

test "continuous replay pressure cannot indefinitely postpone optional acceleration" {
    var batch: RepairBatch = .{};
    for (0..501) |i| {
        const t = i * 10 * std.time.ns_per_ms;
        batch.record(2273, 12, t);
        try std.testing.expectEqual(i < 500, batch.shouldWait(2273, 12, t, true));
    }
}
