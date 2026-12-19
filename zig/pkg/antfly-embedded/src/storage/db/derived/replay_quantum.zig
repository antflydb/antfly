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

// Reduce the background dispatch quantum under foreground pressure. This
// never sleeps on a cursor, delays an explicit catch-up barrier, or splits a
// durable record. The existing builder admits the first oversized record.
pub fn quantum(normal_bytes: u64, normal_windows: usize, foreground: bool, forced: bool) struct { bytes: u64, windows: usize } {
    if (!foreground or forced) return .{ .bytes = normal_bytes, .windows = normal_windows };
    return .{ .bytes = if (normal_bytes == 0) 1024 * 1024 else @min(normal_bytes, 1024 * 1024), .windows = 1 };
}

test "interactive replay always grants a window and preserves smaller envelopes and forced drains" {
    const std = @import("std");
    const full = 64 * 1024 * 1024;
    try std.testing.expectEqual(full, quantum(full, 4, false, false).bytes);
    try std.testing.expectEqual(4, quantum(full, 4, false, false).windows);
    try std.testing.expectEqual(1, quantum(full, 4, true, false).windows);
    try std.testing.expectEqual(1024 * 1024, quantum(full, 4, true, false).bytes);
    try std.testing.expectEqual(4096, quantum(4096, 1, true, false).bytes);
    try std.testing.expectEqual(full, quantum(full, 0, true, true).bytes);
    try std.testing.expectEqual(0, quantum(full, 0, true, true).windows);
}

// Pace only between successful publications. A foreground session never
// vetoes the next window. A 1:4 run/yield ratio targets a fifth of wall
// time per worker, with a hard ceiling on the delay under persistent demand.
pub fn delayMs(work_ns: u64, foreground: bool, forced: bool, backlog: bool) u64 {
    if (!foreground or forced or !backlog or work_ns == 0) return 0;
    const ms = @import("std").time.ns_per_ms;
    return @min(50, ((work_ns *| 4) +| (ms - 1)) / ms);
}

test "interactive scheduling makes progress under continuous pressure and drains without delay" {
    const std = @import("std");
    const ms = std.time.ns_per_ms;
    try std.testing.expectEqual(4, delayMs(ms, true, false, true));
    try std.testing.expectEqual(1, delayMs(1, true, false, true));
    try std.testing.expectEqual(50, delayMs(std.math.maxInt(u64), true, false, true));
    try std.testing.expectEqual(0, delayMs(ms, true, true, true));
    try std.testing.expectEqual(0, delayMs(ms, false, false, true));
    try std.testing.expectEqual(0, delayMs(ms, true, false, false));
}

// A fast publication does not imply that the preceding HBC apply was fast.
// Learn a bound per worker from completed applies. Use the builder's item
// units (including artifact keys), not cursor sequences or deduplicated hits.
// The builder still accepts an oversized first record as a single unit.
pub const DenseApplyBudget = struct {
    const second = @import("std").time.ns_per_s;
    pub const target = 3 * second;
    const hard = 8 * second;
    const floor = 256;

    cap: usize = 0,

    pub fn limit(self: DenseApplyBudget, configured: usize) usize {
        if (self.cap == 0 or configured == 0) return configured;
        return @min(configured, self.cap);
    }

    pub fn observe(self: *DenseApplyBudget, configured: usize, items: usize, ns: u64) void {
        if (configured <= floor or items == 0 or ns == 0) return;
        const current = self.limit(configured);
        if (ns > hard) {
            // Include fixed per-call costs in the estimate. Never raise the
            // bound on an oversized record or collapse to one-item windows.
            const scaled = @as(u128, items) * target / ns;
            self.cap = @intCast(@min(current, @max(floor, scaled)));
        } else if (self.cap != 0 and ns < target and items >= current / 2) {
            // Only a substantially filled window can demonstrate recovery.
            const grown = current +| (current / 4);
            self.cap = if (grown >= configured) 0 else grown;
        }
    }
};

test "dense replay responds to slow application even when publication is cheap" {
    const std = @import("std");
    const second = std.time.ns_per_s;
    const max_items = 25_000;
    var budget = DenseApplyBudget{};
    // 97 records, each with 128 document keys and 128 supplied vectors.
    // The finish-only controller would admit all 97 on the following turn.
    const record = 256;
    try std.testing.expectEqual(97, budget.limit(max_items) / record);
    budget.observe(max_items, 97 * record, 79 * second);
    const records = budget.limit(max_items) / record;
    try std.testing.expectEqual(3, records);
    try std.testing.expectEqual(128, budget.limit(128));
    try std.testing.expectEqual(0, budget.limit(0));
    const reduced = budget.cap;
    budget.observe(max_items, 1, second);
    budget.observe(max_items, 0, 90 * second);
    budget.observe(max_items, reduced, 4 * second);
    try std.testing.expectEqual(reduced, budget.cap);
    budget.observe(max_items, reduced, second);
    try std.testing.expect(budget.cap > reduced);
    for (0..32) |_| budget.observe(max_items, budget.limit(max_items), second);
    try std.testing.expectEqual(max_items, budget.limit(max_items));
    budget.observe(max_items, 1, 60 * second);
    try std.testing.expectEqual(record, budget.limit(max_items));
    budget.observe(max_items, std.math.maxInt(usize), 10 * second);
    try std.testing.expectEqual(record, budget.limit(max_items));
}
