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

/// Called only after every candidate has declined a write before dispatch.
/// Refresh a stale roster immediately. For a keyed request, allow one more
/// discovery after the peer cache's miss cooldown. Repeating the refresh
/// sooner can only return the same generation during a drain.
pub fn refreshAfterMiss(attempt: usize, identified: bool, budget: anytype, admission: anytype, cooldown_ns: u64) !bool {
    const deadline = budget.clock.deadline_ns orelse return false;
    const now = budget.clock.nowNs();
    if (now >= deadline) return false;
    if (attempt == 0) return true;
    if (!identified or attempt != 1 or cooldown_ns >= deadline - now) return false;
    const ready = now + cooldown_ns;
    while (true) {
        try admission.check();
        try budget.check();
        const current = budget.clock.nowNs();
        if (current >= ready) return current < deadline;
        try budget.clock.sleepNs(@min(ready - current, 10 * std.time.ns_per_ms));
    }
}

test "QuePaxa slot admission distinguishes keyed placement retries after a drain from anonymous writes" {
    const ms = std.time.ns_per_ms;
    const Clock = struct {
        elapsed: u64 = 0,
        deadline_ns: ?u64 = 5000 * ms,
        fn nowNs(self: *const @This()) u64 {
            return self.elapsed;
        }
        fn sleepNs(self: *@This(), ns: u64) !void {
            self.elapsed += ns;
        }
    };
    const Budget = struct {
        clock: *Clock,
        cancel_at: u64 = std.math.maxInt(u64),
        fn check(self: @This()) !void {
            if (self.clock.nowNs() >= self.cancel_at) return error.Cancelled;
        }
    };
    var clock: Clock = .{};
    const budget: Budget = .{ .clock = &clock };
    const cooldown = 1000 * ms;
    for ([_]bool{ false, true }) |identified| {
        try std.testing.expect(try refreshAfterMiss(0, identified, budget, budget, cooldown));
    }
    try std.testing.expect(!try refreshAfterMiss(1, false, budget, budget, cooldown));
    try std.testing.expectEqual(0, clock.elapsed);
    try std.testing.expect(try refreshAfterMiss(1, true, budget, budget, cooldown));
    try std.testing.expect(!try refreshAfterMiss(2, true, budget, budget, cooldown));
    try std.testing.expectEqual(cooldown, clock.elapsed);
    clock.deadline_ns = 2 * cooldown;
    try std.testing.expect(!try refreshAfterMiss(1, true, budget, budget, cooldown));
    try std.testing.expectEqual(cooldown, clock.elapsed);
    clock.deadline_ns = clock.elapsed;
    try std.testing.expect(!try refreshAfterMiss(0, true, budget, budget, cooldown));
    const canceled: Budget = .{ .clock = &clock, .cancel_at = 15 * ms };
    inline for (.{ false, true }) |revoke_admission| {
        clock = .{};
        const request = if (revoke_admission) budget else canceled;
        const admission = if (revoke_admission) canceled else budget;
        try std.testing.expectError(error.Cancelled, refreshAfterMiss(1, true, request, admission, cooldown));
        try std.testing.expectEqual(20 * ms, clock.elapsed);
    }
}
