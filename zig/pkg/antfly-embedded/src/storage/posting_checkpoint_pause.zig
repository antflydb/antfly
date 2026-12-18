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

//! One checkpoint's foreground pacing decision. Only the builder updates
//! these counters. Pressure and promotion are sampled before every sleep.
const std = @import("std");
const Pause = @This();
const ms = std.time.ns_per_ms;
pub const optional_ns = 50 * ms;
pub const slice_ns = 4 * ms;
pub const Pressure = enum { idle, read_queue, query, query_quiet, write };

short_writes: bool = false,
short_write_slices: u64 = 0,
write_ns: u64 = 0,
// Preserve the aggregate for comparisons against earlier workers.
query_ns: u64 = 0,
query_quiet_ns: u64 = 0,
read_queue_ns: u64 = 0,

pub fn delay(self: *Pause, reason: Pressure, elapsed: u64, overdue_budget: ?u64) u64 {
    if (reason == .idle) return 0;
    const shorten = self.short_writes and reason == .write and overdue_budget == null;
    const budget = overdue_budget orelse if (shorten) @as(u64, slice_ns) else @as(u64, optional_ns);
    if (elapsed < budget) return @min(ms, budget - elapsed);
    if (shorten and elapsed < optional_ns) self.short_write_slices +|= 1;
    return 0;
}

pub fn record(self: *Pause, reason: Pressure, elapsed: u64) void {
    switch (reason) {
        .write => self.write_ns +|= elapsed,
        .query => self.query_ns +|= elapsed,
        .query_quiet => {
            self.query_ns +|= elapsed;
            self.query_quiet_ns +|= elapsed;
        },
        .read_queue => self.read_queue_ns +|= elapsed,
        .idle => unreachable,
    }
}

test "independent maintenance rechecks read priority at the write deadline" {
    for ([_]Pressure{ .query, .query_quiet, .read_queue, .write }) |next| {
        var policy: Pause = .{ .short_writes = true };
        var elapsed: u64 = 0;
        while (true) {
            const reason = if (elapsed < slice_ns) Pressure.write else next;
            const sleep = policy.delay(reason, elapsed, null);
            if (sleep == 0) break;
            try std.testing.expect(sleep <= ms and elapsed < optional_ns);
            policy.record(reason, sleep);
            elapsed += sleep;
        }
        try std.testing.expectEqual(if (next == .write) @as(u64, slice_ns) else @as(u64, optional_ns), elapsed);
        try std.testing.expectEqual(@as(u64, @intFromBool(next == .write)), policy.short_write_slices);
        try std.testing.expectEqual(slice_ns, policy.write_ns);
        try std.testing.expectEqual(elapsed, policy.write_ns + policy.query_ns + policy.read_queue_ns);
    }
}

test "independent maintenance preserves control, promotion and oversleep accounting" {
    var policy: Pause = .{};
    try std.testing.expectEqual(ms, policy.delay(.write, slice_ns, null));
    policy.short_writes = true;
    try std.testing.expectEqual(0, policy.delay(.idle, 0, null));
    try std.testing.expectEqual(0, policy.delay(.write, optional_ns + 1, null));
    try std.testing.expectEqual(1, policy.delay(.write, slice_ns - 1, null));
    try std.testing.expectEqual(ms, policy.delay(.write, slice_ns, 3 * slice_ns));
    try std.testing.expectEqual(0, policy.delay(.query, slice_ns, slice_ns));
    try std.testing.expectEqual(0, policy.short_write_slices);
}

test "independent maintenance separates quiet time without changing pacing" {
    var policy: Pause = .{};
    for ([_]u64{ 0, slice_ns, optional_ns }) |elapsed| {
        try std.testing.expectEqual(policy.delay(.query, elapsed, null), policy.delay(.query_quiet, elapsed, null));
        try std.testing.expectEqual(policy.delay(.query, elapsed, slice_ns), policy.delay(.query_quiet, elapsed, slice_ns));
    }
    policy.record(.query, 3 * ms);
    policy.record(.query_quiet, 2 * ms);
    policy.record(.read_queue, ms);
    try std.testing.expectEqual(5 * ms, policy.query_ns);
    try std.testing.expectEqual(2 * ms, policy.query_quiet_ns);
    try std.testing.expectEqual(ms, policy.read_queue_ns);
}
