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

//! Points the platform monotonic clock at a VoprIo for the calling thread.
//! Product code that reads `antfly_platform.time.monotonicNs()` directly,
//! without a borrowed `std.Io`, then sees simulated time, so the deadlines it
//! derives are the same when a history is recorded and when it is replayed.
//! This file is harness plumbing and is not a replayable adapter itself.

const std = @import("std");
const vopr = @import("vopr");
const platform_time = @import("antfly_platform").time;

pub const Scope = struct {
    previous: ?platform_time.MonotonicOverride,

    /// `sim` must stay at this address until `restore`.
    pub fn install(sim: *vopr.vopr_io.VoprIo) Scope {
        return .{ .previous = platform_time.swapMonotonicOverride(.{ .ctx = sim, .now_ns = simulatedNowNs }) };
    }

    /// Call on the installing thread before the VoprIo is torn down.
    pub fn restore(self: Scope) void {
        _ = platform_time.swapMonotonicOverride(self.previous);
    }
};

fn simulatedNowNs(ctx: *anyopaque) u64 {
    const sim: *vopr.vopr_io.VoprIo = @ptrCast(@alignCast(ctx));
    return @intCast(@max(0, std.Io.Clock.awake.now(sim.io()).toNanoseconds()));
}

test "platform monotonic clock follows the installed VoprIo" {
    var sim = try vopr.vopr_io.VoprIo.init(.{});
    defer sim.deinit();
    const scope = Scope.install(&sim);
    const before = platform_time.monotonicNs();
    try std.testing.expectEqual(before, @as(u64, @intCast(std.Io.Clock.awake.now(sim.io()).toNanoseconds())));
    sim.monotonic_ns += 7 * std.time.ns_per_ms;
    try std.testing.expectEqual(before + 7 * std.time.ns_per_ms, platform_time.monotonicNs());
    scope.restore();
    try std.testing.expect(platform_time.monotonicNs() != before + 7 * std.time.ns_per_ms);
}
