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

//! Optional device-pressure experiments. No authority or acknowledgement
//! decision depends on the outcome of a reservation or the sync fan-out.
const std = @import("std");

pub const max_extent = 24 << 20;
pub fn extent(previous: u64, limit: u64, available: ?u64) u64 {
    // Avoid allocating space for idle shards. Leave at least 1 GiB free
    // in addition to respecting the manager's filesystem admission rules.
    const bytes = @min(previous, limit, max_extent);
    if (bytes < 8 << 20 or (available orelse return 0) -| bytes < 1 << 30) return 0;
    return bytes;
}

pub const Demand = struct {
    active: std.atomic.Value(usize) = .init(0),

    pub fn enter(self: *Demand) void {
        _ = self.active.fetchAdd(1, .acq_rel);
    }

    pub fn leave(self: *Demand) void {
        const old = self.active.fetchSub(1, .acq_rel);
        std.debug.assert(old != 0);
    }

    pub fn serializeBuilder(self: *const Demand) bool {
        return self.active.load(.acquire) != 0;
    }
};

test "source vector payloads published readers and WAL suffix progress obey extent and foreground limits" {
    const mib = 1 << 20;
    try std.testing.expectEqual(0, extent(mib, 64 * mib, 4096 * mib));
    try std.testing.expectEqual(0, extent(64 * mib, 64 * mib, null));
    try std.testing.expectEqual(0, extent(64 * mib, 64 * mib, 1025 * mib));
    try std.testing.expectEqual(16 * mib, extent(64 * mib, 16 * mib, 4096 * mib));
    try std.testing.expectEqual(max_extent, extent(64 * mib, 64 * mib, 4096 * mib));
    var demand = Demand{};
    try std.testing.expect(!demand.serializeBuilder());
    demand.enter();
    demand.enter();
    try std.testing.expect(demand.serializeBuilder());
    demand.leave();
    try std.testing.expect(demand.serializeBuilder());
    demand.leave();
    try std.testing.expect(!demand.serializeBuilder());
}
