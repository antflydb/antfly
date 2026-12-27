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

//! Advisory recent activity only. Fixed storage, no tenant labels in
//! process metrics, and collisions evict an estimate without mixing counts.
const std = @import("std");

pub const Activity = struct {
    const Slot = struct {
        identity: [32]u8 = @splat(0),
        start: u64 = 0,
        requests: u32 = 0,
    };
    mutex: std.Io.Mutex = .init,
    slots: [256]Slot = @splat(.{}),

    pub fn busy(self: *Activity, prefix: []const u8, now: u64, record: bool) bool {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(prefix, &digest, .{});
        self.mutex.lockUncancelable(std.Options.debug_io);
        defer self.mutex.unlock(std.Options.debug_io);
        const slot = &self.slots[digest[0]];
        if (!std.mem.eql(u8, &slot.identity, &digest) or now -| slot.start >= 60 * std.time.ns_per_s) {
            if (!record) return false;
            slot.* = .{ .identity = digest, .start = now };
        }
        if (record) slot.requests +|= 1;
        return slot.requests >= 120;
    }
};

test "tenant search heat stays bounded and expires" {
    var activity: Activity = .{};
    for (0..119) |_| try std.testing.expect(!activity.busy("a", 0, true));
    try std.testing.expect(activity.busy("a", 0, true));
    try std.testing.expect(!activity.busy("b", 0, false));
    try std.testing.expect(activity.busy("a", 0, false));
    try std.testing.expect(!activity.busy("a", 60 * std.time.ns_per_s, false));
}
