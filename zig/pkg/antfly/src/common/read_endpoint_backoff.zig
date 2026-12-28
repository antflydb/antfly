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
const platform_sync = @import("antfly_platform").sync;

/// Short-lived, process-local routing hints. The endpoint, rather than
/// the node ID, identifies a failure so a new address can serve immediately.
/// Keep the cache bounded even when a process sees many retired stores.
pub const ReadEndpointBackoff = struct {
    const Entry = struct { key: u64 = 0, until_ns: u64 = 0 };
    const cooldown_ns = 2 * std.time.ns_per_s;

    mutex: std.atomic.Mutex = .unlocked,
    latest_until_ns: std.atomic.Value(u64) = .init(0),
    entries: [64]Entry = @splat(.{}),

    fn keyForUri(uri: []const u8) ?u64 {
        const scheme_end = std.mem.indexOf(u8, uri, "://") orelse return null;
        const authority_start = scheme_end + 3;
        const origin_end = std.mem.indexOfAnyPos(u8, uri, authority_start, "/?#") orelse uri.len;
        if (origin_end == authority_start) return null;
        return std.hash.Wyhash.hash(0, uri[0..origin_end]);
    }

    pub fn observe(self: *@This(), uri: []const u8, now_ns: u64) void {
        const key = keyForUri(uri) orelse return;
        platform_sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        const until_ns = now_ns +| cooldown_ns;
        self.entries[key % self.entries.len] = .{ .key = key, .until_ns = until_ns };
        _ = self.latest_until_ns.fetchMax(until_ns, .release);
    }

    pub fn coolingDown(self: *@This(), uri: []const u8, now_ns: u64) bool {
        if (self.latest_until_ns.load(.acquire) <= now_ns) return false;
        const key = keyForUri(uri) orelse return false;
        platform_sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        const entry = self.entries[key % self.entries.len];
        return entry.key == key and now_ns < entry.until_ns;
    }
};
