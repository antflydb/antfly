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

//! Builder-owned schedule for optional obsolete posting rewrites.
//! No reader accesses this state. HBC publishes only the resulting deadline.
const std = @import("std");
const sec = std.time.ns_per_s;
const Window = @This();

pub const Mode = enum { off, fixed, growing };
pub const min_bytes = 64 * 1024 * 1024;
pub const limit_bytes = 128 * 1024 * 1024;

mode: Mode = .off,
generation: u64 = 0,
installed: u64 = 0,
quiet_ns: u64 = 0,
first_deadline: u64 = 0,
extension_ns: u64 = 0,

pub fn arm(mode: Mode, installed: u64, generation: u64, tail: u64, cost_ns: u64) Window {
    if (mode == .off or tail >= limit_bytes or cost_ns == 0) return .{};
    const quiet = @min(cost_ns, 30 * sec);
    return .{
        .mode = mode,
        .generation = generation,
        .installed = installed,
        .quiet_ns = quiet,
        .first_deadline = if (tail >= min_bytes) installed +| quiet else 0,
    };
}

pub fn eligible(wal: u64) bool {
    return wal >= min_bytes and wal < limit_bytes;
}

/// Only call for optional work. A zero deadline admits the request.
/// A quiet or exhausted generation cannot restart its timer on another write.
pub fn deadline(self: *Window, generation: u64, wal: u64, last_commit: u64, now: u64) u64 {
    if (self.mode == .off or generation != self.generation or !eligible(wal)) return 0;
    if (self.first_deadline == 0) {
        // A small rebased suffix crossed the floor later. Credit quiet time
        // since the source commit even if maintenance did not poll promptly.
        if (last_commit <= self.installed or last_commit > now) {
            self.mode = .off;
            return 0;
        }
        self.first_deadline = last_commit +| self.quiet_ns;
    }
    const first = self.first_deadline;
    if (now < first) return first;
    if (self.mode == .growing and last_commit <= now) {
        const until = @min(first +| (3 * self.quiet_ns), last_commit +| self.quiet_ns);
        if (now < until) {
            self.extension_ns = until - first;
            return until;
        }
    }
    self.mode = .off;
    return 0;
}

test "checkpoint patch window sustained suffix at one MiB per second" {
    // A small deterministic workload. The threshold and observed starting
    // prefix come from the 1M + 250K run. The arrival cadence is synthetic.
    const mib = 1024 * 1024;
    const prefix = 68336604;
    const installed = 500 * sec;
    for ([_]Mode{ .off, .fixed, .growing }, [_]usize{ 0, 30, 63 }) |mode, expected| {
        var window = arm(mode, installed, 4, prefix, 180 * sec);
        for (0..65) |i| {
            const now = installed + i * sec;
            const next = window.deadline(4, prefix + i * mib, now, now);
            if (i == expected) {
                try std.testing.expectEqual(0, next);
                break;
            }
            try std.testing.expect(next > now);
        } else return error.NoProgress;
        try std.testing.expectEqual(mode == .growing, window.extension_ns > 0);
    }
}

test "checkpoint patch window never renews after quiet or on the wrong generation" {
    const t = 100 * sec;
    var win = arm(.growing, t, 7, 0, 5 * sec);
    try std.testing.expectEqual(0, win.deadline(8, min_bytes, t + sec, t + sec));
    try std.testing.expectEqual(0, win.deadline(7, min_bytes - 1, t + sec, t + sec));
    try std.testing.expectEqual(t + 7 * sec, win.deadline(7, min_bytes, t + 2 * sec, t + 6 * sec));
    try std.testing.expectEqual(0, win.deadline(7, min_bytes, t + 2 * sec, t + 7 * sec));
    try std.testing.expectEqual(0, win.deadline(7, min_bytes, t + 8 * sec, t + 8 * sec));
    win = arm(.growing, t, 7, min_bytes, 5 * sec);
    for (0..20) |i| {
        const at = t + i * sec;
        const next = win.deadline(7, min_bytes + i, at, at);
        try std.testing.expect(next > at and next <= t + 20 * sec);
    }
    try std.testing.expectEqual(0, win.deadline(7, min_bytes + 20, t + 20 * sec, t + 20 * sec));
    try std.testing.expectEqual(15 * sec, win.extension_ns);
}
