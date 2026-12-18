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

pub const Mode = enum { off, fixed, growing, full_cost };
pub const min_bytes = 64 * 1024 * 1024;
pub const limit_bytes = 128 * 1024 * 1024;
pub const full_bytes = 192 * 1024 * 1024;

/// Extra crossover band for a flat, classic base. The caller separately
/// requires the normal layout and WAL eligibility checks. Do not reinterpret
/// the established three-quarter cutoff or move its logical-delta predicate.
pub fn flatBand(nodes: u64, changed: u64, depth: usize) bool {
    return depth == 0 and nodes > 1 and
        changed >= nodes - nodes / 3 and changed < nodes - nodes / 4;
}

test "checkpoint patch window flat rewrite isolates intermediate breadth" {
    // First delta after four full publications on the 1M + 250K snapshot.
    try std.testing.expect(flatBand(9697, 7237, 0));
    try std.testing.expect(!flatBand(9697, 7237, 1));
    try std.testing.expect(!flatBand(9697, 6464, 0));
    try std.testing.expect(flatBand(9697, 6465, 0));
    try std.testing.expect(flatBand(9697, 7272, 0));
    try std.testing.expect(!flatBand(9697, 7273, 0));
    try std.testing.expect(!flatBand(0, 0, 0));
    try std.testing.expect(!flatBand(1, 1, 0));
    try std.testing.expect(!flatBand(9697, 10000, 0));
    // Independent widened cross-products check the integer boundaries.
    for (2..128) |n| for (0..n + 2) |k| {
        try std.testing.expectEqual(3 * k >= 2 * n and 4 * k < 3 * n, flatBand(n, k, 0));
    };
}

pub fn limit(mode: Mode) u64 {
    return if (mode == .full_cost) full_bytes else limit_bytes;
}

mode: Mode = .off,
generation: u64 = 0,
installed: u64 = 0,
quiet_ns: u64 = 0,
first_deadline: u64 = 0,
extension_ns: u64 = 0,

pub fn arm(mode: Mode, installed: u64, generation: u64, tail: u64, cost_ns: u64) Window {
    if (mode == .off or tail >= limit(mode) or cost_ns == 0) return .{};
    const quiet = @min(cost_ns, 30 * sec);
    return .{
        .mode = mode,
        .generation = generation,
        .installed = installed,
        .quiet_ns = quiet,
        .first_deadline = if (tail >= min_bytes) installed +| quiet else 0,
    };
}

/// Only call for optional work. A zero deadline admits the request.
/// A quiet or exhausted generation cannot restart its timer on another write.
pub fn deadline(self: *Window, generation: u64, wal: u64, last_commit: u64, now: u64) u64 {
    if (self.mode == .off or generation != self.generation or wal < min_bytes or wal >= limit(self.mode)) return 0;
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
    if ((self.mode == .growing or self.mode == .full_cost) and last_commit <= now) {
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

// The last two planner checkpoints started at these two WAL sizes.
// Replay the same volume at a synthetic cadence. This tests admission
// only, not how much time or physical I/O the resulting build consumes.
test "checkpoint patch window full cost absorbs terminal suffix without delaying quiet or hard pressure" {
    const prefix = 68_336_604;
    const suffix = 84_445_433;
    const t = 500 * sec;
    for ([_]Mode{ .growing, .full_cost }) |mode| {
        var window = arm(mode, t, 54, prefix, 300 * sec);
        var first: usize = 0;
        for (0..111) |i| {
            const committed: u64 = @min(i, 80);
            const bytes = prefix + @as(u64, suffix) * committed / 80;
            if (window.deadline(54, bytes, t + committed * sec, t + i * sec) == 0) {
                first = i;
                break;
            }
        }
        try std.testing.expectEqual(@as(usize, if (mode == .growing) 63 else 110), first);
        try std.testing.expectEqual(0, window.deadline(54, prefix + suffix, t + 111 * sec, t + 111 * sec));
    }
    var full = arm(.full_cost, t, 9, limit_bytes, 300 * sec);
    try std.testing.expectEqual(0, full.deadline(10, limit_bytes, t, t));
    try std.testing.expectEqual(t + 30 * sec, full.deadline(9, full_bytes - 1, t, t));
    try std.testing.expectEqual(0, full.deadline(9, full_bytes, t, t));
    try std.testing.expectEqual(Mode.off, arm(.full_cost, t, 9, full_bytes, 300 * sec).mode);
    try std.testing.expectEqual(Mode.off, arm(.growing, t, 9, limit_bytes, 300 * sec).mode);
    try std.testing.expectEqual(0, full.deadline(9, full_bytes - 1, t + 120 * sec, t + 120 * sec));
}

// A fresh process can inherit a broad, searchable WAL below the idle
// checkpoint floor. Give the first optional scan build one opportunity
// to absorb source writes. The builder mutex owns this state. No timer
// runs and no caller sleeps. An expired decision cannot be rearmed.
pub const Reopen = struct {
    started: ?u64 = null,
    generation: u64 = 0,
    expired: bool = false,

    pub fn hold(self: *@This(), generation: u64, bytes: u64, recovered: u64, nodes: u64, last_commit: u64, now: u64) bool {
        if (self.expired) return false;
        if (self.started == null) {
            if (bytes < min_bytes / 2 or bytes >= min_bytes or nodes < 2 or recovered < nodes / 3 + @intFromBool(nodes % 3 != 0)) return false;
            self.generation = generation;
            self.started = now;
        }
        const start = self.started.?;
        if (self.generation != generation or bytes >= limit_bytes or now < start or last_commit > now or
            now - start >= 30 * sec or now - @max(start, last_commit) >= 5 * sec)
        {
            self.expired = true;
            return false;
        }
        return true;
    }
};

test "checkpoint patch window coalesces recovered scan work once and bounds quiet and busy delay" {
    const t = 120 * sec;
    const bytes = 52_269_102;
    var idle = Reopen{};
    try std.testing.expect(!idle.hold(1, bytes, 2946, 8839, 0, t));
    try std.testing.expect(!idle.hold(1, min_bytes, 4429, 8839, 0, t));
    try std.testing.expect(!idle.hold(1, 0, 4429, 8839, 0, t));
    try std.testing.expect(idle.hold(1, bytes, 4429, 8839, 0, t));
    var busy = idle;
    var switched = idle;
    var pressure = idle;
    try std.testing.expect(!idle.hold(1, bytes, 4429, 8839, 0, t + 5 * sec));
    try std.testing.expect(!idle.hold(1, bytes, 4429, 8839, t + 6 * sec, t + 6 * sec));
    try std.testing.expect(!switched.hold(2, bytes, 4429, 8839, t, t + sec));
    try std.testing.expect(!pressure.hold(1, limit_bytes, 4429, 8839, t, t + sec));
    for (1..31) |i| {
        const at = t + i * sec;
        try std.testing.expectEqual(i < 30, busy.hold(1, bytes + i * 1024 * 1024, 4429, 8839, at, at));
    }
}
