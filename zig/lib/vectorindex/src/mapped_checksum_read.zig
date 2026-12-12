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

pub const AdjacentSpan = struct {
    before: u8 = 0,
    after: u8 = 0,
};

pub const max_advice_bytes = 256 * 1024;

// Bound mapped pages hinted by concurrent checksum operations. Admission
// never waits. The caller can always use the normal demand-read path.
const Budget = struct {
    active: std.atomic.Value(usize) = .init(0),
    const limit = 4 * max_advice_bytes;

    fn reserve(self: *@This(), bytes: usize) bool {
        return self.reserveWithin(bytes, limit);
    }

    fn reserveWithin(self: *@This(), bytes: usize, ceiling: usize) bool {
        var used = self.active.load(.monotonic);
        while (used <= ceiling and bytes <= ceiling - used) {
            used = self.active.cmpxchgWeak(used, used + bytes, .monotonic, .monotonic) orelse return true;
        }
        return false;
    }
};

var budget: Budget = .{};

// The standalone Linux fixture configures this before spawning readers.
// Release builds always retain the fixed process-wide bound.
pub const Trial = if (@import("builtin").is_test) struct {
    pub var limit: usize = Budget.limit;
    pub var declined = std.atomic.Value(usize).init(0);
} else struct {};

pub const Hint = struct {
    bytes: usize = 0,

    pub fn release(self: *@This()) void {
        if (self.bytes != 0) _ = budget.active.fetchSub(self.bytes, .monotonic);
        self.bytes = 0;
    }
};

/// Only for bytes from a pinned immutable file mapping. A checksum consumes
/// every requested byte. Submit a bounded prefix in one read-ahead request
/// instead of taking a synchronous fault for each page on MADV_RANDOM maps.
pub fn advise(bytes: []const u8) Hint {
    if (comptime @import("builtin").os.tag != .linux) return .{};
    const page = std.heap.pageSize();
    if (bytes.len < page) return .{};
    const start = std.mem.alignBackward(usize, @intFromPtr(bytes.ptr), page);
    const len = @intFromPtr(bytes.ptr) - start + @min(bytes.len, max_advice_bytes);
    const charge = std.mem.alignForward(usize, len, page);
    const testing = @import("builtin").is_test;
    if (!budget.reserveWithin(charge, if (testing) Trial.limit else Budget.limit)) {
        if (testing) _ = Trial.declined.fetchAdd(1, .monotonic);
        return .{};
    }
    var hint = Hint{ .bytes = charge };
    std.posix.madvise(@ptrFromInt(start), len, std.posix.MADV.WILLNEED) catch hint.release();
    return hint;
}

test "mapped checksum read budget bounds overlapping reservations" {
    var local: Budget = .{};
    try std.testing.expect(local.reserve(max_advice_bytes));
    try std.testing.expect(local.reserve(Budget.limit - max_advice_bytes));
    try std.testing.expect(!local.reserve(1));
    _ = local.active.fetchSub(max_advice_bytes, .monotonic);
    try std.testing.expect(!local.reserve(max_advice_bytes + 1));
    try std.testing.expect(local.reserve(max_advice_bytes));
}

test "eight concurrent checksum callers share four maximum-size hints" {
    if (comptime @import("builtin").single_threaded) return error.SkipZigTest;
    const Fixture = struct {
        local: Budget = .{},
        attempted: std.atomic.Value(usize) = .init(0),
        admitted: std.atomic.Value(usize) = .init(0),
        release: std.Io.Event = .unset,

        fn run(self: *@This()) void {
            const allowed = self.local.reserve(max_advice_bytes);
            if (allowed) _ = self.admitted.fetchAdd(1, .monotonic);
            _ = self.attempted.fetchAdd(1, .acq_rel);
            self.release.waitUncancelable(std.testing.io);
            if (allowed) _ = self.local.active.fetchSub(max_advice_bytes, .monotonic);
        }
    };
    var fixture = Fixture{};
    var workers: [8]std.Thread = undefined;
    var started: usize = 0;
    {
        defer {
            fixture.release.set(std.testing.io);
            for (workers[0..started]) |worker| worker.join();
        }
        for (&workers) |*worker| {
            worker.* = try std.Thread.spawn(.{}, Fixture.run, .{&fixture});
            started += 1;
        }
        while (fixture.attempted.load(.acquire) != workers.len) std.atomic.spinLoopHint();
        try std.testing.expectEqual(@as(usize, 4), fixture.admitted.load(.monotonic));
        try std.testing.expectEqual(Budget.limit, fixture.local.active.load(.monotonic));
    }
    try std.testing.expectEqual(@as(usize, 0), fixture.local.active.load(.monotonic));
}
