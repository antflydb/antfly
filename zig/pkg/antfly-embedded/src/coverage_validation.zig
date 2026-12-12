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
const platform_time = @import("antfly_platform").time;
const CancellationToken = @import("antfly_cancellation").CancellationToken;

pub const CoverageValidation = struct {
    execution_deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,

    /// Filtered ANN must determine the candidate membership before traversal.
    /// A transient first-reader collision cannot change that membership.
    join_initialization: bool = false,
    worker_stop: ?*const std.atomic.Value(bool) = null,

    pub fn acquireProof(self: @This(), mutex: anytype) !void {
        return self.acquireWith(mutex, @TypeOf(mutex.*).tryLock);
    }

    pub fn acquireWith(self: @This(), lock: anytype, comptime try_lock: anytype) !void {
        try self.checkActive();
        if (try_lock(lock)) return;
        if (!self.join_initialization) return error.StorageReadTemporarilyUnavailable;
        var delay: u64 = 50 * std.time.ns_per_us;
        while (true) {
            try self.checkActive();
            const remaining = if (self.execution_deadline_ns) |end| end -| platform_time.monotonicNs() else delay;
            platform_time.sleepNs(@min(delay, remaining));
            try self.checkActive();
            if (try_lock(lock)) return;
            delay = @min(delay * 2, 2 * std.time.ns_per_ms);
        }
    }

    pub fn checkActive(self: @This()) !void {
        if (self.worker_stop) |stop| if (stop.load(.acquire)) return error.Cancelled;
        if (self.cancellation) |token| try token.check();
        if (self.execution_deadline_ns) |deadline_ns| {
            if (platform_time.monotonicNs() >= deadline_ns) return error.Timeout;
        }
    }
};

test "contended immutable proof retries only for joining callers" {
    const Held = struct {
        attempts: usize = 0,
        fn tryLock(self: *@This()) bool {
            self.attempts += 1;
            return self.attempts == 3;
        }
    };
    var held: Held = .{};
    const ordinary: CoverageValidation = .{};
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, ordinary.acquireProof(&held));
    try std.testing.expectEqual(@as(usize, 1), held.attempts);
    const join: CoverageValidation = .{ .join_initialization = true };
    try join.acquireProof(&held);
    try std.testing.expectEqual(@as(usize, 3), held.attempts);
    const expired: CoverageValidation = .{ .join_initialization = true, .execution_deadline_ns = platform_time.monotonicNs() };
    try std.testing.expectError(error.Timeout, expired.acquireProof(&held));
    const stop = std.atomic.Value(bool).init(true);
    const stopped: CoverageValidation = .{ .join_initialization = true, .worker_stop = &stop };
    try std.testing.expectError(error.Cancelled, stopped.acquireProof(&held));
    try std.testing.expectEqual(@as(usize, 3), held.attempts);
}

test "eight cold proof readers join the same first publication" {
    const io = std.testing.io;
    const Fixture = struct {
        mutex: std.atomic.Mutex = .unlocked,
        waiting: std.atomic.Value(usize) = .init(0),
        all_waiting: std.Io.Event = .unset,
        value: u32 = 0,
        const Shared = @This();
        const Reader = struct {
            fixture: *Shared,
            registered: bool = false,
            observed: u32 = 0,
            err: ?anyerror = null,
            fn tryLock(self: *@This()) bool {
                if (self.fixture.mutex.tryLock()) return true;
                if (!self.registered) {
                    self.registered = true;
                    if (self.fixture.waiting.fetchAdd(1, .acq_rel) == 7)
                        self.fixture.all_waiting.set(std.testing.io);
                }
                return false;
            }
            fn run(self: *@This()) void {
                const control: CoverageValidation = .{ .join_initialization = true };
                control.acquireProof(self) catch |err| {
                    self.err = err;
                    return;
                };
                defer self.fixture.mutex.unlock();
                self.observed = self.fixture.value;
            }
        };
    };
    var f: Fixture = .{};
    var readers: [8]Fixture.Reader = undefined;
    var threads: [8]std.Thread = undefined;
    var started: usize = 0;
    {
        try std.testing.expect(f.mutex.tryLock());
        defer {
            f.mutex.unlock();
            for (threads[0..started]) |thread| thread.join();
        }
        for (&readers, &threads) |*reader, *thread| {
            reader.* = .{ .fixture = &f };
            thread.* = try std.Thread.spawn(.{}, Fixture.Reader.run, .{reader});
            started += 1;
        }
        try f.all_waiting.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(3) } });
        f.value = 17;
    }
    for (readers) |reader| {
        if (reader.err) |err| return err;
        try std.testing.expectEqual(@as(u32, 17), reader.observed);
    }
}
