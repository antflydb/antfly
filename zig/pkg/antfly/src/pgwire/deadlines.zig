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

const Key = struct {
    ns: i64,
    address: usize,

    fn compare(a: Key, b: Key) std.math.Order {
        return if (a.ns == b.ns) std.math.order(a.address, b.address) else std.math.order(a.ns, b.ns);
    }
};
const Tree = std.Treap(Key, Key.compare);

pub const Phase = enum { startup, idle, idle_transaction, execution };

/// The connection owner waits for protocol completion or expiry on the same
/// event. Only that owner cancels and joins its protocol task. The listener
/// never waits for a backend while servicing another connection's deadline.
pub const Timer = struct {
    phase: Phase = .startup,
    queue: *Queue,
    stream: ?std.Io.net.Stream = null,
    canceled: ?*std.atomic.Value(bool) = null,
    finished: std.Io.Event = .unset,
    node: Tree.Node = undefined,
    state: enum { inactive, armed, expired } = .inactive,

    pub fn update(self: *Timer, io: std.Io, ns: i64) void {
        self.arm(io, ns, .execution);
    }

    pub fn arm(self: *Timer, io: std.Io, ns: i64, phase: Phase) void {
        const queue = self.queue;
        queue.mutex.lockUncancelable(io);
        defer queue.mutex.unlock(io);
        self.phase = phase;
        switch (self.state) {
            .expired => return,
            .armed => {
                if (self.node.key.ns == ns) return;
                self.unlink();
            },
            .inactive => {},
        }
        var entry = queue.tree.getEntryFor(.{ .ns = ns, .address = @intFromPtr(self) });
        entry.set(&self.node);
        self.state = .armed;
        // Extending or removing the earliest deadline may cause one early
        // wakeup. Only an earlier deadline requires interrupting the wait.
        if (ns < queue.sleep_until) {
            queue.sleep_until = ns;
            queue.changed.set(io);
        }
    }

    fn unlink(self: *Timer) void {
        var entry = self.queue.tree.getEntryForExisting(&self.node);
        entry.set(null);
        self.state = .inactive;
    }

    pub fn remove(self: *Timer, io: std.Io) void {
        self.queue.mutex.lockUncancelable(io);
        defer self.queue.mutex.unlock(io);
        if (self.state == .armed) self.unlink();
    }
};

pub const Queue = struct {
    mutex: std.Io.Mutex = .init,
    changed: std.Io.Event = .unset,
    tree: Tree = .{},
    expiries: std.enums.EnumArray(Phase, std.atomic.Value(u64)) = .initFill(.init(0)),
    sleep_until: i64 = std.math.maxInt(i64),

    pub fn run(self: *Queue, io: std.Io) void {
        while (true) {
            self.mutex.lock(io) catch return;
            self.changed.reset();
            const now = std.Io.Clock.awake.now(io).nanoseconds;
            var timeout: std.Io.Timeout = .none;
            self.sleep_until = std.math.maxInt(i64);
            while (self.tree.getMin()) |node| {
                if (node.key.ns > now) {
                    self.sleep_until = node.key.ns;
                    timeout = .{ .deadline = .{ .clock = .awake, .raw = .{ .nanoseconds = node.key.ns } } };
                    break;
                }
                const timer: *Timer = @fieldParentPtr("node", node);
                timer.unlink();
                timer.state = .expired;
                _ = self.expiries.getPtr(timer.phase).fetchAdd(1, .monotonic);
                timer.finished.set(io);
                if (timer.canceled) |canceled| canceled.store(true, .release);
                if (timer.stream) |stream| stream.shutdown(io, .both) catch {};
            }
            self.mutex.unlock(io);
            self.changed.waitTimeout(io, timeout) catch |err| switch (err) {
                error.Canceled => return,
                error.Timeout => {},
            };
        }
    }
};

test "pgwire shared watcher handles shortened, extended, removed and equal deadlines" {
    const io = std.testing.io;
    var queue: Queue = .{};
    var jobs: std.Io.Group = .init;
    var timers: [4]Timer = @splat(.{ .queue = &queue });
    defer for (&timers) |*timer| timer.remove(io);

    const now: i64 = @intCast(std.Io.Clock.awake.now(io).nanoseconds);
    const late = now + 60 * std.time.ns_per_s;
    // Register the same elapsed deadline twice before the watcher starts.
    // Extend one timer and remove the other without racing wall-clock time.
    timers[1].update(io, now);
    timers[2].update(io, now);
    timers[1].update(io, late);
    timers[2].remove(io);
    timers[0].update(io, late);
    timers[3].update(io, late);
    try jobs.concurrent(io, Queue.run, .{ &queue, io });
    defer jobs.cancel(io);
    // Wait until the watcher has consumed the original wakeup and is using
    // the long deadline, before installing the earlier one.
    for (0..3000) |_| {
        if (!queue.changed.isSet()) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.WatcherDidNotStart;
    timers[0].update(io, now);
    timers[3].update(io, now);
    for ([_]usize{ 0, 3 }) |i| {
        try timers[i].finished.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } });
    }
    try std.testing.expect(!timers[1].finished.isSet());
    try std.testing.expect(!timers[2].finished.isSet());
}
