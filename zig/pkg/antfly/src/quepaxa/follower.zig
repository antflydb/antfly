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

//! Maintain a replica's durable application between client operations.
//! Each source has at most one follower poll in flight.
const std = @import("std");

pub fn Follower(comptime Peer: type, comptime Sink: type) type {
    return struct {
        const Self = @This();
        const voter_count = @typeInfo(@TypeOf(@as(Peer.Config, undefined).endpoints)).array.len;

        peer: *Peer,
        sink: *Sink,
        idle_ms: u32,
        entry_budget: usize,
        tasks: std.Io.Group = .init,
        started: bool = false,
        stopping: std.atomic.Value(bool) = .init(false),
        failure: std.atomic.Value(u16) = .init(0),
        snapshot_voters: std.atomic.Value(u16) = .init(0),
        scheduler: ?*Scheduler = null,
        polls: [voter_count]Poll = undefined,
        // Protected by Scheduler.mutex, including while unregister drains.
        running_polls: usize = 0,

        const Poll = struct {
            node: std.DoublyLinkedList.Node = .{},
            follower: *Self,
            voter: usize,
            remote: ?u64,
            ready_at: i96 = 0,
            state: enum { queued, running, stopped } = .queued,
        };

        /// Share a fixed number of polling workers across a data server's
        /// mounted shards. Each new mount adds queue entries to the same workers.
        pub const Scheduler = struct {
            io: std.Io,
            workers: std.Io.Group = .init,
            mutex: std.Io.Mutex = .init,
            changed: std.Io.Condition = .init,
            drained: std.Io.Condition = .init,
            queue: std.DoublyLinkedList = .{},
            per_shard_limit: usize = 1,
            active: std.DoublyLinkedList = .{},
            remote_limit: usize = 1,
            per_remote: usize = 1,

            pub fn start(self: *Scheduler, worker_count: usize) !void {
                std.debug.assert(worker_count != 0);
                // Different shards can each lose a different minority.
                // Keep one worker available for local apply even when every
                // remote slot is waiting on a different node. Small pools
                // need both slots to make progress against one slow peer.
                self.remote_limit = if (worker_count > 2) worker_count - 1 else worker_count;
                const faults = @max(1, (voter_count - 1) / 2);
                self.per_remote = @max(1, (self.remote_limit - 1) / faults);
                // A healthy voter on this shard must remain runnable when a
                // minority stalls, without letting one shard take the pool.
                self.per_shard_limit = @max(1, @min(worker_count - 1, @max(worker_count / 2, faults + 1)));
                errdefer self.stop();
                for (0..worker_count) |_| try self.workers.concurrent(self.io, run, .{self});
            }

            pub fn stop(self: *Scheduler) void {
                std.debug.assert(self.queue.first == null);
                self.workers.cancel(self.io);
            }

            fn register(self: *Scheduler, follower: *Self) void {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                follower.scheduler = self;
                const config = follower.peer.log.config;
                for (&follower.polls, 0..) |*poll, voter| {
                    const node = config.members[voter];
                    poll.* = .{ .follower = follower, .voter = voter, .remote = if (node == config.node) null else node };
                    self.queue.append(&poll.node);
                }
                self.changed.broadcast(self.io);
            }

            fn unregister(self: *Scheduler, follower: *Self) void {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                follower.scheduler = null;
                for (&follower.polls) |*poll| {
                    if (poll.state == .queued) {
                        self.queue.remove(&poll.node);
                        poll.state = .stopped;
                    }
                }
                for (&follower.polls) |*poll| {
                    while (poll.state == .running) self.drained.waitUncancelable(self.io, &self.mutex);
                }
            }

            // The active list is bounded by the worker count. No allocation
            // or per-node state survives completion or unmount.
            fn saturated(self: *Scheduler, remote: u64) bool {
                var total: usize = 0;
                var count: usize = 0;
                var next = self.active.first;
                while (next) |node| : (next = node.next) {
                    const poll: *Poll = @alignCast(@fieldParentPtr("node", node));
                    const node_id = poll.remote orelse continue;
                    total += 1;
                    if (total >= self.remote_limit) return true;
                    if (node_id == remote) {
                        count += 1;
                        if (count >= self.per_remote) return true;
                    }
                }
                return false;
            }

            fn take(self: *Scheduler) !*Poll {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                while (true) {
                    const now = std.Io.Clock.now(.awake, self.io).nanoseconds;
                    var earliest: ?i96 = null;
                    var next = self.queue.first;
                    while (next) |node| : (next = node.next) {
                        const poll: *Poll = @alignCast(@fieldParentPtr("node", node));
                        if (poll.follower.running_polls >= self.per_shard_limit) continue;
                        if (poll.ready_at <= now) {
                            if (poll.remote) |remote| {
                                if (self.saturated(remote)) continue;
                            }
                            poll.follower.running_polls += 1;
                            self.queue.remove(node);
                            self.active.append(node);
                            poll.state = .running;
                            return poll;
                        }
                        earliest = @min(earliest orelse poll.ready_at, poll.ready_at);
                    }
                    if (earliest) |at| {
                        self.changed.waitTimeout(self.io, &self.mutex, .{
                            .deadline = .{ .clock = .awake, .raw = .{ .nanoseconds = at } },
                        }) catch |err| if (err != error.Timeout) return err;
                    } else {
                        try self.changed.wait(self.io, &self.mutex);
                    }
                }
            }

            fn finish(self: *Scheduler, poll: *Poll, result: ?Peer.FollowStatus) void {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                self.active.remove(&poll.node);
                const follower = poll.follower;
                follower.running_polls -= 1;
                // A queued voter may become eligible even if the completed
                // poll sealed or failed and will never be requeued.
                defer self.changed.signal(self.io);
                if (result) |status| {
                    if (status != .sealed and follower.scheduler != null) {
                        const delay = if (status == .more) 0 else follower.idle_ms;
                        poll.ready_at = std.Io.Clock.now(.awake, self.io).nanoseconds + @as(i96, delay) * std.time.ns_per_ms;
                        poll.state = .queued;
                        self.queue.append(&poll.node);
                        return;
                    }
                }
                poll.state = .stopped;
                if (follower.scheduler == null) self.drained.broadcast(self.io);
            }

            fn run(self: *Scheduler) void {
                while (true) {
                    std.Io.checkCancel(self.io) catch return;
                    const poll = self.take() catch return;
                    const status = poll.follower.follow(poll.voter);
                    self.finish(poll, status);
                }
            }
        };

        /// The host owns start/stop and keeps the peer, routes, WAL and sink
        /// alive until stop returns. Start only after all endpoints are set.
        pub fn start(self: *@This()) !void {
            if (self.started) return error.AlreadyStarted;
            if (self.idle_ms == 0 or self.entry_budget == 0) return error.InvalidFollowBudget;
            self.started = true;
            errdefer self.stop();
            for (self.peer.log.config.members, 0..) |_, voter| {
                try self.tasks.concurrent(self.peer.io, drive, .{ self, voter });
            }
        }

        pub fn stop(self: *@This()) void {
            self.stopping.store(true, .release);
            if (self.scheduler) |scheduler| {
                scheduler.unregister(self);
                return;
            }
            self.tasks.cancel(self.peer.io);
        }

        pub fn startScheduled(self: *Self, scheduler: *Scheduler) !void {
            if (self.started) return error.AlreadyStarted;
            if (self.idle_ms == 0 or self.entry_budget == 0) return error.InvalidFollowBudget;
            self.started = true;
            scheduler.register(self);
        }

        pub fn check(self: *const @This()) !void {
            const failure = self.failure.load(.acquire);
            if (failure != 0) return @errorFromInt(failure);
        }

        pub fn hasSnapshotHint(self: *const Self) bool {
            return self.snapshot_voters.load(.acquire) != 0;
        }

        pub fn takeSnapshotHint(self: *Self) ?usize {
            const hints = self.snapshot_voters.load(.acquire);
            if (hints == 0) return null;
            const voter = @ctz(hints);
            _ = self.snapshot_voters.fetchAnd(~(@as(u16, 1) << @intCast(voter)), .acq_rel);
            return voter;
        }

        fn follow(self: *Self, voter: usize) ?Peer.FollowStatus {
            if (self.failure.load(.acquire) != 0) return null;
            const status = self.peer.followUntil(voter, self.sink, self.entry_budget, &self.stopping) catch |err| {
                if (err != error.Canceled and self.failure.cmpxchgStrong(0, @intFromError(err), .release, .monotonic) == null) {
                    const config = self.peer.log.config;
                    std.log.warn("QuePaxa follower stopped group={d} voter={d} source={d} err={s}", .{
                        config.group, config.node, config.members[voter], @errorName(err),
                    });
                }
                return null;
            };
            if (status == .snapshot_required)
                _ = self.snapshot_voters.fetchOr(@as(u16, 1) << @intCast(voter), .release);
            return status;
        }

        fn drive(self: *Self, voter: usize) void {
            while (true) {
                std.Io.checkCancel(self.peer.io) catch return;
                const status = self.follow(voter) orelse return;
                switch (status) {
                    .sealed => return,
                    .more => continue,
                    .idle, .unavailable, .snapshot_required => self.peer.io.sleep(.fromMilliseconds(self.idle_ms), .awake) catch return,
                }
            }
        }
    };
}

test "QuePaxa scheduled followers share bounded executor capacity across shards" {
    const Counts = [3]std.atomic.Value(u8);
    const Peer = struct {
        pub const Config = struct { endpoints: [3][]const u8 };
        pub const FollowStatus = enum { idle, more, unavailable, sealed, snapshot_required };
        io: std.Io,
        log: struct {
            config: struct { group: u64 = 1, node: u64 = 1, members: [3]u64 = .{ 1, 2, 3 } } = .{},
        } = .{},

        fn followUntil(_: *@This(), voter: usize, seen: *Counts, _: usize, _: ?*const std.atomic.Value(bool)) !FollowStatus {
            return if (seen[voter].fetchAdd(1, .release) == 0) .idle else .sealed;
        }
    };
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(3) });
    defer threaded.deinit();
    const io = threaded.io();
    const TestFollower = Follower(Peer, Counts);
    var scheduler: TestFollower.Scheduler = .{ .io = io };
    try scheduler.start(2);
    defer scheduler.stop();
    var peer: Peer = .{ .io = io };
    var seen: [20]Counts = @splat(@splat(.init(0)));
    var followers: [seen.len]TestFollower = undefined;
    var initialized: usize = 0;
    defer for (followers[0..initialized]) |*follower| follower.stop();
    for (&followers, &seen) |*follower, *voters| {
        follower.* = .{ .peer = &peer, .sink = voters, .idle_ms = 25, .entry_budget = 1 };
        try follower.startScheduled(&scheduler);
        initialized += 1;
    }

    const Foreground = struct {
        fn run() u64 {
            return 1;
        }
    };
    var foreground = try io.concurrent(Foreground.run, .{});
    try std.testing.expectEqual(1, foreground.await(io));
    const end = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromSeconds(2) });
    for (&seen) |*voters| for (voters) |*calls| {
        while (calls.load(.acquire) < 2 and !std.Io.Clock.Timestamp.now(io, .awake).compare(.gte, end)) {
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        try std.testing.expectEqual(2, calls.load(.acquire));
    };
}

test "QuePaxa scheduled voters cannot occupy every worker behind a stalled shard" {
    const Gate = struct {
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
    };
    const Peer = struct {
        pub const Config = struct { endpoints: [3][]const u8 };
        pub const FollowStatus = enum { idle, more, unavailable, sealed, snapshot_required };
        io: std.Io,
        log: struct {
            config: struct { group: u64 = 1, node: u64 = 1, members: [3]u64 = .{ 1, 2, 3 } } = .{},
        } = .{},

        fn followUntil(self: *@This(), voter: usize, gate: *Gate, _: usize, _: ?*const std.atomic.Value(bool)) !FollowStatus {
            if (voter == 0) gate.entered.set(self.io);
            gate.release.waitUncancelable(self.io);
            return .sealed;
        }
    };
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(2) });
    defer threaded.deinit();
    const io = threaded.io();
    const Scheduled = Follower(Peer, Gate);
    var scheduler: Scheduled.Scheduler = .{ .io = io };
    try scheduler.start(2);
    defer scheduler.stop();
    var gates: [2]Gate = @splat(.{});
    var peers: [2]Peer = @splat(.{ .io = io });
    var followers: [2]Scheduled = undefined;
    var started: usize = 0;
    defer {
        for (&gates) |*gate| gate.release.set(io);
        for (followers[0..started]) |*follower| follower.stop();
    }
    for (&followers, &peers, &gates) |*follower, *peer, *gate| {
        follower.* = .{ .peer = peer, .sink = gate, .idle_ms = 1, .entry_budget = 1 };
        try follower.startScheduled(&scheduler);
        started += 1;
        try gate.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(2) } });
    }
}

test "QuePaxa scheduled followers share bounded executor capacity across shards even with a stalled voter" {
    inline for (.{ 3, 5 }) |n| {
        try exerciseStalledVoters(n, false);
        try exerciseStalledVoters(n, true);
    }
}

fn exerciseStalledVoters(comptime n: usize, comptime mixed: bool) !void {
    const faults = (n - 1) / 2;
    const Probe = struct {
        stalled: [faults]std.Io.Event = @splat(.unset),
        resumed: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        healthy: std.Io.Event = .unset,
        local: std.Io.Event = .unset,
        first_local: std.Io.Event = .unset,
    };
    const Peer = struct {
        pub const Config = struct { endpoints: [n][]const u8 };
        pub const FollowStatus = enum { idle, more, unavailable, sealed, snapshot_required };
        io: std.Io,
        log: struct {
            config: struct { group: u64 = 1, node: u64 = 1, members: [n]u64 = if (n == 3) .{ 2, 1, 3 } else .{ 2, 4, 1, 3, 5 } } = .{},
        } = .{},

        fn followUntil(self: *@This(), voter: usize, probe: *Probe, _: usize, _: ?*const std.atomic.Value(bool)) !FollowStatus {
            switch (self.log.config.members[voter]) {
                1 => {
                    if (self.log.config.group == 5) probe.local.set(self.io);
                    if (self.log.config.group == 1) probe.first_local.set(self.io);
                },
                2, 4, 6, 8, 10 => |node| {
                    if (self.log.config.group == 1) probe.stalled[node / 2 - 1].set(self.io);
                    try probe.release.wait(self.io);
                    if (self.log.config.group == 5 and node == (if (mixed) 10 else 2)) probe.resumed.set(self.io);
                },
                3 => if (self.log.config.group == 5) probe.healthy.set(self.io),
                else => {},
            }
            return .sealed;
        }
    };
    const io = std.testing.io;
    const TestFollower = Follower(Peer, Probe);
    var scheduler: TestFollower.Scheduler = .{ .io = io };
    try scheduler.start(4);
    defer scheduler.stop();
    var probe: Probe = .{};
    var peers: [5]Peer = @splat(.{ .io = io });
    // The slow node occupies different positions in the ordered voter sets.
    peers[1].log.config.members = if (n == 3) .{ 1, 2, 3 } else .{ 1, 2, 4, 3, 5 };
    var followers: [peers.len]TestFollower = undefined;
    var initialized: usize = 0;
    defer for (followers[0..initialized]) |*follower| follower.stop();
    defer probe.release.set(io);
    const timeout: std.Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } };
    for (&followers, &peers, 1..) |*follower, *peer, group| {
        peer.log.config.group = group;
        // Each shard retains a healthy majority. Across the host there are
        // enough different stalled nodes to occupy the entire worker pool.
        if (mixed) peer.log.config.members = if (n == 3)
            .{ 2 * group, 1, 3 }
        else
            .{ 2 * group, 1, 3, 5, 7 };
        follower.* = .{ .peer = peer, .sink = &probe, .idle_ms = 25, .entry_budget = 1 };
        try follower.startScheduled(&scheduler);
        initialized += 1;
        if (group == 1) for (probe.stalled[0..if (mixed) 1 else faults]) |*event| try event.waitTimeout(io, timeout);
    }
    try probe.first_local.waitTimeout(io, timeout);
    try probe.local.waitTimeout(io, timeout);
    if (!mixed) try probe.healthy.waitTimeout(io, timeout);
    probe.release.set(io);
    try probe.healthy.waitTimeout(io, timeout);
    try probe.resumed.waitTimeout(io, timeout);
}
