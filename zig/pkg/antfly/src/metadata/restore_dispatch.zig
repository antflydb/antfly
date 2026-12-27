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

//! Rebuild the durable job queue before admitting work for an assignment.
//! The host serializes transitions and proves authority using its own engine.
//! Cancellation probes must never enter consensus or wait on queue recovery.
const std = @import("std");
const sync = @import("antfly_platform").sync;
const Token = @import("antfly_local_sources").api_operation.GroupWorkToken;
const maintenance = @import("catalog_maintenance.zig");

/// Synchronize only the copy. No callers hold this lock over an RPC, an
/// authority read or a wait for an old dispatcher to stop.
pub const Assignment = struct {
    mutex: std.atomic.Mutex = .unlocked,
    token: ?Token = null,

    pub fn set(self: *Assignment, token: ?Token) void {
        sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        self.token = token;
    }

    pub fn get(self: *Assignment) ?Token {
        sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        return self.token;
    }

    pub fn matches(self: *Assignment, token: Token) bool {
        return std.meta.eql(self.get() orelse return false, token);
    }
};

pub const Dispatch = struct {
    owner: Assignment = .{},
    active: std.atomic.Value(u64) = .init(0),
    ready: std.atomic.Value(u64) = .init(0),

    pub fn suspendWork(self: *Dispatch) void {
        self.ready.store(0, .release);
        self.active.store(0, .release);
        self.owner.set(null);
    }

    /// Fast cancellation hint only. Capture and admission check the full token.
    pub fn current(self: *const Dispatch, generation: u64) bool {
        return generation != 0 and self.active.load(.acquire) == generation;
    }

    pub fn available(self: *const Dispatch) bool {
        return self.current(self.ready.load(.acquire));
    }

    pub fn readyFor(self: *Dispatch, token: Token) bool {
        return self.ready.load(.acquire) == token.generation and self.current(token.generation) and self.owner.matches(token);
    }

    pub fn prepare(self: *Dispatch, api: anytype, token: Token) !void {
        if (self.readyFor(token)) return;
        self.suspendWork();
        if (token.generation == 0 or token.group == 0 or token.node == 0) return error.NotLeader;
        self.owner.set(token);
        self.active.store(token.generation, .release);
        errdefer self.suspendWork();
        // A fenced attempt can exit after dequeue. Rebuild the durable FIFO
        // even if the same assignment returns after a loss of quorum.
        try api.prepareRestoreLeadership(token.generation);
        self.ready.store(token.generation, .release);
    }
};

/// Poll once per host wake. Session renewal is local. Only a prepared
/// worker may dispatch restore jobs. A failed wake is retried by the next
/// progress notification or periodic tick, never by replaying a mutation.
pub const Poller = struct {
    last_error: ?anyerror = null,

    pub fn tick(self: *Poller, api: anytype, stop: *const std.atomic.Value(bool), comptime prepare: anytype, args: anytype) void {
        if (stop.load(.acquire)) return;
        const assigned = @call(.auto, prepare, args) catch |err| {
            if (stop.load(.acquire)) return;
            maintenance.scheduleSessions(api);
            self.deferred(err);
            return;
        };
        if (stop.load(.acquire)) return;
        maintenance.scheduleSessions(api);
        if (assigned and !stop.load(.acquire)) {
            api.pollRestoreJobsOnce() catch |err| return self.deferred(err);
        }
        self.last_error = null;
    }

    fn deferred(self: *Poller, err: anyerror) void {
        if (err != error.Canceled and err != error.Cancelled and !@import("authority.zig").isRetryableError(err) and
            (self.last_error == null or self.last_error.? != err))
            std.log.warn("metadata job dispatch deferred err={s}", .{@errorName(err)});
        self.last_error = err;
    }
};

test "catalog restore dispatch recovers after a failed wake, suspension and incarnation change" {
    const Api = struct {
        dispatch: Dispatch = .{},
        token: Token,
        fail: bool = true,
        prepared: usize = 0,
        renewed: usize = 0,
        dispatched: usize = 0,

        pub fn prepareRestoreLeadership(self: *@This(), generation: u64) !void {
            try std.testing.expect(self.dispatch.current(generation));
            try std.testing.expect(!self.dispatch.available());
            if (self.fail) return error.NotLeader;
            self.prepared += 1;
        }

        fn admit(self: *@This()) !bool {
            try self.dispatch.prepare(self, self.token);
            return self.dispatch.readyFor(self.token);
        }

        pub fn scheduleSessionMaintenance(self: *@This()) !void {
            self.renewed += 1;
        }

        pub fn pollRestoreJobsOnce(self: *@This()) !void {
            try std.testing.expect(self.dispatch.readyFor(self.token));
            self.dispatched += 1;
        }
    };
    inline for (.{ .raft, .quepaxa }) |engine| {
        var api: Api = .{ .token = .{ .engine = engine, .group = 13, .node = 1, .generation = 7, .incarnation = @splat(1) } };
        var stop = std.atomic.Value(bool).init(false);
        var poller: Poller = .{};
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expect(!api.dispatch.available());
        try std.testing.expectEqual(0, api.dispatched);
        api.fail = false;
        poller.tick(&api, &stop, Api.admit, .{&api});
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expectEqual(1, api.prepared);
        api.dispatch.suspendWork();
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expectEqual(2, api.prepared);
        const paused = api.token;
        api.token.incarnation = @splat(2);
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expect(!api.dispatch.readyFor(paused));
        try std.testing.expectEqual(3, api.prepared);
        stop.store(true, .release);
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expectEqual(4, api.dispatched);
        try std.testing.expectEqual(5, api.renewed);
    }
}
