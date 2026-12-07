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
//! Each source has an independent cancellable task and at most one RPC in flight.
const std = @import("std");

pub fn Follower(comptime Peer: type, comptime Sink: type) type {
    return struct {
        peer: *Peer,
        sink: *Sink,
        idle_ms: u32,
        entry_budget: usize,
        tasks: std.Io.Group = .init,
        started: bool = false,
        failure: std.atomic.Value(u16) = .init(0),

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
            self.tasks.cancel(self.peer.io);
        }

        pub fn check(self: *const @This()) !void {
            const failure = self.failure.load(.acquire);
            if (failure != 0) return @errorFromInt(failure);
        }

        fn drive(self: *@This(), voter: usize) void {
            while (self.failure.load(.acquire) == 0) {
                std.Io.checkCancel(self.peer.io) catch return;
                const status = self.peer.followOnce(voter, self.sink, self.entry_budget) catch |err| {
                    if (err != error.Canceled) _ = self.failure.cmpxchgStrong(0, @intFromError(err), .release, .monotonic);
                    return;
                };
                switch (status) {
                    .sealed => return,
                    .more => continue,
                    .idle, .unavailable => self.peer.io.sleep(.fromMilliseconds(self.idle_ms), .awake) catch return,
                }
            }
        }
    };
}
