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

//! The data process has one Raft progress driver. Private range hosts can
//! appear, swap checkpoint owners, or retire independently of that driver.
//! Register a stable callback before exposing a host and lend the relay the
//! driver only until its progress lease ends.
const std = @import("std");
const raft = @import("runtime_root.zig").raft;

pub const Relay = struct {
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    driver: ?raft.ProgressWake = null,

    pub fn attach(self: *Relay, host: *raft.Host) !void {
        try host.registerProgressWake(.{ .ptr = self, .notify_fn = notify });
    }

    pub fn acquire(self: *Relay, driver: raft.ProgressWake) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.driver != null) return error.RaftProgressAlreadyOwned;
        self.driver = driver;
        // Account for work that arrived before the driver started.
        driver.notify();
    }

    pub fn release(self: *Relay) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.driver = null;
    }

    // A host can call us with the inbound lock held, including from a WAL
    // completion. Never take the range lock here. Hold only this relay's
    // lock through notification so release also joins any in-flight callback.
    fn notify(ptr: *anyopaque) void {
        const self: *Relay = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.driver) |driver| driver.notify();
    }
};

test "managed point progress follows checkpoint replacement and driver ownership" {
    const Observer = struct {
        calls: usize = 0,
        fn add(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
        }
        fn wake(self: *@This()) raft.ProgressWake {
            return .{ .ptr = self, .notify_fn = add };
        }
    };
    var first: Observer = .{};
    var second: Observer = .{};
    var relay: Relay = .{ .io = std.testing.io };
    var original = raft.Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{ .io = std.testing.io });
    defer original.deinit();
    var replacement = raft.Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{ .io = std.testing.io });
    defer replacement.deinit();
    try relay.attach(&original);
    const prior = original.runtime_host.persistence_wake.?;
    prior.notify(prior.ptr);
    try relay.acquire(first.wake());
    try std.testing.expectError(error.RaftProgressAlreadyOwned, relay.acquire(second.wake()));
    prior.notify(prior.ptr);
    try std.testing.expectEqual(2, first.calls);

    try relay.attach(&replacement);
    const incoming = replacement.runtime_host.persistence_wake.?;
    original.releaseProgressWake();
    prior.notify(prior.ptr);
    incoming.notify(incoming.ptr);
    try std.testing.expectEqual(3, first.calls);
    relay.release();
    incoming.notify(incoming.ptr);
    try std.testing.expectEqual(3, first.calls);

    try relay.acquire(second.wake());
    defer relay.release();
    incoming.notify(incoming.ptr);
    replacement.releaseProgressWake();
    incoming.notify(incoming.ptr);
    try std.testing.expectEqual(2, second.calls);
    try std.testing.expectEqual(3, first.calls);
}
