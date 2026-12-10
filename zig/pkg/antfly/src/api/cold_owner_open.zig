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
const lock = @import("antfly_platform").sync.lockYielding;

pub const ColdOwnerOpen = struct {
    mutex: std.atomic.Mutex = .unlocked,
    active_group: ?u64 = null,
    pending_rechecks: usize = 0,
    waiters: std.DoublyLinkedList = .{},

    pub const Waiter = struct {
        node: std.DoublyLinkedList.Node = .{},
        done: std.Io.Event = .unset,
        io: std.Io,
        pending: bool = false,
        point_read: bool = false,
    };

    pub fn begin(self: *@This(), group: u64) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        std.debug.assert(self.active_group == null);
        self.active_group = group;
    }

    pub fn finish(self: *@This()) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.active_group = null;
        self.signalLocked(false);
    }

    pub fn primaryAvailable(self: *@This()) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.signalLocked(true);
    }

    fn signalLocked(self: *@This(), points_only: bool) void {
        var next = self.waiters.first;
        while (next) |node| {
            next = node.next;
            const waiter: *Waiter = @fieldParentPtr("node", node);
            if (points_only and !waiter.point_read) continue;
            self.waiters.remove(node);
            waiter.done.set(waiter.io);
        }
    }

    pub fn subscribe(self: *@This(), waiter: *Waiter, group: u64) bool {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (self.active_group != group) return false;
        // A different foreground query may already be opening another
        // owner. Keep one admission claim while joining its completion.
        if (!waiter.pending) self.pending_rechecks += 1;
        waiter.pending = true;
        waiter.done.reset();
        self.waiters.append(&waiter.node);
        return true;
    }

    pub fn unsubscribe(self: *@This(), waiter: *Waiter) void {
        // Only the query that owns the waiter changes its claim.
        if (!waiter.pending) return;
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (!waiter.done.isSet()) self.waiters.remove(&waiter.node);
        self.pending_rechecks -= 1;
        waiter.pending = false;
    }

    pub fn hasPendingRechecks(self: *@This()) bool {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return self.pending_rechecks != 0;
    }
};

test "a cold owner signals point readers at primary readiness and all readers at completion" {
    for ([_]usize{ 1, 8 }) |width| {
        var gate: ColdOwnerOpen = .{};
        gate.begin(7);
        var waiters: [8]ColdOwnerOpen.Waiter = undefined;
        for (waiters[0..width], 0..) |*waiter, i| {
            waiter.* = .{ .io = std.testing.io, .point_read = i % 2 == 0 };
            try std.testing.expect(!gate.subscribe(waiter, 9));
            try std.testing.expect(gate.subscribe(waiter, 7));
        }
        try std.testing.expectEqual(width, gate.pending_rechecks);
        gate.primaryAvailable();
        for (waiters[0..width]) |*waiter| {
            try std.testing.expectEqual(waiter.point_read, waiter.done.isSet());
        }
        // A cancelled reader can withdraw while the remaining dense reads
        // still need the index. Finishing must never revisit its event.
        const cancelled = &waiters[width - 1];
        gate.unsubscribe(cancelled);
        gate.finish();
        for (waiters[0 .. width - 1]) |*waiter| {
            try std.testing.expect(waiter.done.isSet());
            gate.unsubscribe(waiter);
        }
        try std.testing.expectEqual(cancelled.point_read, cancelled.done.isSet());
        try std.testing.expect(!gate.hasPendingRechecks());
    }
}
