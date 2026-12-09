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

/// A listener admits SQL work independently of the number of connected clients.
/// Each waiting session owns its queue node and event until acquire returns.
pub const Pool = struct {
    capacity: u16,
    max_waiters: u16,
    wait_timeout_ms: u32,
    max_waiters_per_principal: ?u16 = null,
    mutex: std.Io.Mutex = .init,
    queue: std.DoublyLinkedList = .{},
    used: u16 = 0,
    waiting: u16 = 0,
    draining: bool = false,
    open_transactions: u16 = 0,
    rejected: u64 = 0,
    principal_rejected: u64 = 0,
    timed_out: u64 = 0,
    waits: u64 = 0,
    wait_ns: u64 = 0,

    pub const Slot = struct {
        node: std.DoublyLinkedList.Node = .{},
        wake: std.Io.Event = .unset,
        principal: ?[]const u8 = null,
        held: bool = false,
        explicit: bool = false,
    };

    fn takeAvailable(self: *Pool, slot: *Slot) bool {
        if (self.used == self.capacity or self.queue.first != null) return false;
        self.used += 1;
        slot.held = true;
        return true;
    }

    pub fn tryAcquire(self: *Pool, io: std.Io, slot: *Slot) !bool {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (self.draining) return error.AdminShutdown;
        return self.takeAvailable(slot);
    }

    pub fn wait(self: *Pool, io: std.Io, slot: *Slot, canceled: *const std.atomic.Value(bool), deadline: std.Io.Clock.Timestamp) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (self.draining) return error.AdminShutdown;
        if (canceled.load(.acquire)) return error.QueryCanceled;
        if (deadline.raw.nanoseconds <= std.Io.Clock.awake.now(io).nanoseconds) {
            self.timed_out += 1;
            return error.TransactionPoolTimeout;
        }
        if (self.takeAvailable(slot)) return;
        if (self.waiting == self.max_waiters) {
            self.rejected += 1;
            return error.TransactionPoolFull;
        }
        if (self.principalQueueFull(slot)) {
            self.rejected += 1;
            self.principal_rejected += 1;
            return error.TransactionPoolFull;
        }
        const start = std.Io.Clock.awake.now(io);
        self.queue.append(&slot.node);
        self.waiting += 1;
        defer {
            self.wait_ns +|= @intCast(@max(0, std.Io.Clock.awake.now(io).nanoseconds - start.nanoseconds));
            self.waits +|= 1;
            self.queue.remove(&slot.node);
            self.waiting -= 1;
            self.wakeNext(io);
        }
        while (true) {
            if (self.draining) return error.AdminShutdown;
            if (canceled.load(.acquire)) return error.QueryCanceled;
            if (deadline.raw.nanoseconds <= std.Io.Clock.awake.now(io).nanoseconds) {
                self.timed_out += 1;
                return error.TransactionPoolTimeout;
            }
            if (self.queue.first == &slot.node and self.used < self.capacity) {
                self.used += 1;
                slot.held = true;
                return;
            }
            slot.wake.reset();
            self.mutex.unlock(io);
            const result = slot.wake.waitTimeout(io, .{ .deadline = deadline });
            self.mutex.lockUncancelable(io);
            result catch |err| switch (err) {
                error.Timeout => {},
                error.Canceled => return err,
            };
        }
    }

    fn principalQueueFull(self: *Pool, slot: *const Slot) bool {
        const limit = self.max_waiters_per_principal orelse return false;
        if (self.waiting < limit) return false;
        const principal = slot.principal orelse return false;
        var matching: u16 = 0;
        var current = self.queue.first;
        while (current) |node| : (current = node.next) {
            const queued: *Slot = @fieldParentPtr("node", node);
            const queued_principal = queued.principal orelse continue;
            if (!std.mem.eql(u8, principal, queued_principal)) continue;
            matching += 1;
            if (matching == limit) return true;
        }
        return false;
    }

    pub fn beginDrain(self: *Pool, io: std.Io) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.draining = true;
        var next = self.queue.first;
        while (next) |node| : (next = node.next) {
            const slot: *Slot = @fieldParentPtr("node", node);
            slot.wake.set(io);
        }
    }

    fn wakeNext(self: *Pool, io: std.Io) void {
        if (self.used == self.capacity) return;
        const node = self.queue.first orelse return;
        const slot: *Slot = @fieldParentPtr("node", node);
        slot.wake.set(io);
    }

    pub fn interrupt(self: *Pool, io: std.Io, slot: *Slot) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        slot.wake.set(io);
    }

    pub fn observeTransaction(self: *Pool, io: std.Io, slot: *Slot, explicit: bool) void {
        if (slot.explicit == explicit) return;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (explicit) self.open_transactions += 1 else self.open_transactions -= 1;
        slot.explicit = explicit;
    }

    pub fn release(self: *Pool, io: std.Io, slot: *Slot) void {
        if (!slot.held) return;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (slot.explicit) self.open_transactions -= 1;
        slot.explicit = false;
        slot.held = false;
        self.used -= 1;
        self.wakeNext(io);
    }
};
