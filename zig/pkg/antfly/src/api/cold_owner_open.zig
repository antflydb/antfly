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

pub fn Reservations(comptime Lookup: type) type {
    return struct {
        // Protected by state. The second reservation is for a foreground
        // reader of a different root during startup repair or after primary admission.
        openings: [2]?Opening = @splat(null),

        pub const Opening = struct {
            group: u64,
            path: []const u8,
            background_inspection: bool,
            table_id: u64 = 0,
            lookup: ?*Lookup = null,
        };

        pub fn forGroup(self: *@This(), group: u64) ?*Opening {
            for (&self.openings) |*slot| if (slot.*) |*opened| {
                if (opened.group == group) return opened;
            };
            return null;
        }

        pub fn first(self: *@This()) ?Opening {
            return self.openings[0] orelse self.openings[1];
        }

        /// A closing owner stays registered until its physical teardown finishes.
        /// Subscribing to a peer here would miss the serving owner's release.
        pub fn peerForExistingOwner(self: *@This(), closing: bool) error{StorageKernelOwnerTransitionRequired}!?Opening {
            if (closing) return error.StorageKernelOwnerTransitionRequired;
            return self.first();
        }

        pub fn freeSlot(self: *@This()) *?Opening {
            for (&self.openings) |*slot| if (slot.* == null) return slot;
            unreachable;
        }

        pub fn blocker(self: *@This(), group: u64, path: []const u8, ordinary_reader: bool) ?u64 {
            for (self.openings) |slot| if (slot) |peer| {
                if (peer.group == group or std.mem.eql(u8, peer.path, path) or
                    !ordinary_reader or (!peer.background_inspection and peer.lookup == null)) return peer.group;
            };
            if (self.openings[0] != null and self.openings[1] != null) return self.openings[1].?.group;
            return null;
        }
    };
}

pub const ColdOwnerOpen = struct {
    mutex: std.atomic.Mutex = .unlocked,
    active: [2]?u64 = @splat(null),
    pending_rechecks: usize = 0,
    waiters: std.DoublyLinkedList = .{},

    pub const Waiter = struct {
        node: std.DoublyLinkedList.Node = .{},
        done: std.Io.Event = .unset,
        io: std.Io,
        pending: bool = false,
        group: u64 = 0,
        request_group: ?u64 = null,
        point_read: bool = false,
    };

    pub fn begin(self: *@This(), group: u64) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        std.debug.assert(!self.contains(group));
        for (&self.active) |*slot| if (slot.* == null) {
            slot.* = group;
            return;
        };
        unreachable;
    }

    fn contains(self: *@This(), group: u64) bool {
        for (self.active) |slot| if (slot == group) return true;
        return false;
    }

    pub fn finish(self: *@This(), group: u64) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        for (&self.active) |*slot| if (slot.* == group) {
            slot.* = null;
            self.signalLocked(group, false);
            return;
        };
        unreachable;
    }

    pub fn primaryAvailable(self: *@This(), group: u64) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.signalLocked(group, true);
    }

    fn signalLocked(self: *@This(), group: u64, primary_only: bool) void {
        var next = self.waiters.first;
        while (next) |node| {
            next = node.next;
            const waiter: *Waiter = @fieldParentPtr("node", node);
            const disjoint = if (waiter.request_group) |requested| requested != waiter.group else false;
            if (primary_only) {
                if (waiter.group != group or (!waiter.point_read and !disjoint)) continue;
            } else if (waiter.group != group and !disjoint) continue;
            // A disjoint request may enter when its blocker publishes the
            // primary or either reservation finishes. Admission rechecks all
            // root, descriptor and capacity fences before using the slot.
            self.waiters.remove(node);
            waiter.done.set(waiter.io);
        }
    }

    pub fn subscribe(self: *@This(), waiter: *Waiter, group: u64) bool {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (!self.contains(group)) return false;
        // A different foreground query may already be opening another
        // owner. Keep one admission claim while joining its completion.
        if (!waiter.pending) self.pending_rechecks += 1;
        waiter.group = group;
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
        gate.primaryAvailable(7);
        for (waiters[0..width]) |*waiter| {
            try std.testing.expectEqual(waiter.point_read, waiter.done.isSet());
        }
        // A cancelled reader can withdraw while the remaining dense reads
        // still need the index. Finishing must never revisit its event.
        const cancelled = &waiters[width - 1];
        gate.unsubscribe(cancelled);
        gate.finish(7);
        for (waiters[0 .. width - 1]) |*waiter| {
            try std.testing.expect(waiter.done.isSet());
            gate.unsubscribe(waiter);
        }
        try std.testing.expectEqual(cancelled.point_read, cancelled.done.isSet());
        try std.testing.expect(!gate.hasPendingRechecks());
    }
}

test "completing an unrelated foreground open leaves recovering readers parked" {
    var gate: ColdOwnerOpen = .{};
    gate.begin(17);
    gate.begin(23);
    var recovery: ColdOwnerOpen.Waiter = .{ .io = std.testing.io, .point_read = true };
    var foreground: ColdOwnerOpen.Waiter = .{ .io = std.testing.io };
    try std.testing.expect(gate.subscribe(&recovery, 17));
    try std.testing.expect(gate.subscribe(&foreground, 23));
    gate.primaryAvailable(23);
    try std.testing.expect(!recovery.done.isSet());
    gate.finish(23);
    try std.testing.expect(foreground.done.isSet());
    try std.testing.expect(!recovery.done.isSet());
    gate.unsubscribe(&foreground);
    gate.finish(17);
    try std.testing.expect(recovery.done.isSet());
    gate.unsubscribe(&recovery);
    try std.testing.expect(!gate.hasPendingRechecks());
}

test "unrelated cold reads have one reserved slot during background inspection" {
    var slots: Reservations(void) = .{};
    const bg = slots.freeSlot();
    bg.* = .{ .group = 9, .path = "replacement", .background_inspection = true };
    try std.testing.expectEqual(@as(?u64, null), slots.blocker(1, "serving", true));
    try std.testing.expectEqual(@as(?u64, 9), slots.blocker(9, "new-name", true));
    try std.testing.expectEqual(@as(?u64, 9), slots.blocker(1, "replacement", true));
    try std.testing.expectEqual(@as(?u64, 9), slots.blocker(1, "serving", false));
    const fg = slots.freeSlot();
    fg.* = .{ .group = 1, .path = "serving", .background_inspection = false };
    try std.testing.expectEqual(@as(?u64, 1), slots.blocker(3, "third", true));
    bg.* = null;
    try std.testing.expectEqual(@as(?u64, 1), slots.blocker(3, "third", true));
    fg.* = null;
    try std.testing.expect(slots.first() == null);
}

test "a published primary admits one disjoint reader while dense recovery is pending" {
    var slots: Reservations(u8) = .{};
    var primary: u8 = 1;
    const first = slots.freeSlot();
    first.* = .{ .group = 2, .path = "old", .background_inspection = false };
    try std.testing.expectEqual(@as(?u64, 2), slots.blocker(4, "new", true));
    first.*.?.lookup = &primary;
    try std.testing.expectEqual(@as(?u64, null), slots.blocker(4, "new", true));
    try std.testing.expectEqual(@as(?u64, 2), slots.blocker(2, "new", true));
    try std.testing.expectEqual(@as(?u64, 2), slots.blocker(4, "old", true));
    try std.testing.expectEqual(@as(?u64, 2), slots.blocker(4, "new", false));
    const second = slots.freeSlot();
    second.* = .{ .group = 4, .path = "new", .background_inspection = false, .lookup = &primary };
    try std.testing.expectEqual(@as(?u64, 4), slots.blocker(6, "third", true));
    second.* = null;
    first.*.?.lookup = null;
    try std.testing.expectEqual(@as(?u64, 2), slots.blocker(4, "new", true));
}

test "closing serving owner retries teardown while an unrelated open stays paused" {
    var slots: Reservations(void) = .{};
    slots.freeSlot().* = .{ .group = 9, .path = "replacement", .background_inspection = true };
    for (0..8) |_| try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, slots.peerForExistingOwner(true));
    try std.testing.expectEqual(@as(u64, 9), (try slots.peerForExistingOwner(false)).?.group);
    // With teardown complete the serving root can use its foreground reservation.
    try std.testing.expectEqual(@as(?u64, null), slots.blocker(1, "serving", true));
    try std.testing.expectEqual(@as(?u64, 9), slots.blocker(1, "replacement", true));
}

test "cold serving wave completes while unrelated replacement open stays paused" {
    for ([_]usize{ 1, 8 }) |width| {
        const replacement = 9;
        const serving = 1;
        var slots: Reservations(void) = .{};
        var gate: ColdOwnerOpen = .{};
        slots.freeSlot().* = .{ .group = replacement, .path = "replacement", .background_inspection = true };
        gate.begin(replacement);

        // Hold replacement open for the entire wave. A global owner gate
        // would park even the first serving request until replacement finished.
        try std.testing.expectEqual(@as(?u64, null), slots.blocker(serving, "serving", true));
        const serving_slot = slots.freeSlot();
        serving_slot.* = .{ .group = serving, .path = "serving", .background_inspection = false };
        gate.begin(serving);
        var waiters: [7]ColdOwnerOpen.Waiter = undefined;
        for (waiters[0 .. width - 1]) |*waiter| {
            waiter.* = .{ .io = std.testing.io };
            const blocker = slots.blocker(serving, "serving", true);
            try std.testing.expectEqual(@as(?u64, serving), blocker);
            try std.testing.expect(gate.subscribe(waiter, blocker.?));
        }
        gate.primaryAvailable(serving);
        for (waiters[0 .. width - 1]) |*waiter| try std.testing.expect(!waiter.done.isSet());
        serving_slot.* = null;
        gate.finish(serving);
        for (waiters[0 .. width - 1]) |*waiter| {
            try std.testing.expect(waiter.done.isSet());
            gate.unsubscribe(waiter);
        }
        try std.testing.expect(!gate.hasPendingRechecks());
        try std.testing.expect(gate.contains(replacement));
        gate.finish(replacement);
    }
}

test "disjoint readers recheck admission when primary readiness or either slot allows entry" {
    var gate: ColdOwnerOpen = .{};
    gate.begin(7);
    var same: ColdOwnerOpen.Waiter = .{ .io = std.testing.io, .request_group = 7 };
    var other: ColdOwnerOpen.Waiter = .{ .io = std.testing.io, .request_group = 9 };
    try std.testing.expect(gate.subscribe(&same, 7));
    try std.testing.expect(gate.subscribe(&other, 7));
    gate.primaryAvailable(7);
    try std.testing.expect(!same.done.isSet());
    try std.testing.expect(other.done.isSet());
    gate.unsubscribe(&other);

    // Both reservations held a primary when the request hit the slot limit.
    // It subscribed to 8, but the earlier slot can free first.
    gate.begin(8);
    try std.testing.expect(gate.subscribe(&other, 8));
    gate.finish(7);
    try std.testing.expect(same.done.isSet());
    try std.testing.expect(other.done.isSet());
    gate.unsubscribe(&same);
    gate.unsubscribe(&other);
    gate.finish(8);
    try std.testing.expect(!gate.hasPendingRechecks());
}
