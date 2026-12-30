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

//! One owner per table. The owner captures the index readers, schema and
//! document transaction together under its apply fence. Each request keeps
//! that tuple alive until projection and policy validation finish. Slots and
//! retained bytes are both bounded. No provider I/O runs under the mutex.
const std = @import("std");
const Io = std.Io;

pub const Revision = struct {
    read_revision: u64,
    target_revision: u64,
    caught_up: bool,
};

pub const Requirement = union(enum) {
    published,
    at_least: u64,
    // A handle supplied by a validated retained-snapshot owner. This is
    // never accepted directly from an untrusted client.
    snapshot: u64,
};

pub fn PublishedViews(comptime View: type, comptime capacity: usize) type {
    if (capacity < 2) @compileError("publication requires a spare slot");
    return struct {
        const Self = @This();
        const Entry = struct {
            view: View,
            revision: u64,
            serial: u64,
            publication_epoch: u64,
            bytes: usize,
            readers: usize = 0,
        };
        io: Io,
        budget: usize,
        mutex: Io.Mutex = .init,
        changed: Io.Condition = .init,
        slots: [capacity]?Entry = @splat(null),
        current: ?usize = null,
        target: u64 = 0,
        used: usize = 0,
        peak: usize = 0,
        // Last backend sample. It excludes the text segments charged below.
        pressure: Pressure = .{},

        pending: usize = 0,
        epoch: u64 = 0,
        serial: u64 = 0,
        closed: bool = false,

        pub const Pressure = struct {
            pinned_pages: usize = 0,
            obsolete_files: usize = 0,
            compaction_blocked: bool = false,
        };

        pub fn updatePressure(self: *Self, pressure: Pressure) void {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.pressure = pressure;
        }

        fn remaining(self: *Self) usize {
            if (self.pressure.compaction_blocked) return 0;
            return self.budget -| self.used -| self.pressure.pinned_pages -| self.pressure.obsolete_files;
        }

        pub const Lease = struct {
            owner: *Self,
            slot: usize,
            epoch: u64,
            serial: u64,
            observation: Revision,
            pub fn view(self: Lease) *const View {
                return &self.owner.slots[self.slot].?.view;
            }
            // A policy change or quarantine invalidates even an older reader.
            // Normal publication never does. The caller must still authorize
            // the principal against current provider policy before delivery.
            pub fn validate(self: Lease) !void {
                const owner = self.owner;
                owner.mutex.lockUncancelable(owner.io);
                defer owner.mutex.unlock(owner.io);
                if (owner.closed or owner.epoch != self.epoch) return error.PublishedViewInvalidated;
            }
            pub fn release(self: *Lease) void {
                const owner = self.owner;
                owner.mutex.lockUncancelable(owner.io);
                const slot = self.slot;
                const entry = &owner.slots[slot].?;
                std.debug.assert(entry.readers > 0 and entry.serial == self.serial);
                entry.readers -= 1;
                owner.retireAndUnlock(slot);
                self.* = undefined;
            }
        };

        // A retired slot remains charged until its resources actually close.
        fn retireAndUnlock(self: *Self, index: usize) void {
            const slot = &self.slots[index].?;
            if (self.current == index or slot.readers != 0) {
                self.mutex.unlock(self.io);
                return;
            }
            const charge = slot.bytes;
            // Mark as unreachable while deinit runs.
            slot.serial = 0;
            self.mutex.unlock(self.io);
            slot.view.deinit();
            self.mutex.lockUncancelable(self.io);
            self.used -= charge;
            self.slots[index] = null;
            self.changed.broadcast(self.io);
            self.mutex.unlock(self.io);
        }

        pub fn advance(self: *Self, target: u64) void {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.target = @max(self.target, target);
        }

        pub fn publicationEpoch(self: *Self) u64 {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            return self.epoch;
        }

        // Ownership moves only on success. A failed build never removes a
        // valid earlier generation. Every participating reader must attest the
        // same logical revision, including indexes unchanged by this write.
        pub fn publish(self: *Self, epoch: u64, revision: u64, view: View, bytes: usize) !void {
            var reservation = try self.reserve(epoch, bytes);
            defer reservation.cancel();
            try reservation.commit(revision, view);
        }

        // Reserve the complete upper bound before capturing a primary transaction.
        // In-flight replay must not create an uncharged queue of pinned snapshots.
        pub fn reserve(self: *Self, epoch: u64, bytes: usize) !Reservation {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.closed or self.epoch != epoch) return error.PublishedViewInvalidated;
            if (bytes == 0 or bytes > self.remaining()) return error.RetentionBudgetExceeded;
            var free: usize = 0;
            for (&self.slots) |*slot| if (slot.* == null) {
                free += 1;
            };
            if (free <= self.pending) return error.RetentionBudgetExceeded;
            self.pending += 1;
            self.used += bytes;
            self.peak = @max(self.peak, self.used);
            return .{ .owner = self, .epoch = epoch, .bytes = bytes };
        }
        pub const Reservation = struct {
            owner: *Self,
            epoch: u64,
            bytes: usize,
            pub fn cancel(r: *Reservation) void {
                if (r.bytes == 0) return;
                const self = r.owner;
                self.mutex.lockUncancelable(self.io);
                self.pending -= 1;
                self.used -= r.bytes;
                r.bytes = 0;
                self.changed.broadcast(self.io);
                self.mutex.unlock(self.io);
            }
            pub fn commit(r: *Reservation, revision: u64, view: View) !void {
                const self = r.owner;
                const epoch = r.epoch;
                const bytes = if (@hasDecl(View, "retainedBytes")) @max(r.bytes, view.retainedBytes()) else r.bytes;
                if (r.bytes == 0) return error.PublishedViewInvalidated;
                if (!view.compatible(revision)) return error.IncompatibleReadRevision;
                self.mutex.lockUncancelable(self.io);
                errdefer self.mutex.unlock(self.io);
                if (self.closed or self.epoch != epoch) return error.PublishedViewInvalidated;
                if (self.current) |i| if (revision < self.slots[i].?.revision) return error.StalePublication;
                const next = for (&self.slots, 0..) |*slot, i| {
                    if (slot.* == null) break i;
                } else return error.RetentionBudgetExceeded;
                // A failed resize leaves the reservation owned by the producer.
                if (self.pressure.compaction_blocked or bytes - r.bytes > self.remaining() or
                    self.used > self.budget -| self.pressure.pinned_pages -| self.pressure.obsolete_files)
                    return error.RetentionBudgetExceeded;
                self.serial = try std.math.add(u64, self.serial, 1);
                self.used += bytes - r.bytes;
                self.peak = @max(self.peak, self.used);
                self.pending -= 1;
                r.bytes = 0;
                self.target = @max(self.target, revision);
                self.slots[next] = .{ .view = view, .revision = revision, .serial = self.serial, .publication_epoch = epoch, .bytes = bytes };
                const old = self.current;
                self.current = next;
                self.changed.broadcast(self.io);
                if (old) |i| self.retireAndUnlock(i) else self.mutex.unlock(self.io);
            }
        };

        pub fn acquire(self: *Self, requirement: Requirement, timeout: Io.Timeout) !Lease {
            const deadline = timeout.toDeadline(self.io);
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            const epoch = self.epoch;
            while (true) {
                if (self.closed or self.epoch != epoch) return error.PublishedViewInvalidated;
                const index = switch (requirement) {
                    .snapshot => |id| for (&self.slots, 0..) |*slot, i| {
                        if (id != 0 and slot.* != null and slot.*.?.serial == id and slot.*.?.publication_epoch == epoch) break i;
                    } else return error.SnapshotExpired,
                    else => self.current,
                };
                if (index) |i| {
                    const entry = &self.slots[i].?;
                    if (requirement != .at_least or entry.revision >= requirement.at_least) {
                        entry.readers = try std.math.add(usize, entry.readers, 1);
                        return .{ .owner = self, .slot = i, .epoch = self.epoch, .serial = entry.serial, .observation = .{ .read_revision = entry.revision, .target_revision = self.target, .caught_up = entry.revision == self.target } };
                    }
                }
                if (requirement != .at_least or deadline == .none) return error.IndexRebuilding;
                try self.changed.waitTimeout(self.io, &self.mutex, deadline);
            }
        }

        pub fn invalidate(self: *Self, close: bool) void {
            self.mutex.lockUncancelable(self.io);
            self.closed = self.closed or close;
            self.epoch += 1;
            const previous = self.current;
            self.current = null;
            self.changed.broadcast(self.io);
            if (previous) |i| self.retireAndUnlock(i) else self.mutex.unlock(self.io);
        }
        // The owner must stop admitting requests before draining.
        pub fn drain(self: *Self) void {
            self.invalidate(true);
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            while (self.used != 0) self.changed.waitUncancelable(self.io, &self.mutex);
        }
    };
}

const Fixture = struct {
    postings: u64,
    documents: u64,
    vector: ?u64 = null,
    deleted: bool = false,
    fn compatible(self: Fixture, rev: u64) bool {
        return self.postings == rev and self.documents == rev and (self.vector orelse rev) == rev;
    }
    fn deinit(self: *Fixture) void {
        self.* = undefined;
    }
    fn make(rev: u64) Fixture {
        return .{ .postings = rev, .documents = rev, .deleted = rev % 3 == 0 };
    }
};
const Pool = PublishedViews(Fixture, 4);

test "published view survives replay, replacement, deletion, stalled replay and revocation" {
    var pool: Pool = .{ .io = std.testing.io, .budget = 4 };
    defer pool.drain();
    try std.testing.expectError(error.IndexRebuilding, pool.acquire(.published, .none));
    try pool.publish(0, 1, Fixture.make(1), 1);
    var slow = try pool.acquire(.published, .none);
    defer slow.release();
    const ranked = slow.view().postings;
    pool.advance(5);
    var lagged = try pool.acquire(.published, .none);
    defer lagged.release();
    try std.testing.expectEqual(Revision{ .read_revision = 1, .target_revision = 5, .caught_up = false }, lagged.observation);
    try std.testing.expectError(error.Timeout, pool.acquire(.{ .at_least = 2 }, .{ .duration = .{ .raw = .fromMilliseconds(1), .clock = .awake } }));
    try std.testing.expectError(error.IncompatibleReadRevision, pool.publish(0, 2, .{ .postings = 2, .documents = 2, .vector = 1 }, 1));
    try pool.publish(0, 3, Fixture.make(3), 1);
    var now = try pool.acquire(.{ .at_least = 3 }, .none);
    defer now.release();
    try std.testing.expect(now.view().deleted);
    try std.testing.expect(!slow.view().deleted);
    try std.testing.expectEqual(ranked, slow.view().documents);
    try pool.publish(0, 3, Fixture.make(3), 1);
    try std.testing.expectError(error.RetentionBudgetExceeded, pool.publish(0, 4, Fixture.make(4), 2));
    var retained = try pool.acquire(.{ .snapshot = slow.serial }, .none);
    retained.release();
    pool.invalidate(false);
    try std.testing.expectError(error.PublishedViewInvalidated, slow.validate());
    try std.testing.expectError(error.SnapshotExpired, pool.acquire(.{ .snapshot = slow.serial }, .none));
    try std.testing.expectError(error.PublishedViewInvalidated, pool.publish(0, 5, Fixture.make(5), 1));
    try pool.publish(1, 5, Fixture.make(5), 1);
}

test "concurrent writes between ranking and hydration do not invalidate the published reader" {
    const Writer = struct {
        fn run(pool: *Pool) !void {
            for (2..2002) |rev| {
                pool.advance(rev);
                try pool.publish(0, rev, Fixture.make(rev), 1);
            }
        }
    };
    var pool: Pool = .{ .io = std.testing.io, .budget = 4 };
    defer pool.drain();
    try pool.publish(0, 1, Fixture.make(1), 1);
    var slow = try pool.acquire(.published, .none);
    defer slow.release();
    const ranked = slow.view().postings;
    var writer = try std.testing.io.concurrent(Writer.run, .{&pool});
    defer _ = writer.cancel(std.testing.io) catch {};
    for (0..2000) |_| {
        var reader = try pool.acquire(.published, .none);
        defer reader.release();
        try std.testing.expectEqual(reader.view().postings, reader.view().documents);
        try reader.validate();
    }
    try writer.await(std.testing.io);
    try std.testing.expectEqual(ranked, slow.view().documents);
    var last = try pool.acquire(.{ .at_least = 2001 }, .none);
    defer last.release();
    try std.testing.expect(last.observation.caught_up);
    try std.testing.expectEqual(@as(usize, 2), pool.used);
}

test "published view survives pending replay and reserves space before capture and releases on rejection" {
    var pool: Pool = .{ .io = std.testing.io, .budget = 3 };
    defer pool.drain();
    try pool.publish(0, 1, Fixture.make(1), 1);
    pool.updatePressure(.{ .pinned_pages = 1, .obsolete_files = 1 });
    try std.testing.expectError(error.RetentionBudgetExceeded, pool.reserve(0, 1));
    pool.updatePressure(.{});
    var pending = try pool.reserve(0, 2);
    defer pending.cancel();
    try std.testing.expectError(error.RetentionBudgetExceeded, pool.reserve(0, 1));
    try std.testing.expectError(error.IncompatibleReadRevision, pending.commit(2, Fixture.make(1)));
    pool.invalidate(false);
    try std.testing.expectError(error.PublishedViewInvalidated, pending.commit(2, Fixture.make(2)));
    pending.cancel();
    try pool.publish(1, 3, Fixture.make(3), 3);
}
