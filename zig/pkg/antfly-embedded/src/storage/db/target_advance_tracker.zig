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
pub const Debt = struct {
    config_hash: u64,
    generation: u64,
    generated_range_surplus: bool = false,
    // A split can invalidate physical membership with no new replay edge.
    // Distinguish this hint from a stuck worker and its timeout clock.
    range_cut: bool = false,
    // Two successive splits can narrow the same physical generation. A
    // consumer may finish an older observation after the second handoff.
    cut_serial: u64 = 0,

    pub fn matches(self: Debt, identity: Debt) bool {
        return self.config_hash == identity.config_hash and self.generation == identity.generation and
            (!identity.generated_range_surplus or self.generated_range_surplus);
    }
};
pub const StuckRecord = struct { first_stuck_ns: u64, indexed: u64, expected: u64 };
pub const Snapshot = struct {
    index_name: []u8,
    record: StuckRecord,
    pub fn deinit(self: *Snapshot, alloc: std.mem.Allocator) void {
        alloc.free(self.index_name);
        self.* = undefined;
    }
};
/// Volatile handoff and diagnostics. Durable counters, generation validation,
/// rebuild intents and publication authority remain with local storage.
pub const Tracker = struct {
    mutex: std.atomic.Mutex = .unlocked,
    pending: std.StringHashMapUnmanaged(Debt) = .empty,
    last_cut: u64 = 0,
    stuck: std.StringHashMapUnmanaged(StuckRecord) = .empty,
    warning_last_ns: std.StringHashMapUnmanaged(u64) = .empty,
    fn lock(self: *Tracker) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }
    pub fn deinit(self: *Tracker, alloc: std.mem.Allocator) void {
        inline for (.{ &self.pending, &self.stuck, &self.warning_last_ns }) |map| {
            var keys = map.keyIterator();
            while (keys.next()) |key| alloc.free(@constCast(key.*));
            map.deinit(alloc);
        }
        self.* = .{};
    }
    pub fn shouldLog(self: *Tracker, index_name: []const u8, now_ns: u64, cooldown_ns: u64) bool {
        self.lock();
        defer self.mutex.unlock();
        if (cooldown_ns == 0) return true;
        const last_ns = self.warning_last_ns.get(index_name) orelse return true;
        return now_ns -| last_ns >= cooldown_ns;
    }
    pub fn noteLogged(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8, now_ns: u64) !void {
        self.lock();
        defer self.mutex.unlock();
        const gop = try self.warning_last_ns.getOrPut(alloc, index_name);
        if (!gop.found_existing) {
            errdefer _ = self.warning_last_ns.remove(index_name);
            gop.key_ptr.* = try alloc.dupe(u8, index_name);
        }
        gop.value_ptr.* = now_ns;
    }
    pub fn recordDebt(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8, debt: Debt) !void {
        return self.upsertDebt(alloc, index_name, debt, debt.range_cut);
    }
    // An observed surplus in a narrowed projection can be the first proof
    // after a generation change. It survives an older target clearing the
    // worker timer. Repeated observations must preserve the owner's serial.
    pub fn recordReplayDebt(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8, debt: Debt) !void {
        return self.upsertDebt(alloc, index_name, debt, debt.generated_range_surplus);
    }
    fn upsertDebt(
        self: *Tracker,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        debt: Debt,
        retain_cut: bool,
    ) !void {
        self.lock();
        defer self.mutex.unlock();
        const gop = try self.pending.getOrPut(alloc, index_name);
        if (!gop.found_existing) {
            errdefer _ = self.pending.remove(index_name);
            gop.key_ptr.* = try alloc.dupe(u8, index_name);
        } else if (gop.value_ptr.config_hash != debt.config_hash or gop.value_ptr.generation != debt.generation) {
            // A name can outlive its projection. Its old replay observations
            // cannot make a replacement generation runnable or time it out.
            if (self.stuck.fetchRemove(index_name)) |old| alloc.free(@constCast(old.key));
        } else if (!debt.range_cut and debt.generated_range_surplus and gop.value_ptr.range_cut) {
            // Observing the same surplus on replay cannot acknowledge the
            // physical cut. An older, already applied target can clear the
            // worker's stuck timer independently of the repair owner.
            return;
        }
        gop.value_ptr.* = debt;
        if (retain_cut) {
            gop.value_ptr.range_cut = true;
            self.last_cut +%= 1;
            gop.value_ptr.cut_serial = self.last_cut;
        }
    }
    pub fn observeDebt(self: *Tracker, index_name: []const u8) ?Debt {
        self.lock();
        defer self.mutex.unlock();
        return self.pending.get(index_name);
    }
    pub fn debtPending(
        self: *Tracker,
        index_name: []const u8,
        identity: Debt,
    ) bool {
        const debt = self.observeDebt(index_name) orelse return false;
        return debt.matches(identity);
    }
    /// Wake the existing repair owner for a replay mismatch or a range cut.
    /// The owner revalidates generation, ownership and coverage before acting.
    pub fn generatedRangeSurplusPending(self: *Tracker) bool {
        self.lock();
        defer self.mutex.unlock();
        var entries = self.pending.iterator();
        while (entries.next()) |item| {
            if (self.generatedRangeSurplusLocked(item.key_ptr.*, item.value_ptr.*)) return true;
        }
        return false;
    }
    fn generatedRangeSurplusLocked(self: *Tracker, index_name: []const u8, debt: Debt) bool {
        if (!debt.generated_range_surplus) return false;
        if (debt.range_cut) return true;
        const record = self.stuck.get(index_name) orelse return false;
        return record.indexed > record.expected;
    }
    /// Capture before sampling the live projection. Status probes never
    /// discard debt, including probes using an older generation.
    pub fn generatedRangeSurplusForRepair(self: *Tracker, index_name: []const u8) ?Debt {
        self.lock();
        defer self.mutex.unlock();
        const debt = self.pending.get(index_name) orelse return null;
        return if (self.generatedRangeSurplusLocked(index_name, debt)) debt else null;
    }
    /// A completed owner step can retire only the handoff it inspected.
    /// Keep the independent replay timeout until the worker proves progress.
    pub fn clearObservedDebt(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8, observed: ?Debt) void {
        const seen = observed orelse return;
        self.lock();
        defer self.mutex.unlock();
        _ = self.removeObservedLocked(alloc, index_name, seen);
    }
    fn removeObservedLocked(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8, observed: Debt) bool {
        const current = self.pending.get(index_name) orelse return false;
        if (!std.meta.eql(current, observed)) return false;
        const entry = self.pending.fetchRemove(index_name).?;
        alloc.free(@constCast(entry.key));
        return true;
    }
    pub fn discardObsoleteRangeSurplus(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8, observed: Debt) void {
        self.lock();
        defer self.mutex.unlock();
        if (!observed.generated_range_surplus or !self.removeObservedLocked(alloc, index_name, observed)) return;
        if (self.stuck.fetchRemove(index_name)) |old| alloc.free(@constCast(old.key));
    }
    pub fn clearDebt(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8) void {
        self.lock();
        defer self.mutex.unlock();
        const entry = self.pending.fetchRemove(index_name) orelse return;
        alloc.free(@constCast(entry.key));
    }
    pub fn noteStuck(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8, now_ns: u64, indexed: u64, expected: u64) !void {
        self.lock();
        defer self.mutex.unlock();
        const gop = try self.stuck.getOrPut(alloc, index_name);
        if (!gop.found_existing) {
            errdefer _ = self.stuck.remove(index_name);
            gop.key_ptr.* = try alloc.dupe(u8, index_name);
            gop.value_ptr.* = .{ .first_stuck_ns = now_ns, .indexed = indexed, .expected = expected };
            return;
        }
        gop.value_ptr.indexed = indexed;
        gop.value_ptr.expected = expected;
    }
    pub fn clearStuck(self: *Tracker, alloc: std.mem.Allocator, index_name: []const u8) void {
        self.lock();
        defer self.mutex.unlock();
        const entry = self.stuck.fetchRemove(index_name) orelse return;
        alloc.free(@constCast(entry.key));
    }
    pub fn oldestStuck(self: *Tracker, alloc: std.mem.Allocator, timeout_ns: u64, now_ns: u64) !?Snapshot {
        self.lock();
        defer self.mutex.unlock();
        var it = self.stuck.iterator();
        while (it.next()) |stuck_entry| {
            const stuck_ns = now_ns -| stuck_entry.value_ptr.first_stuck_ns;
            if (stuck_ns < timeout_ns) continue;
            return .{
                .index_name = try alloc.dupe(u8, stuck_entry.key_ptr.*),
                .record = stuck_entry.value_ptr.*,
            };
        }
        return null;
    }
};

test "target tracker preserves the split wake across replay and an older applied target" {
    const a = std.testing.allocator;
    var tracker: Tracker = .{};
    defer tracker.deinit(a);
    const replay: Debt = .{ .config_hash = 11, .generation = 7, .generated_range_surplus = true };
    var cut = replay;
    cut.range_cut = true;
    try tracker.recordDebt(a, "idx", cut);
    try tracker.recordDebt(a, "idx", replay);
    // The owner can inspect between the replay handoff and its diagnostic.
    try std.testing.expect(tracker.generatedRangeSurplusPending());
    try tracker.noteStuck(a, "idx", 10, 2, 1);
    tracker.clearStuck(a, "idx");
    try std.testing.expect(tracker.generatedRangeSurplusPending());
    try std.testing.expect(tracker.debtPending("idx", replay));

    // The owner revalidates an equal count or persists its repair intent.
    tracker.clearDebt(a, "idx");
    try std.testing.expect(!tracker.generatedRangeSurplusPending());
    try tracker.recordDebt(a, "idx", replay);
    try std.testing.expect(!tracker.generatedRangeSurplusPending());
    try tracker.noteStuck(a, "idx", 20, 2, 1);
    try std.testing.expect(tracker.generatedRangeSurplusPending());
    tracker.clearStuck(a, "idx");
    try std.testing.expect(!tracker.generatedRangeSurplusPending());
}

test "target tracker never transfers a split wake to replacement or deficit work" {
    const a = std.testing.allocator;
    const cut: Debt = .{ .config_hash = 11, .generation = 7, .generated_range_surplus = true, .range_cut = true };
    for ([_]Debt{
        .{ .config_hash = 11, .generation = 8, .generated_range_surplus = true },
        .{ .config_hash = 12, .generation = 7, .generated_range_surplus = true },
        .{ .config_hash = 11, .generation = 7 },
    }) |replacement| {
        var tracker: Tracker = .{};
        defer tracker.deinit(a);
        try tracker.recordDebt(a, "idx", cut);
        try tracker.noteStuck(a, "idx", 10, 2, 1);
        try tracker.recordDebt(a, "idx", replacement);
        try std.testing.expect(!tracker.generatedRangeSurplusPending());
        try std.testing.expect(!tracker.debtPending("idx", cut));
        try std.testing.expect(tracker.debtPending("idx", replacement));
        if (replacement.generated_range_surplus) {
            try tracker.noteStuck(a, "idx", 20, 4, 3);
            try std.testing.expect(tracker.generatedRangeSurplusPending());
            tracker.clearStuck(a, "idx");
            try std.testing.expect(!tracker.generatedRangeSurplusPending());
        }
    }
}

test "target tracker discards only the obsolete split identity seen by the repair owner" {
    const a = std.testing.allocator;
    var tracker: Tracker = .{};
    defer tracker.deinit(a);
    const cut: Debt = .{ .config_hash = 11, .generation = 7, .generated_range_surplus = true, .range_cut = true };
    try tracker.recordDebt(a, "idx", cut);
    const seen = tracker.generatedRangeSurplusForRepair("idx").?;
    var next = cut;
    next.generation += 1;
    try std.testing.expect(!tracker.debtPending("idx", next));
    try std.testing.expect(tracker.generatedRangeSurplusForRepair("other") == null);
    try std.testing.expect(tracker.generatedRangeSurplusPending());
    try tracker.recordDebt(a, "idx", next);
    try tracker.noteStuck(a, "idx", 5, 2, 1);
    tracker.discardObsoleteRangeSurplus(a, "idx", seen);
    try std.testing.expect(tracker.debtPending("idx", next));
    try std.testing.expect(tracker.generatedRangeSurplusPending());
    tracker.discardObsoleteRangeSurplus(a, "idx", tracker.generatedRangeSurplusForRepair("idx").?);
    try std.testing.expect(!tracker.generatedRangeSurplusPending());
    try std.testing.expect((try tracker.oldestStuck(a, 0, 20)) == null);
}

test "target tracker preserves a newer split of the same generation during owner handoff" {
    const a = std.testing.allocator;
    var tracker: Tracker = .{};
    defer tracker.deinit(a);
    const cut: Debt = .{ .config_hash = 11, .generation = 7, .generated_range_surplus = true, .range_cut = true };
    try tracker.recordDebt(a, "idx", cut);
    const first = tracker.generatedRangeSurplusForRepair("idx").?;
    try tracker.recordDebt(a, "idx", cut);
    const second = tracker.generatedRangeSurplusForRepair("idx").?;
    try std.testing.expect(first.cut_serial != second.cut_serial);
    tracker.clearObservedDebt(a, "idx", first);
    tracker.discardObsoleteRangeSurplus(a, "idx", first);
    try std.testing.expect(tracker.generatedRangeSurplusPending());
    // A replay of the same mismatch cannot invalidate the second owner.
    try tracker.recordDebt(a, "idx", .{ .config_hash = 11, .generation = 7, .generated_range_surplus = true });
    tracker.clearObservedDebt(a, "idx", second);
    try std.testing.expect(!tracker.generatedRangeSurplusPending());
}

test "target tracker rolls back every allocation failure and owns snapshots" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var tracker: Tracker = .{};
            defer tracker.deinit(alloc);
            try tracker.recordDebt(alloc, "idx", .{ .config_hash = 11, .generation = 7 });
            try tracker.recordDebt(alloc, "idx", .{ .config_hash = 12, .generation = 8 });
            try std.testing.expect(tracker.debtPending("idx", .{ .config_hash = 12, .generation = 8 }));
            try std.testing.expect(!tracker.debtPending("idx", .{ .config_hash = 11, .generation = 7 }));
            try tracker.noteStuck(alloc, "idx", 10, 3, 9);
            try tracker.noteStuck(alloc, "idx", 20, 5, 9);
            var snapshot = (try tracker.oldestStuck(alloc, 5, 20)).?;
            defer snapshot.deinit(alloc);
            tracker.clearStuck(alloc, "idx");
            try std.testing.expectEqualStrings("idx", snapshot.index_name);
            try std.testing.expectEqual(@as(u64, 10), snapshot.record.first_stuck_ns);
            try std.testing.expectEqual(@as(u64, 5), snapshot.record.indexed);
            try tracker.noteLogged(alloc, "idx", 20);
            try std.testing.expect(!tracker.shouldLog("idx", 21, 10));
            try std.testing.expect(tracker.shouldLog("idx", 30, 10));
            tracker.clearDebt(alloc, "idx");
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}
