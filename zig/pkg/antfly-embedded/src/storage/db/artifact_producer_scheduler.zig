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

//! Volatile producer scheduling. Durable acceptance and receipts are owned by
//! storage; cursors and clocks select work and never discharge obligations.
const std = @import("std");
const obligations = @import("artifact_producer_obligations.zig");
const publication = @import("artifact_publication.zig");
const retry = @import("artifact_producer_retry.zig");
pub const Scheduler = struct {
    pub const poll_interval_ns = 5 * std.time.ns_per_s;
    pub const quantum_ns = 2 * std.time.ns_per_ms;
    flight: std.atomic.Mutex = .unlocked,
    wake_requested: std.atomic.Value(bool) = .init(false),
    // A receiver may have several pages of local witnesses to verify even
    // when the same sweep was refused permission to publish to the group.
    readiness_requested: std.atomic.Value(bool) = .init(false),
    pending: std.atomic.Value(bool) = .init(false),
    retry_after_ns: std.atomic.Value(u64) = .init(0),
    cursor: ?obligations.WorkCursor = null,
    retry_authority: ?publication.Authority = null,
    producer_retry_after_ns: ?u64 = null,
    retry_round: ?struct { number: u64, more: bool = false } = null,

    // Only the scheduler flight reads or writes these. Interleave a single
    // blocked unit with a normal work page, keeping the durable sweep and
    // retry cursors independent from opportunistic completion work.
    unit_rotation: usize = 0,
    resume_sweep: bool = false,

    pub const Mode = enum { full, readiness };
    pub const UnitTurn = struct {
        rotation: usize,
        candidate: ?obligations.WorkKey = null,

        pub fn deinit(self: *UnitTurn, alloc: std.mem.Allocator) void {
            if (self.candidate) |item| item.deinit(alloc);
            self.candidate = null;
        }

        pub fn capture(self: *UnitTurn, alloc: std.mem.Allocator, authority: publication.Authority, documents: []const []const u8) void {
            std.debug.assert(self.candidate == null);
            if (documents.len == 0) return;
            var index = self.rotation % documents.len;
            for (documents) |_| {
                const document = documents[index];
                // Skip large keys without pinning the rotation on one of
                // them. This optional hint must never block ordinary work.
                if (document.len <= 64 * 1024) {
                    self.candidate = obligations.WorkKey.init(alloc, authority, document) catch return;
                    return;
                }
                index = if (index + 1 == documents.len) 0 else index + 1;
            }
        }
    };

    pub fn beginUnitTurn(self: *const Scheduler) ?UnitTurn {
        if (self.resume_sweep or self.cursor == null) return null;
        return .{ .rotation = self.unit_rotation };
    }

    pub fn selectUnit(self: *Scheduler, txn: anytype, authority: publication.Authority, state: obligations.State, turn: UnitTurn) !?[]const u8 {
        const candidate = turn.candidate orelse return null;
        self.unit_rotation +%= 1;
        const cursor = self.cursor orelse return null;
        if (!std.meta.eql(cursor.authority, authority) or !std.meta.eql(candidate.authority, authority)) return null;
        if (std.mem.eql(u8, cursor.document, candidate.document())) return null;
        const item = (try candidate.lookup(txn, state)) orelse return null;
        if (!item.dispatch_complete) return null;
        // Even a refusal or a still-unavailable dependency must yield the
        // next turn to the ordinary sweep. No receipt is inferred here.
        self.resume_sweep = true;
        return item.document;
    }

    pub const Port = struct {
        ptr: *anyopaque,
        now: *const fn (*anyopaque) u64,
        page: *const fn (*anyopaque, Mode) anyerror!bool,
    };
    pub fn advance(self: *Scheduler, port: Port) !bool {
        if (!self.wake_requested.load(.acquire) and !self.readiness_requested.load(.acquire) and
            port.now(port.ptr) < self.retry_after_ns.load(.acquire)) return false;
        return self.advanceAfterCadenceCheck(port);
    }
    fn advanceAfterCadenceCheck(self: *Scheduler, port: Port) !bool {
        if (!self.flight.tryLock()) return false;
        defer self.flight.unlock();
        // A prior flight may have installed backoff after the optimistic check
        // but before this caller acquired admission.
        const readiness = self.readiness_requested.swap(false, .acq_rel);
        if (!self.wake_requested.swap(false, .acq_rel) and port.now(port.ptr) < self.retry_after_ns.load(.acquire)) {
            if (!readiness) return false;
            // Local verification shares the flight guard and scratch budget,
            // but must not reset the producer cursor, retry round or deadline.
            const progressed = try port.page(port.ptr, .readiness);
            // The entry swap consumed only the request that started this page.
            // A new witness may have arrived after the page took its snapshot.
            if (progressed) self.resumeReadiness();
            return progressed;
        }
        errdefer {
            self.pending.store(false, .release);
            self.retry_after_ns.store(port.now(port.ptr) +| poll_interval_ns, .release);
        }
        self.pending.store(false, .release);
        self.retry_after_ns.store(port.now(port.ptr) +| poll_interval_ns, .release);
        return port.page(port.ptr, .full);
    }
    pub fn resumeReadiness(self: *Scheduler) void {
        self.readiness_requested.store(true, .release);
    }
    /// Fighting a concurrent apply for the local writer is not an exhausted
    /// sweep. Try the same work on the next active maintenance tick. A local
    /// page running during publication backoff cannot wake the publisher.
    pub fn interruptedReadiness(self: *Scheduler, mode: Mode) void {
        switch (mode) {
            .full => self.wake(),
            .readiness => self.resumeReadiness(),
        }
    }
    /// An accepted completion prefix makes the next one discoverable now.
    /// Readiness backoff exists for sweeps that cannot progress; it must not
    /// hold a document's progressing completion behind unrelated pending work.
    pub fn wake(self: *Scheduler) void {
        self.wake_requested.store(true, .release);
    }
    pub fn active(self: *const Scheduler, now_ns: u64) bool {
        return self.wake_requested.load(.acquire) or self.readiness_requested.load(.acquire) or
            (self.pending.load(.acquire) and now_ns >= self.retry_after_ns.load(.acquire));
    }
    pub fn deinit(self: *Scheduler, alloc: std.mem.Allocator) void {
        std.debug.assert(@atomicLoad(std.atomic.Mutex, &self.flight, .acquire) == .unlocked);
        self.clearCursor(alloc);
    }
    fn clearCursor(self: *Scheduler, alloc: std.mem.Allocator) void {
        if (self.cursor) |cursor| alloc.free(cursor.document);
        self.cursor = null;
        // Yield until the ordinary cursor advances, reaches the end or
        // is invalidated. Starting a page can still lose the writer race.
        self.resume_sweep = false;
    }
    pub fn cursorForAuthority(self: *Scheduler, alloc: std.mem.Allocator, authority: publication.Authority) ?obligations.WorkCursor {
        if (self.cursor) |cursor| if (!std.meta.eql(cursor.authority, authority)) self.clearCursor(alloc);
        return self.cursor;
    }
    pub fn observeAuthority(self: *Scheduler, authority: publication.Authority) void {
        // A completed sweep drops retry_round but retains its deadline.
        // A newly activated catalog must load its own durable retry clock.
        if (self.retry_authority) |previous| if (!std.meta.eql(previous, authority)) {
            self.retry_round = null;
            self.producer_retry_after_ns = null;
        };
        self.retry_authority = authority;
    }
    pub fn setRetryDelay(self: *Scheduler, now_ns: u64, delay_ns: u64) void {
        if (self.producer_retry_after_ns == null) self.producer_retry_after_ns = now_ns +| delay_ns;
    }
    pub fn needsRetryRound(self: *const Scheduler, now_ns: u64, has_work: bool, has_templates: bool) bool {
        return self.retry_round == null and has_work and has_templates and now_ns >= (self.producer_retry_after_ns orelse std.math.maxInt(u64));
    }
    pub fn needsRetryDelay(self: *const Scheduler) bool {
        return self.producer_retry_after_ns == null;
    }
    pub const RetryPage = struct { number: u64, first_template: u32 };
    /// Initial dispatch can finish after the sweep passed this document.
    /// Once replay consumed that dispatch, let the document join the durable
    /// round exactly once. This also resumes interrupted pages after restart.
    /// stageRetry checks the round and work revision in the append transaction.
    pub fn retryPage(self: *const Scheduler, item: obligations.WorkPage.Item, durable_round: ?u64, replayed: u64) ?RetryPage {
        if (!item.dispatch_complete) return null;
        const number = if (self.retry_round) |round| round.number else blk: {
            if (replayed < item.dispatch_sequence) return null;
            break :blk durable_round orelse return null;
        };
        if (item.retry_round == number and item.retry_next_template == 0) return null;
        return .{ .number = number, .first_template = if (item.retry_round == number) item.retry_next_template else 0 };
    }
    pub fn noteRetryProgress(self: *Scheduler, complete: bool) void {
        if (self.retry_round) |*round| round.more = round.more or !complete;
    }
    pub fn startRound(self: *Scheduler, authority: publication.Authority, number: u64) void {
        self.retry_authority = authority;
        self.retry_round = .{ .number = number };
    }
    pub fn commitCursor(self: *Scheduler, alloc: std.mem.Allocator, authority: publication.Authority, owned_document: []u8) void {
        self.clearCursor(alloc);
        self.cursor = .{ .authority = authority, .document = owned_document };
    }
    /// Coverage-only owners have no dispatch cursor. Keep productive census
    /// and witness pages runnable; only an unresolved full sweep needs backoff.
    pub fn completeReadinessPage(self: *Scheduler, alloc: std.mem.Allocator, pending: bool, progressed: bool, now_ns: u64) void {
        self.completeWorkPage(alloc, true, false, .{ .pending = pending, .progressed = progressed }, now_ns);
    }
    /// Readiness backoff must not suppress runnable dispatch, native verification,
    /// or an unfinished retry round sharing this maintenance owner.
    pub fn completeWorkPage(self: *Scheduler, alloc: std.mem.Allocator, at_end: bool, more_dispatch: bool, readiness: struct { pending: bool, progressed: bool }, now_ns: u64) void {
        self.completePage(alloc, at_end, more_dispatch or readiness.pending, now_ns);
        if (readiness.pending and !readiness.progressed and at_end and !more_dispatch and self.retry_round == null)
            self.retry_after_ns.store(now_ns +| poll_interval_ns, .release);
    }
    pub fn completePage(self: *Scheduler, alloc: std.mem.Allocator, at_end: bool, more_dispatch: bool, now_ns: u64) void {
        if (at_end) {
            self.clearCursor(alloc);
            if (self.retry_round) |*round| {
                if (round.more) round.more = false else {
                    self.retry_round = null;
                    self.producer_retry_after_ns = now_ns +| retry.interval_ns;
                }
            }
        }
        const more = self.cursor != null or more_dispatch or self.retry_round != null;
        self.pending.store(more, .release);
        if (more) self.retry_after_ns.store(0, .release);
    }
};

test "producer scheduler backs off failures and empty sweeps and prevents reentrant pages" {
    const Fixture = struct {
        scheduler: Scheduler = .{},
        now_ns: u64 = 10,
        fail: bool = true,
        calls: usize = 0,
        in_page: bool = false,
        fn now(ptr: *anyopaque) u64 {
            return (@as(*@This(), @ptrCast(@alignCast(ptr)))).now_ns;
        }
        fn page(ptr: *anyopaque, _: Scheduler.Mode) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(!self.in_page);
            self.in_page = true;
            defer self.in_page = false;
            self.calls += 1;
            // Expire cadence while the outer page remains active. Only the
            // single-flight guard can now exclude a nested page.
            self.now_ns += Scheduler.poll_interval_ns;
            try std.testing.expect(!try self.scheduler.advance(self.port()));
            if (self.fail) return error.Refused;
            return false;
        }
        fn port(self: *@This()) Scheduler.Port {
            return .{ .ptr = self, .now = now, .page = page };
        }
    };
    var fixture: Fixture = .{};
    try std.testing.expectError(error.Refused, fixture.scheduler.advance(fixture.port()));
    fixture.fail = false;
    try std.testing.expect(!try fixture.scheduler.advance(fixture.port()));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture.now_ns += Scheduler.poll_interval_ns;
    try std.testing.expect(!try fixture.scheduler.advance(fixture.port()));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    try std.testing.expect(!fixture.scheduler.active(fixture.now_ns));
}

test "producer scheduler wakes an accepted completion through readiness backoff" {
    const alloc = std.testing.allocator;
    var scheduler: Scheduler = .{};
    defer scheduler.deinit(alloc);
    // A sweep ends with unrelated readiness still pending and nothing
    // progressed (a later unit waiting on its provider): back off.
    scheduler.completeWorkPage(alloc, true, false, .{ .pending = true, .progressed = false }, 100);
    try std.testing.expect(!scheduler.active(100));
    try std.testing.expect(!scheduler.active(100 + Scheduler.poll_interval_ns - 1));
    // Acceptance of a document's completion prefix must run its next prefix
    // without waiting out that backoff.
    scheduler.wake();
    // A page already in flight finishes after the wake. Its stale readiness
    // result must not suppress the next page.
    scheduler.completeWorkPage(alloc, true, false, .{ .pending = true, .progressed = false }, 101);
    try std.testing.expect(scheduler.active(101));
}

test "ordered artifact inventory catalog activation drops the completed producer sweep deadline" {
    var scheduler: Scheduler = .{};
    defer scheduler.deinit(std.testing.allocator);
    var authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) };
    scheduler.observeAuthority(authority);
    scheduler.startRound(authority, 1);
    scheduler.completePage(std.testing.allocator, true, false, 100);
    scheduler.observeAuthority(authority);
    try std.testing.expect(!scheduler.needsRetryDelay());
    try std.testing.expect(!scheduler.needsRetryRound(101, true, true));
    authority.epoch += 1;
    scheduler.observeAuthority(authority);
    try std.testing.expect(scheduler.needsRetryDelay());
    scheduler.setRetryDelay(101, 0);
    try std.testing.expect(scheduler.needsRetryRound(101, true, true));
}

test "producer scheduler resumes partial retry sweeps and invalidates obsolete authority hints" {
    const alloc = std.testing.allocator;
    var scheduler: Scheduler = .{};
    defer scheduler.deinit(alloc);
    var authority: publication.Authority = undefined;
    @memset(std.mem.asBytes(&authority), 0);
    scheduler.setRetryDelay(10, 20);
    try std.testing.expect(!scheduler.needsRetryRound(29, true, true));
    try std.testing.expect(scheduler.needsRetryRound(30, true, true));
    scheduler.startRound(authority, 7);
    scheduler.retry_round.?.more = true;
    scheduler.commitCursor(alloc, authority, try alloc.dupe(u8, "last-document"));
    scheduler.completePage(alloc, false, false, 30);
    try std.testing.expect(scheduler.active(30));
    try std.testing.expectEqualStrings("last-document", scheduler.cursor.?.document);
    scheduler.completePage(alloc, true, false, 31);
    try std.testing.expect(scheduler.cursor == null);
    try std.testing.expect(scheduler.retry_round != null);
    try std.testing.expect(!scheduler.retry_round.?.more);
    scheduler.completePage(alloc, true, false, 32);
    try std.testing.expect(scheduler.retry_round == null);
    try std.testing.expect(!scheduler.pending.load(.acquire));
    scheduler.startRound(authority, 8);
    scheduler.commitCursor(alloc, authority, try alloc.dupe(u8, "obsolete"));
    var next_authority = authority;
    next_authority.namespace[0] = 1;
    try std.testing.expect(scheduler.cursorForAuthority(alloc, next_authority) == null);
    scheduler.observeAuthority(next_authority);
    try std.testing.expect(scheduler.retry_round == null);
    try std.testing.expect(scheduler.producer_retry_after_ns == null);
}

test "producer scheduler rechecks backoff after admission handoff" {
    const Fixture = struct {
        now_ns: u64 = 1,
        calls: usize = 0,
        fn now(ptr: *anyopaque) u64 {
            return (@as(*@This(), @ptrCast(@alignCast(ptr)))).now_ns;
        }
        fn page(ptr: *anyopaque, _: Scheduler.Mode) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return error.Refused;
        }
        fn port(self: *@This()) Scheduler.Port {
            return .{ .ptr = self, .now = now, .page = page };
        }
    };
    var fixture: Fixture = .{};
    var scheduler: Scheduler = .{};
    defer scheduler.deinit(std.testing.allocator);
    // The waiting caller has passed the optimistic cadence check. A prior
    // flight then fails and publishes backoff before releasing admission.
    try std.testing.expect(fixture.now_ns >= scheduler.retry_after_ns.load(.acquire));
    try std.testing.expectError(error.Refused, scheduler.advance(fixture.port()));
    const deadline = scheduler.retry_after_ns.load(.acquire);
    scheduler.pending.store(true, .release);
    try std.testing.expect(!try scheduler.advanceAfterCadenceCheck(fixture.port()));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    try std.testing.expectEqual(deadline, scheduler.retry_after_ns.load(.acquire));
    try std.testing.expect(scheduler.pending.load(.acquire));
    try std.testing.expect(scheduler.flight.tryLock());
    scheduler.flight.unlock();
    fixture.now_ns = deadline;
    try std.testing.expectError(error.Refused, scheduler.advance(fixture.port()));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
}

test "producer scheduler coverage retains a wake arriving after the final page snapshot" {
    const Fixture = struct {
        scheduler: Scheduler = .{},
        calls: usize = 0,
        fn now(_: *anyopaque) u64 {
            return 100;
        }
        fn page(ptr: *anyopaque, mode: Scheduler.Mode) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(Scheduler.Mode.readiness, mode);
            self.calls += 1;
            if (self.calls == 1) self.scheduler.resumeReadiness();
            return false;
        }
    };
    var f: Fixture = .{};
    const port: Scheduler.Port = .{ .ptr = &f, .now = Fixture.now, .page = Fixture.page };
    f.scheduler.retry_after_ns.store(500, .release);
    f.scheduler.resumeReadiness();
    try std.testing.expect(!try f.scheduler.advance(port));
    try std.testing.expect(f.scheduler.active(100));
    try std.testing.expect(!try f.scheduler.advance(port));
    try std.testing.expect(!f.scheduler.active(100));
    try std.testing.expectEqual(2, f.calls);
    try std.testing.expectEqual(500, f.scheduler.retry_after_ns.load(.acquire));
}

test "producer scheduler coverage keeps local verification running when publication loses ownership" {
    const Fixture = struct {
        scheduler: Scheduler = .{},
        publications: usize = 0,
        local_pages: usize = 0,
        locked: bool = true,
        fn now(_: *anyopaque) u64 {
            return 100;
        }
        fn page(ptr: *anyopaque, mode: Scheduler.Mode) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.locked) {
                self.scheduler.interruptedReadiness(mode);
                return error.WriterLocked;
            }
            if (mode == .full) {
                self.publications += 1;
                self.scheduler.resumeReadiness();
                return error.NotLeader;
            }
            self.local_pages += 1;
            return self.local_pages < 3;
        }
    };
    var f: Fixture = .{};
    const port: Scheduler.Port = .{ .ptr = &f, .now = Fixture.now, .page = Fixture.page };
    try std.testing.expectError(error.WriterLocked, f.scheduler.advance(port));
    try std.testing.expect(f.scheduler.active(100));
    f.locked = false;
    try std.testing.expectError(error.NotLeader, f.scheduler.advance(port));
    const retry_at = f.scheduler.retry_after_ns.load(.acquire);
    f.locked = true;
    for (0..2) |_| {
        try std.testing.expectError(error.WriterLocked, f.scheduler.advance(port));
        try std.testing.expect(f.scheduler.active(100));
        try std.testing.expectEqual(retry_at, f.scheduler.retry_after_ns.load(.acquire));
    }
    f.locked = false;
    for (0..3) |i| {
        try std.testing.expect(f.scheduler.active(100));
        try std.testing.expectEqual(i < 2, try f.scheduler.advance(port));
        try std.testing.expectEqual(retry_at, f.scheduler.retry_after_ns.load(.acquire));
    }
    try std.testing.expect(!f.scheduler.active(100));
    try std.testing.expect(!try f.scheduler.advance(port));
    try std.testing.expectEqual(1, f.publications);
    try std.testing.expectEqual(3, f.local_pages);
    f.scheduler.wake();
    try std.testing.expectError(error.NotLeader, f.scheduler.advance(port));
    try std.testing.expectEqual(2, f.publications);
}

test "producer scheduler coverage makes progress without spinning on unresolved witnesses" {
    var scheduler: Scheduler = .{};
    defer scheduler.deinit(std.testing.allocator);
    scheduler.completeReadinessPage(std.testing.allocator, true, true, 10);
    try std.testing.expect(scheduler.active(10));
    scheduler.completeReadinessPage(std.testing.allocator, true, false, 10);
    try std.testing.expect(!scheduler.active(10));
    try std.testing.expect(scheduler.active(10 + Scheduler.poll_interval_ns));
    scheduler.completeWorkPage(std.testing.allocator, true, true, .{ .pending = true, .progressed = false }, 20);
    try std.testing.expect(scheduler.active(20));
    var authority: publication.Authority = undefined;
    @memset(std.mem.asBytes(&authority), 0);
    scheduler.startRound(authority, 1);
    scheduler.noteRetryProgress(false);
    scheduler.completeWorkPage(std.testing.allocator, true, false, .{ .pending = true, .progressed = false }, 20);
    try std.testing.expect(scheduler.active(20));
    scheduler.retry_round = null;
    scheduler.completeReadinessPage(std.testing.allocator, false, false, 20);
    try std.testing.expect(!scheduler.active(20 + Scheduler.poll_interval_ns));
}

test "ordered artifact inventory late dispatch joins a completed retry sweep once after replay" {
    const scheduler: Scheduler = .{};
    var item: obligations.WorkPage.Item = .{ .document = "late", .position = null, .revision = 2, .dispatch_sequence = 15 };
    try std.testing.expect(scheduler.retryPage(item, 7, 15) == null);
    item.dispatch_complete = true;
    try std.testing.expect(scheduler.retryPage(item, null, 15) == null);
    try std.testing.expect(scheduler.retryPage(item, 7, 14) == null);
    const first = scheduler.retryPage(item, 7, 15).?;
    try std.testing.expectEqual(@as(u64, 7), first.number);
    try std.testing.expectEqual(@as(u32, 0), first.first_template);
    item.retry_round = first.number;
    item.retry_next_template = 5;
    try std.testing.expectEqual(@as(u32, 5), scheduler.retryPage(item, 7, 15).?.first_template);
    item.retry_next_template = 0;
    try std.testing.expect(scheduler.retryPage(item, 7, 16) == null);
}
