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

//! One statement over an ordered table partition. Physical overlap
//! requires admitting every owner before acquiring any fence. A logical
//! window admits, captures and releases independently. Never retain a
//! fence across a wait. Local sequence numbers never order different owners.
const std = @import("std");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const time = @import("antfly_platform").time;

const max_statement_lag = @import("antfly_local_sources").storage_statement_read_fence.max_statement_lag;

pub const Placement = @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.Placement;
pub const ProgressWake = @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.ProgressWake;
pub const ProgressTiming = @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.ProgressTiming;
const RoutingBudget = @import("antfly_local_sources").api_routing_budget.RoutingBudget;

/// Stable across coordinator replacement. Do not use a process publication
/// lease to scope a freshness floor. A changed routing epoch needs explicit
/// translation before a previous vector can be applied to new owners.
pub fn revisionDomain(group: u64, incarnation: ?[32]u8, table: u64, epoch: u64) ?[16]u8 {
    const id = incarnation orelse return null;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly.statement.floor.v2");
    hash.update(&id);
    for ([_]u64{ group, table, epoch }) |n| {
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, n, .big);
        hash.update(&bytes);
    }
    var digest: [16]u8 = undefined;
    hash.final(&digest);
    return digest;
}

const CaptureConflict = @import("antfly_local_sources").api_query_contract.operation_trace.CaptureConflict;
const CaptureBackoff = struct {
    registry: u64 = 0,
    primary: u64 = 0,
    replay: u64 = 0,
    pin: u64 = 0,

    fn note(self: *@This(), observed: ?CaptureConflict, duration: u64) void {
        switch (observed orelse return) {
            .owner_registry => self.registry +|= duration,
            .primary_mutation, .primary_capture, .primary_other => self.primary +|= duration,
            .replay_mutation, .replay_capture, .replay_other => self.replay +|= duration,
            .pin_native, .pin_prefix => self.pin +|= duration,
            else => {},
        }
    }

    fn add(self: *@This(), other: @This()) void {
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            @field(self, name) +|= @field(other, name);
        }
    }
};

/// Per storage runtime, partitioned by table. Routing snapshots can retire
/// while a reader is waiting. Keep scheduling independent of their lifetime.
/// A turn conveys no visibility evidence. The caller owns the intrusive node
/// until cancellation or fence release, and holds no storage lease while waiting.
pub const CaptureQueue = struct {
    mutex: std.atomic.Mutex = .unlocked,
    pending: std.DoublyLinkedList = .{},
    sequence: u64 = 0,

    fn first(self: *CaptureQueue, table: []const u8) ?*Turn {
        var node = self.pending.first;
        while (node) |n| : (node = n.next) {
            const turn: *Turn = @fieldParentPtr("node", n);
            if (std.mem.eql(u8, turn.table, table)) return turn;
        }
        return null;
    }

    fn waiting(self: *CaptureQueue, table: []const u8, offer: bool) ?u64 {
        if (offer) {
            if (!self.mutex.tryLock()) return null;
        } else self.lock();
        defer self.mutex.unlock();
        const head = self.first(table) orelse return null;
        if (offer) {
            head.offers +|= 1;
            head.writers += 1;
        }
        return head.ticket;
    }

    fn withdraw(self: *CaptureQueue, table: []const u8, ticket: u64) void {
        self.lock();
        defer self.mutex.unlock();
        // Only look up a live node. The old head may already be gone.
        const current = self.first(table) orelse return;
        if (current.ticket == ticket) current.writers -= 1;
    }

    /// A writer can offer a short window before installing new intents.
    /// No admission lock spans a sleep. Never wait for a successor,
    /// projection replay, execution or delivery.
    pub fn yieldToHead(self: *CaptureQueue, table: []const u8, budget: RoutingBudget) !bool {
        const epoch = self.waiting(table, true) orelse return false;
        const yield_timer = @import("antfly_local_sources").api_query_contract.operation_trace.IoTimer.begin();
        defer yield_timer.end(.capture_yield_ns);
        defer self.withdraw(table, epoch);
        const end = budget.nowNs() +| 10 * std.time.ns_per_ms;
        for (0..10) |_| {
            try budget.cancellation.check();
            const left = end -| budget.nowNs();
            if (left == 0) return true;
            budget.sleepNs(@min(left, std.time.ns_per_ms)) catch {
                try budget.cancellation.check();
                return true;
            };
            if ((self.waiting(table, false) orelse return true) != epoch) return true;
        }
        return true;
    }

    fn lock(self: *CaptureQueue) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    pub const Turn = struct {
        pub const Phase = enum { route, admit, fence, pin, validate, visibility, replay };
        queue: ?*CaptureQueue = null,
        table: []const u8 = "",
        ticket: u64 = 0,
        offers: usize = 0,
        writers: usize = 0,
        retried: bool = false,
        node: std.DoublyLinkedList.Node = .{},
        queued: bool = false,

        // Owned by the requesting thread. A turn survives retries but
        // retains neither an owner pointer nor any data from the query.
        phase: Phase = .route,
        group: u64 = 0,
        conflicts: [@typeInfo(Phase).@"enum".field_names.len]usize = @splat(0),
        // Scalars only. Admission diagnostics must never prolong a pin.
        waiting_group: u64 = 0,
        // Keep Turn compatible with the intrusive queue node alignment.
        waiting_lower: u128 align(@alignOf(std.DoublyLinkedList.Node)) = 0,
        waiting_upper: u128 align(@alignOf(std.DoublyLinkedList.Node)) = 0,
        waiting_lag: u64 = 0,
        window_retries: usize = 0,
        // Repins requested by disjoint intervals are counted separately
        // from failures while obtaining any one immutable reader.
        capture_failures: [@typeInfo(Phase).@"enum".field_names.len]usize = @splat(0),
        alignment_repins: usize = 0,
        alignment_rounds: usize = 0,
        alignment_unchanged: usize = 0,
        alignment_yields: usize = 0,
        alignment_yield_owners: usize = 0,
        alignment_parks: usize = 0,
        alignment_wakes: usize = 0,
        capture_parks: usize = 0,
        capture_wakes: usize = 0,
        alignment_empty: usize = 0,
        alignment_replay_lag: usize = 0,
        alignment_floor: usize = 0,
        alignment_disjoint: usize = 0,
        fence_misses: usize = 0,
        prefix_misses: usize = 0,
        require_overlap: bool = false,
        prefer_overlap_once: bool = false,
        interval_repins: usize = 0,
        last_busy_group: u64 = 0,

        slowest_wave_shard: ?u64 = null,
        slowest_wave_ns: u64 = 0,
        slowest_wave_queue_ns: u64 = 0,
        slowest_wave_cpu_ns: ?u64 = null,
        slowest_wave_lock_ns: u64 = 0,
        slowest_wave_backoff_ns: u64 = 0,
        slowest_wave_route_ns: u64 = 0,
        slowest_wave_prefix_ns: u64 = 0,
        slowest_wave_validation_ns: u64 = 0,
        slowest_wave_release_ns: u64 = 0,
        phase_start: ?u64 = null,
        phase_ns: [@typeInfo(Phase).@"enum".field_names.len]u64 = @splat(0),
        route_lookup_ns: u64 = 0,
        route_descriptors_ns: u64 = 0,
        // The joined side is prepared before the ranked admission wave.
        route_join_catalog_ns: u64 = 0,
        route_join_local_ns: u64 = 0,
        route_join_remote_ns: u64 = 0,
        // The policy interval is nested in route_descriptors_ns.
        descriptor_policy_ns: u64 = 0,
        descriptor_policy_checks: usize = 0,
        inline_capture_lanes: usize = 0,
        descriptor_batches: usize = 0,
        reused_descriptor_batches: usize = 0,

        // Critical-path time spent backing off is neither storage
        // service time nor proof validation. Preserve the last phase
        // for re-admission and error classification across a sleep.
        capture_wait_ns: u64 = 0,
        capture_backoff: CaptureBackoff = .{},
        // A newer hot reader moves the target on every full attempt.
        alignment_grace_ns: u64 = AlignmentPace.initial_grace,
        alignment_wait_ns: u64 = 0,
        alignment_requested_ns: u64 = 0,
        alignment_overrun_ns: u64 = 0,
        alignment_paced_ns: u64 = 0,
        alignment_watch: ProgressTiming = .{},

        // A new visit starts with no running phase. Select the owner
        // before arming its clock so setup never spills into the prior visit.
        pub fn startPhase(self: *Turn, phase: Phase, group: u64, start: ?u64) void {
            std.debug.assert(self.phase_start == null);
            self.enter(phase, group);
            self.phase_start = start;
        }

        fn stopPhaseAt(self: *Turn, end: u64) void {
            self.phase_ns[@backingInt(self.phase)] +|= end -| self.phase_start.?;
            self.phase_start = null;
        }

        pub fn stopPhase(self: *Turn) void {
            if (self.phase_start != null) self.stopPhaseAt(time.monotonicNs());
        }

        pub fn failAttempt(self: *Turn) void {
            self.stopPhase();
            // Route lookup and descriptor admission run once per attempt,
            // before any per-owner capture can record their failure. The
            // lanes already account for failures in all later phases.
            if (self.phase == .route) self.capture_failures[@backingInt(Phase.route)] +|= 1;
        }

        pub fn enter(self: *Turn, phase: Phase, group: u64) void {
            if (self.phase_start) |start| {
                const now = time.monotonicNs();
                self.phase_ns[@backingInt(self.phase)] +|= now -| start;
                self.phase_start = now;
            }
            self.phase = phase;
            self.group = group;
        }

        // A newly visible range may not yet have a routable leader. A
        // failed discovery has no execution result to replay. Do not
        // generalize this to lost replies or errors during evaluation.
        pub fn canRediscoverOwner(self: *const Turn, err: anyerror) bool {
            // Admission and fence capture are separate RPCs. Leadership
            // may change between them. An explicitly refused fence produced
            // no reader and the cohort unwinds all other owners on return.
            const acquiring = self.phase == .admit or self.phase == .fence;
            return switch (err) {
                error.UnknownGroup, error.StorageReadTemporarilyUnavailable => acquiring,
                error.GroupLeaderUnavailable, error.LeaderUnavailable, error.NotLeader => self.phase == .route or acquiring,
                else => false,
            };
        }

        pub fn conflict(self: *Turn) void {
            self.conflicts[@backingInt(self.phase)] +|= 1;
            self.last_busy_group = self.group;
            // Every fence and pin from this attempt has been released.
            // Give another statement a turn before retrying. Its scope
            // or index set can differ even on the same table.
            if (!self.queued) return;
            const q = self.queue orelse return;
            q.lock();
            defer q.mutex.unlock();
            if (q.first(self.table) != self) return;
            var next = self.node.next;
            while (next) |n| : (next = n.next) {
                const other: *Turn = @fieldParentPtr("node", n);
                if (!std.mem.eql(u8, other.table, self.table)) continue;
                // A writer can offer a gap during an attempt that is
                // already failing. Keep this ticket for just one fresh
                // capture, even with several writers offering together.
                if (self.writers != 0 and !self.retried) {
                    self.retried = true;
                    return;
                }
                self.writers = 0;
                self.retried = false;
                q.pending.remove(&self.node);
                q.sequence +%= 1;
                self.ticket = q.sequence;
                q.pending.append(&self.node);
                return;
            }
        }
        pub fn ready(self: *Turn, contended: bool) bool {
            const q = self.queue orelse return true;
            q.lock();
            defer q.mutex.unlock();
            if (!self.queued) {
                if (!contended and q.first(self.table) == null) return true;
                q.sequence +%= 1;
                self.ticket = q.sequence;
                q.pending.append(&self.node);
                self.queued = true;
            }
            return q.first(self.table) == self;
        }

        pub fn leave(self: *Turn) void {
            if (!self.queued) return;
            const q = self.queue.?;
            q.lock();
            defer q.mutex.unlock();
            q.pending.remove(&self.node);
            self.queued = false;
            self.writers = 0;
            self.retried = false;
        }
    };

    // The admission thread owns these disjoint measurements. Leave the
    // route clock running across both calls, including failed attempts.
    pub const RouteTimer = struct {
        total: *u64,
        start: u64,

        pub fn begin(turn: ?*Turn, comptime part: enum { lookup, descriptors, join_catalog, join_local, join_remote }) ?RouteTimer {
            const t = turn orelse return null;
            if (t.phase_start == null or t.phase != .route) return null;
            return .{
                .total = switch (part) {
                    .lookup => &t.route_lookup_ns,
                    .descriptors => &t.route_descriptors_ns,
                    .join_catalog => &t.route_join_catalog_ns,
                    .join_local => &t.route_join_local_ns,
                    .join_remote => &t.route_join_remote_ns,
                },
                .start = time.monotonicNs(),
            };
        }

        fn endAt(self: RouteTimer, now: u64) void {
            self.total.* +|= now -| self.start;
        }

        pub fn end(self: RouteTimer) void {
            self.endAt(time.monotonicNs());
        }
    };
};

test "retained read client search cohort attributes each lane visit to its current owner" {
    var turn: CaptureQueue.Turn = .{};
    turn.startPhase(.admit, 1, 10);
    turn.stopPhaseAt(15);
    turn.startPhase(.fence, 1, 15);
    turn.stopPhaseAt(18);
    turn.startPhase(.admit, 2, 30);
    turn.stopPhaseAt(37);
    try std.testing.expectEqual(2, turn.group);
    try std.testing.expectEqual(0, turn.phase_ns[@backingInt(CaptureQueue.Turn.Phase.route)]);
    try std.testing.expectEqual(12, turn.phase_ns[@backingInt(CaptureQueue.Turn.Phase.admit)]);
    try std.testing.expectEqual(3, turn.phase_ns[@backingInt(CaptureQueue.Turn.Phase.fence)]);
}

test "retained read client search cohort measures route lookups and descriptors inside retries" {
    const Timer = CaptureQueue.RouteTimer;
    var turn: CaptureQueue.Turn = .{};
    try std.testing.expect(Timer.begin(null, .lookup) == null);
    try std.testing.expect(Timer.begin(&turn, .lookup) == null);
    turn.startPhase(.route, 0, 10);
    const first = Timer.begin(&turn, .lookup).?;
    first.endAt(first.start + 4);
    const catalog = Timer.begin(&turn, .join_catalog).?;
    catalog.endAt(catalog.start + 1);
    const local = Timer.begin(&turn, .join_local).?;
    local.endAt(local.start + 2);
    turn.stopPhaseAt(17);
    turn.failAttempt();
    turn.startPhase(.route, 0, 30);
    const second = Timer.begin(&turn, .lookup).?;
    second.endAt(second.start + 5);
    const descriptors = Timer.begin(&turn, .descriptors).?;
    descriptors.endAt(descriptors.start + 8);
    const remote = Timer.begin(&turn, .join_remote).?;
    remote.endAt(remote.start + 2);
    turn.stopPhaseAt(45);
    try std.testing.expectEqual(1, turn.route_join_catalog_ns);
    try std.testing.expectEqual(2, turn.route_join_local_ns);
    try std.testing.expectEqual(2, turn.route_join_remote_ns);
    try std.testing.expectEqual(9, turn.route_lookup_ns);
    try std.testing.expectEqual(8, turn.route_descriptors_ns);
    try std.testing.expectEqual(22, turn.phase_ns[@backingInt(CaptureQueue.Turn.Phase.route)]);
    try std.testing.expectEqual(1, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.route)]);
    turn.startPhase(.admit, 1, 45);
    try std.testing.expect(Timer.begin(&turn, .descriptors) == null);
    try std.testing.expect(Timer.begin(&turn, .join_local) == null);
    turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.admit)] = 2;
    turn.failAttempt();
    try std.testing.expectEqual(1, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.route)]);
    try std.testing.expectEqual(2, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.admit)]);
}

test "retained read client search cohort preserves a single retry across concurrent writer offers" {
    var q: CaptureQueue = .{};
    var a: CaptureQueue.Turn = .{ .queue = &q };
    var b: CaptureQueue.Turn = .{ .queue = &q };
    defer a.leave();
    defer b.leave();
    try std.testing.expect(a.ready(true));
    try std.testing.expect(!b.ready(true));
    const first = q.waiting("", true).?;
    const overlap = q.waiting("", true).?;
    q.withdraw("", first);
    a.conflict();
    try std.testing.expectEqual(overlap, q.waiting("", false).?);
    a.conflict();
    try std.testing.expect(b.ready(false));
    const next = q.waiting("", true).?;
    q.withdraw("", overlap);
    try std.testing.expectEqual(1, b.writers);
    q.withdraw("", next);
    b.conflict();
    try std.testing.expect(a.ready(false));
    try std.testing.expect(!a.retried and a.writers == 0);
}

test "retained read client search cohort rotates conflicting readers without blocking other tables" {
    var queue: CaptureQueue = .{};
    var readers: [4]CaptureQueue.Turn = @splat(.{ .queue = &queue, .table = "orders" });
    var independent: CaptureQueue.Turn = .{ .queue = &queue, .table = "events" };
    try std.testing.expect(readers[0].ready(true));
    try std.testing.expect(independent.ready(true));
    defer independent.leave();
    const original = readers[0].ticket;
    readers[0].conflict();
    try std.testing.expectEqual(original, readers[0].ticket);
    for (readers[1..]) |*reader| try std.testing.expect(!reader.ready(true));
    for (0..8) |_| {
        for (&readers) |*reader| {
            try std.testing.expect(reader.ready(false));
            const old = reader.ticket;
            reader.conflict();
            try std.testing.expect(reader.ticket != old);
            try std.testing.expect(!reader.ready(true));
            try std.testing.expect(independent.ready(false));
        }
    }
    readers[1].leave();
    readers[0].conflict();
    try std.testing.expect(readers[2].ready(false));
    for (&readers) |*reader| reader.leave();
    try std.testing.expect(queue.waiting("orders", false) == null);
}

test "retained read client search cohort rediscovers missing leaders only through rejected fence capture" {
    var turn: CaptureQueue.Turn = .{};
    for (std.enums.values(CaptureQueue.Turn.Phase)) |phase| {
        turn.enter(phase, 7);
        try std.testing.expectEqual(phase == .route or phase == .admit or phase == .fence, turn.canRediscoverOwner(error.GroupLeaderUnavailable));
        try std.testing.expectEqual(phase == .admit or phase == .fence, turn.canRediscoverOwner(error.StorageReadTemporarilyUnavailable));
        try std.testing.expectEqual(@as(u8, if (phase == .admit or phase == .fence) 1 else 3), captureFailurePriority(&turn, error.StorageReadTemporarilyUnavailable));
        try std.testing.expectEqual(phase == .admit or phase == .fence, turn.canRediscoverOwner(error.UnknownGroup));
        try std.testing.expect(!turn.canRediscoverOwner(error.ConnectionResetByPeer));
        try std.testing.expect(!turn.canRediscoverOwner(error.Canceled));
        try std.testing.expect(!turn.canRediscoverOwner(error.RowPolicyDenied));
    }
}

test "retained read client search cohort queues busy captures until release or cancellation" {
    var queue: CaptureQueue = .{};
    var first = CaptureQueue.Turn{ .queue = &queue };
    var cancelled = CaptureQueue.Turn{ .queue = &queue };
    var next = CaptureQueue.Turn{ .queue = &queue };
    try std.testing.expect(first.ready(false));
    try std.testing.expect(next.ready(false));
    try std.testing.expect(first.ready(true));
    try std.testing.expect(!cancelled.ready(true));
    try std.testing.expect(!next.ready(false));
    var signal = std.atomic.Value(bool).init(true);
    var budget = RoutingBudget.init(null);
    budget.cancellation = .fromAtomic(&signal);
    try std.testing.expectError(error.Canceled, queue.yieldToHead("", budget));
    try std.testing.expectEqual(1, first.offers);
    try std.testing.expectEqual(0, first.writers);
    try std.testing.expect(!try queue.yieldToHead("unrelated", budget));
    var other = CaptureQueue.Turn{ .queue = &queue, .table = "unrelated" };
    try std.testing.expect(other.ready(true));
    other.leave();
    const original = queue.waiting("", false).?;
    cancelled.leave();
    try std.testing.expectEqual(original, queue.waiting("", false).?);
    try std.testing.expect(!next.ready(true));
    first.leave();
    try std.testing.expect(queue.waiting("", false).? != original);
    try std.testing.expect(next.ready(false));
    try std.testing.expect(!first.ready(false));
    next.leave();
    next.leave();
    try std.testing.expect(first.ready(false));
    first.leave();
    try std.testing.expect(queue.pending.first == null);
}

pub const Companion = struct {
    ptr: *anyopaque,
    fence_count: usize = 0,
    capture: *const fn (*anyopaque, *FenceBatch) anyerror!void,
};

/// The allocator can escape capture in a remote preparation or native
/// reader. Keep its address stable until the last pin has been released.
pub const ParallelCapture = struct {
    memory: @import("antfly_platform").allocator.SynchronizedAllocator,
    io: std.Io,
    width: usize,

    pub fn create(parent: std.mem.Allocator, io: std.Io, width: usize) !*@This() {
        const pool = try parent.create(@This());
        pool.* = .{ .memory = .{ .child = parent }, .io = io, .width = std.math.clamp(width, 1, 4) };
        return pool;
    }

    pub fn destroy(self: *@This()) void {
        self.memory.child.destroy(self);
    }
};

// Select the failure together with its phase. Discovery can restart
// through fence acquisition. A later rejection can invalidate a capability.
// A retryable sibling must never mask a terminal rejection.
fn captureFailurePriority(turn: *const CaptureQueue.Turn, err: anyerror) u8 {
    if (turn.canRediscoverOwner(err)) return 1;
    return switch (err) {
        error.Cancelled, error.Canceled, error.Timeout, error.DeadlineExceeded => 4,
        error.TopologyChanged, error.StatementBoundsDisplaced => 2,
        error.ReadUnavailable, error.Backpressured, error.IndexRebuilding, error.CatalogGenerationChanged => 1,
        else => 3,
    };
}

// A lane can work on other shards between two attempts. Attribute only
// its visits to this shard, including the waits the lane actually paid.
// Missing CPU on any visit makes the complete CPU total unknown.
const CaptureCost = struct {
    elapsed_ns: u64 = 0,
    queue_ns: u64 = 0,
    cpu_ns: ?u64 = 0,
    lock_ns: u64 = 0,
    backoff_ns: u64 = 0,
    reader_io: @import("antfly_local_sources").api_query_contract.operation_trace.ReaderIo = .{},

    fn add(self: *@This(), visit: CaptureCost) void {
        self.reader_io.add(visit.reader_io);
        self.elapsed_ns +|= visit.elapsed_ns;
        self.queue_ns +|= visit.queue_ns;
        self.lock_ns +|= visit.lock_ns;
        self.backoff_ns +|= visit.backoff_ns;
        self.cpu_ns = if (self.cpu_ns != null and visit.cpu_ns != null) self.cpu_ns.? +| visit.cpu_ns.? else null;
    }
};

/// Group.async may run a callback synchronously when the executor is
/// saturated. An inline worker must not drain the queue or wait on an
/// owner while its siblings haven't even been submitted. Reserve the
/// same first task per lane, then run eager returns on the caller before
/// joining. Never exceed the existing width or bypass the async limit.
pub const WaveSubmission = struct {
    const Mask = std.bit_set.Integer(8);
    const issued: u8 = 1 << 7;

    caller: std.Thread.Id,
    pending: std.atomic.Value(u8) = .init(0),

    pub fn begin() WaveSubmission {
        return .{ .caller = std.Thread.getCurrentId() };
    }

    pub fn offer(self: *WaveSubmission, group: *std.Io.Group, io: std.Io, index: usize, comptime run: anytype, args: std.meta.ArgsTuple(@TypeOf(run))) void {
        const Task = struct {
            fn start(wave: *WaveSubmission, bit: u8, payload: @TypeOf(args)) void {
                // An executor can also resume work on this thread later.
                // Exactly one of the callback and the caller owns that task.
                if (std.Thread.getCurrentId() == wave.caller and wave.pending.fetchOr(bit, .monotonic) & issued == 0) return;
                @call(.auto, run, payload);
            }
        };
        std.debug.assert(index < 7);
        group.async(io, Task.start, .{ self, @as(u8, 1) << @intCast(index), args });
    }

    pub fn finish(self: *WaveSubmission) Mask {
        return .{ .mask = self.pending.fetchOr(issued, .monotonic) };
    }
};

const CaptureSet = union(enum) {
    // Build a compact prefix for the caller's partial-acquisition unwind.
    open: *usize,
    // A sorted set of incompatible slots in a fully owned cohort.
    refresh: []const usize,
};

/// Each lane owns a single route slot at a time. A refresh validates the
/// replacement before releasing its predecessor. There is always exactly
/// one owned reader per slot when the lane exits (even on cancellation).
/// Only the joined cohort may select a common instant or serve a query.
fn captureIndependentWindows(comptime Pin: type, selection: CaptureSet, participants: []const Participant(Pin), readers: []Reader(Pin), opts: Options, pool: *ParallelCapture) !void {
    try opts.check();
    std.debug.assert(participants.len == readers.len);
    const count = switch (selection) {
        .open => |pinned| blk: {
            std.debug.assert(pinned.* == 0);
            break :blk participants.len;
        },
        .refresh => |indexes| blk: {
            for (indexes, 0..) |index, i| {
                std.debug.assert(index < readers.len and (i == 0 or index > indexes[i - 1]));
            }
            break :blk indexes.len;
        },
    };
    const width = @min(pool.width, count);
    if (width == 0) return;
    // A slot stays with one worker once claimed. Store its retry timer
    // beside the completion bit so the queue needs no mutex or heap nodes.
    const Task = struct {
        retry: WindowRetry = .{},
        cost: CaptureCost = .{},
        next: ?usize = null,
        ready: bool = false,
    };
    const Work = struct {
        parts: []const Participant(Pin),
        destinations: []Reader(Pin),
        selected: CaptureSet,
        tasks: []Task,
        next: std.atomic.Value(usize),
        rejected: std.atomic.Value(bool) = .init(false),

        fn claim(self: *@This()) ?usize {
            const i = self.next.fetchAdd(1, .monotonic);
            return if (i < self.tasks.len) i else null;
        }
    };
    // Several reserved owners can run on the caller. Keep the failure
    // together with its original phase even if another first attempt runs.
    const Failure = struct {
        cause: anyerror,
        priority: u8,
        index: usize,
        phase: CaptureQueue.Turn.Phase,
        group: u64,

        fn select(candidate: @This(), selected: *?@This()) void {
            if (selected.*) |current| {
                if (current.priority > candidate.priority or
                    (current.priority == candidate.priority and current.index <= candidate.index)) return;
            }
            selected.* = candidate;
        }
    };
    const Lane = struct {
        turn: CaptureQueue.Turn = .{},
        submitted: ?u64 = null,
        failure: ?Failure = null,
        finished: u64 = 0,
        longest: CaptureCost = .{},
        longest_group: u64 = 0,

        fn run(lane: *@This(), work: *Work, first: usize, reserved: WaveSubmission.Mask, config: Options, a: std.mem.Allocator) void {
            var initial = reserved;
            var local = config;
            local.capture_turn = &lane.turn;
            var index = first;
            var queued = lane.submitted;
            var head: ?usize = null;
            var tail: ?usize = null;
            var draining = false;
            while (true) {
                const slot = switch (work.selected) {
                    .open => index,
                    .refresh => |indexes| indexes[index],
                };
                const part = work.parts[slot];
                const profile = queued != null;
                const start = if (profile) time.monotonicNs() else 0;
                const trace = @import("antfly_local_sources").api_query_contract.operation_trace;
                const cpu = if (profile) time.threadCpuNs() else null;
                const locks = if (profile) trace.lockWaitTotal() else 0;
                const reader_io = if (profile) trace.ReaderIo.sample() else undefined;
                const backoff = lane.turn.capture_wait_ns;
                lane.turn.startPhase(.admit, part.group_id, if (profile) start else null);
                const task = &work.tasks[index];
                task.ready = capture(&task.retry, part, &work.destinations[slot], work.selected == .refresh, local, a) catch |err| failed: {
                    const fault = Failure{
                        .cause = err,
                        .priority = captureFailurePriority(&lane.turn, err),
                        .index = slot,
                        .phase = lane.turn.phase,
                        .group = lane.turn.group,
                    };
                    fault.select(&lane.failure);
                    // No unclaimed range needs a new lease. The join still
                    // owns cleanup for every successful capture in this wave.
                    work.next.store(work.tasks.len, .monotonic);
                    // A terminal error already prevents admission. Join the
                    // running attempts for cleanup and error precedence, but
                    // never drain another lane's parked retries on its behalf.
                    if (fault.priority >= 3)
                        work.rejected.store(true, .release);
                    break :failed false;
                };
                if (profile) {
                    lane.finished = time.monotonicNs();
                    lane.turn.stopPhaseAt(lane.finished);
                    task.cost.add(.{
                        .elapsed_ns = lane.finished -| queued.?,
                        .queue_ns = start -| queued.?,
                        .lock_ns = trace.lockWaitTotal() -% locks,
                        .reader_io = reader_io.elapsed(),
                        .cpu_ns = if (cpu) |before| if (time.threadCpuNs()) |after| after -| before else null else null,
                        .backoff_ns = lane.turn.capture_wait_ns -| backoff,
                    });
                    if (task.cost.elapsed_ns >= lane.longest.elapsed_ns) {
                        lane.longest = task.cost;
                        lane.longest_group = part.group_id;
                    }
                    queued = lane.finished;
                }
                if (lane.failure != null) {
                    // As with separately dispatched siblings, run every
                    // reserved first attempt for deterministic precedence.
                    index = initial.toggleFirstSet() orelse return;
                    continue;
                }
                if (!task.ready) {
                    // Each pass over a lane's pending slots is in original
                    // attempt order. Backoff starts at the failed attempt,
                    // so independent work consumes the cooldown.
                    if (tail) |prev| work.tasks[prev].next = index else head = index;
                    tail = index;
                }
                // Claims only advance. Once the fresh work is gone,
                // retries stay local even if many owners are still busy.
                if (!draining) {
                    if (initial.toggleFirstSet()) |next| {
                        index = next;
                        continue;
                    }
                    if (work.claim()) |fresh| {
                        index = fresh;
                        continue;
                    }
                    draining = true;
                }
                index = head orelse return;
                if (work.rejected.load(.acquire)) return;
                head = work.tasks[index].next;
                work.tasks[index].next = null;
                if (head == null) tail = null;
            }
        }

        fn capture(retry: *WindowRetry, part: Participant(Pin), dest: *Reader(Pin), refresh: bool, config: Options, a: std.mem.Allocator) !bool {
            try config.check();
            const owner = if (refresh) part.forRefresh() else part;
            const reader = (try retry.step(Pin, a, owner, config, !refresh and config.required_lineage == null, !refresh or !part.recapturable)) orelse return false;
            if (refresh) try installReplacement(Pin, dest, reader, config) else dest.* = reader;
            return true;
        }
    };
    const profile = if (opts.capture_turn) |turn| turn.phase_start != null else false;
    if (opts.capture_turn) |turn| turn.stopPhase();
    defer if (profile) {
        opts.capture_turn.?.phase_start = time.monotonicNs();
    };
    const a = pool.memory.allocator();
    var inline_tasks: [64]Task = undefined;
    const tasks = if (count <= inline_tasks.len) inline_tasks[0..count] else try a.alloc(Task, count);
    defer if (count > inline_tasks.len) a.free(tasks);
    @memset(tasks, .{});
    var work = Work{ .parts = participants, .destinations = readers, .selected = selection, .tasks = tasks, .next = .init(width) };
    var lanes: [4]Lane = @splat(.{});
    var group: std.Io.Group = .init;
    var wave = WaveSubmission.begin();
    for (lanes[0..width], 0..) |*lane, i| {
        lane.submitted = if (profile) time.monotonicNs() else null;
        wave.offer(&group, pool.io, i, Lane.run, .{ lane, &work, i, .empty, opts, a });
    }
    var eager = wave.finish();
    if (opts.capture_turn) |turn| turn.inline_capture_lanes +|= eager.count();
    // Inline offers share one execution thread, hence one retry FIFO.
    // Probe all of its reservations before using their cooldown to visit
    // the unclaimed tail. A busy owner never sleeps ahead of a fresh one.
    if (eager.toggleFirstSet()) |i| lanes[i].run(&work, i, eager, opts, a);
    var join_error: ?anyerror = null;
    group.await(pool.io) catch |err| {
        join_error = err;
    };
    // A canceled initial capture can leave holes. During refresh the
    // outer unwind already owns every slot, including unclaimed ones.
    var completed: usize = 0;
    for (tasks, 0..) |task, i| {
        if (!task.ready) continue;
        if (selection == .open and completed != i) readers[completed] = readers[i];
        completed += 1;
    }
    if (selection == .open) selection.open.* = completed;
    var failure: ?Failure = null;
    var last = &lanes[0];
    for (lanes[0..width]) |*lane| {
        if (lane.finished > last.finished) last = lane;
        if (opts.capture_turn) |turn| {
            turn.window_retries +|= lane.turn.window_retries;
            turn.capture_parks +|= lane.turn.capture_parks;
            turn.capture_wakes +|= lane.turn.capture_wakes;
            turn.fence_misses +|= lane.turn.fence_misses;
            turn.prefix_misses +|= lane.turn.prefix_misses;
            for (&turn.capture_failures, lane.turn.capture_failures) |*sum, n| sum.* +|= n;
        }
        if (lane.failure) |fault| fault.select(&failure);
    }
    if (profile) {
        // Sum phases only on the last lane. Attribute its longest capture
        // to one shard, including only that shard's waits and CPU.
        const turn = opts.capture_turn.?;
        if (last.longest.elapsed_ns > turn.slowest_wave_ns) {
            turn.slowest_wave_shard = last.longest_group;
            turn.slowest_wave_ns = last.longest.elapsed_ns;
            turn.slowest_wave_queue_ns = last.longest.queue_ns;
            turn.slowest_wave_cpu_ns = last.longest.cpu_ns;
            turn.slowest_wave_lock_ns = last.longest.lock_ns;
            turn.slowest_wave_backoff_ns = last.longest.backoff_ns;
            turn.slowest_wave_route_ns = last.longest.reader_io.reader_route_ns;
            turn.slowest_wave_prefix_ns = last.longest.reader_io.reader_prefix_ns;
            turn.slowest_wave_validation_ns = last.longest.reader_io.reader_validation_ns;
            turn.slowest_wave_release_ns = last.longest.reader_io.reader_release_ns;
        }
        for (&turn.phase_ns, last.turn.phase_ns) |*ns, value| ns.* +|= value;
        turn.capture_wait_ns +|= last.turn.capture_wait_ns;
        turn.capture_backoff.add(last.turn.capture_backoff);
        turn.alignment_wait_ns +|= last.turn.alignment_wait_ns;
    }
    if (join_error) |err| return err;
    if (failure) |fault| {
        if (opts.capture_turn) |turn| turn.enter(fault.phase, fault.group);
        return fault.cause;
    }
    if (completed != count) return error.Cancelled;
    if (selection == .refresh) return;
    for (readers) |*entry| {
        if (entry.proof.schema_version != readers[0].proof.schema_version) return error.CatalogGenerationChanged;
    }
}

pub const Options = struct {
    parallel: ?*ParallelCapture = null,
    // Borrowed only during admission. Every lane and retry shares this
    // allowance. The joined cohort takes the balance by value.
    lease_cleanup: ?*LeaseCleanup = null,
    /// Extra primary relations require an overlapping current cut. Their
    /// timestamps are not comparable to this table's logical clock.
    companion: ?Companion = null,
    capture_turn: ?*CaptureQueue.Turn = null,
    /// A bound for aligning physical owners without a logical timeline.
    replay_budget: ?RoutingBudget = null,
    /// Validated by the route owner and ordered exactly like participants.
    minimums: []const u64 = &.{},
    floor_time: ?u128 = null,
    floor_domain: ?[16]u8 = null,
    /// Supplied by the pinned table definition, independently of owner
    /// replies. A replacement set cannot elect its own history.
    required_lineage: ?[16]u8 = null,
    /// Only a complete single-owner partition can use its published
    /// version without coordinating physical overlap with other owners.
    allow_single_publication: bool = false,
    metadata_group_id: u64 = 0,
    metadata_incarnation: ?[32]u8 = null,
    table_id: u64,
    topology_epoch: u64,
    schema_version: ?u32 = null,
    deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,

    const WaitKind = enum { capture, alignment, paced };

    fn pause(self: Options, budget: RoutingBudget, duration: u64, comptime kind: WaitKind, progress: ?ProgressWait, timing: ?*ProgressTiming) !bool {
        const hint = progress orelse {
            try budget.sleepNs(duration);
            return false;
        };
        const start = budget.nowNs();
        if (try hint.wait(hint.ctx, hint.position, duration, timing)) |wake| {
            // Consume the cursor recorded under the original mount lock.
            // Recapture still verifies the full reader. A non-row apply
            // may wake us without advancing that reader's interval and
            // must not immediately earn a second probe of the same cut.
            if (kind == .alignment) if (hint.position_hint) |position| {
                switch (wake) {
                    .applied => |cursor| position.last_retry = @max(position.last_retry, cursor),
                    .replaced => position.last_retry = 0,
                    .unchanged => {},
                }
            };
            const woke = wake != .unchanged;
            if (self.capture_turn) |turn| {
                if (kind == .capture) {
                    turn.capture_parks +|= 1;
                    turn.capture_wakes +|= @intFromBool(woke);
                } else {
                    turn.alignment_parks +|= 1;
                    turn.alignment_wakes +|= @intFromBool(woke);
                }
            }
            return woke;
        }
        // A changed prefix unblocks retry, never admission. No park was
        // registered, so do not count this as a worker notification.
        if (hint.position_hint) |progress_hint| {
            if (kind == .capture) {
                // A failed pin has no admitted interval. A close between
                // that attempt and registration can shorten this wait,
                // but must never consume the alignment reader's hint.
                try self.check();
                try budget.checkpoint();
                if (progress_hint.load(hint.ctx)) |current| if (current > hint.position) return true;
            } else if (progress_hint.advanced(hint.ctx, hint.position)) return true;
        }
        // Owner replacement, budget pressure, and recovery can all make
        // the completion cursor unsuitable. Keep the same retry deadline.
        const left = retryRemaining(duration, start, budget.nowNs());
        if (left > 0) try budget.sleepNs(left);
        return false;
    }

    fn sleep(self: Options, budget: RoutingBudget, duration: u64, comptime kind: WaitKind, progress: ?ProgressWait) !bool {
        const turn = self.capture_turn orelse return self.pause(budget, duration, kind, progress, null);
        if (turn.phase_start == null) return self.pause(budget, duration, kind, progress, null);
        turn.stopPhase();
        const start = time.monotonicNs();
        defer {
            const end = time.monotonicNs();
            const elapsed = end -| start;
            if (kind == .capture) {
                turn.capture_wait_ns +|= elapsed;
            } else {
                turn.alignment_wait_ns +|= elapsed;
                turn.alignment_requested_ns +|= duration;
                turn.alignment_overrun_ns +|= elapsed -| duration;
                if (kind == .paced) turn.alignment_paced_ns +|= elapsed;
            }
            turn.phase_start = end;
        }
        return self.pause(budget, duration, kind, progress, if (kind == .alignment) &turn.alignment_watch else null);
    }

    fn checkDomain(self: Options) !void {
        const id = self.metadata_incarnation orelse return;
        if (self.metadata_group_id == 0 or !@import("antfly_local_sources").metadata_catalog_mutation_stamp.metadata_incarnation.isValid(id))
            return error.CatalogGenerationChanged;
    }

    fn check(self: Options) !void {
        if (self.cancellation) |cancel| if (cancel.isCancelled()) return error.Cancelled;
        if (self.deadline_ns) |deadline| if (time.monotonicNs() >= deadline) return error.Timeout;
    }

    fn retire(self: Options, comptime Pin: type, reader: *Reader(Pin)) void {
        var fallback = LeaseCleanup{ .deadline_ns = self.deadline_ns, .cancellation = self.cancellation };
        releaseReader(Pin, reader, self.lease_cleanup orelse &fallback, if (self.parallel) |pool| pool.width else 1);
    }
};

const visibility_clock = @import("antfly_local_sources").storage_statement_read_fence.timeline;

pub const Proof = struct {
    table_id: u64,
    group_id: u64,
    topology_epoch: u64,
    schema_version: ?u32 = null,
    read_revision: u64,
    target_revision: u64,
    identity_generation: u64,
    // The primary visible at the fence can have a different ordinal
    // generation from a previously published text cut.
    target_identity_generation: ?u64 = null,
    projection_ready: ?bool = null,
    range_digest: ?[32]u8 = null,
    publication: ?[16]u8 = null,
    sequence_domain: ?[16]u8 = null,
    visibility_window: ?visibility_clock.Window = null,
    // Set by the coordinator when a second operator pins the primary at
    // this fence. A prior ranked publication alone cannot cover that pin.
    primary_attached: bool = false,

    fn coversReaders(self: Proof) bool {
        if (self.primary_attached) return self.read_revision == self.target_revision;
        return self.target_revision - self.read_revision <= max_statement_lag;
    }

    // Only a reader at the primary cut can attest to its ordinal domain
    // without a separate observation. Replay can cross an identity reset.
    pub fn fencedIdentity(self: Proof) !u64 {
        if (self.read_revision > self.target_revision) return error.CatalogGenerationChanged;
        if (self.read_revision < self.target_revision)
            return self.target_identity_generation orelse error.CatalogGenerationChanged;
        if (self.target_identity_generation) |target| {
            if (target != self.identity_generation) return error.CatalogGenerationChanged;
        }
        return self.identity_generation;
    }

    fn check(self: Proof, opts: Options, group_id: u64) !void {
        if (self.table_id != opts.table_id or self.group_id != group_id or
            self.topology_epoch != opts.topology_epoch or (opts.schema_version != null and self.schema_version != opts.schema_version) or
            self.read_revision > self.target_revision) return error.CatalogGenerationChanged;
        // A lagging reader is safe on one shard, but individual older cuts
        // need a shared transaction frontier before they can be combined.
        if (opts.required_lineage) |required| {
            const window = self.visibility_window orelse return error.CatalogGenerationChanged;
            if (!std.meta.eql(window.lineage, required)) return error.CatalogGenerationChanged;
        } else if (self.visibility_window != null) {
            // Even unanimous owners cannot substitute a timeline for the
            // catalog's statement identity. Refresh the whole route.
            return error.CatalogGenerationChanged;
        }
        _ = try self.fencedIdentity();
    }
};

/// Backing state belongs to the participant and must remain address-stable.
/// Validation must reject expired, rerouted, or replaced owners.
pub const Fence = struct {
    cleanup_timeout_ms: ?*u32 = null,
    remote: bool = false,
    ptr: *anyopaque,
    validate_fn: *const fn (*anyopaque) anyerror!void,
    release_fn: *const fn (*anyopaque) void,

    fn releaseCaptured(self: Fence) void {
        const timer = @import("antfly_local_sources").api_query_contract.operation_trace.IoTimer.begin();
        self.release_fn(self.ptr);
        timer.end(.reader_release_ns);
    }
};

pub fn Reader(comptime Pin: type) type {
    return struct {
        proof: Proof,
        value: Pin,
        remote: bool = false,
        // Copied only from the original owner under the overlapping fences.
        // A later pin can report a newer freshness target, never a newer cut.
        fenced: ?struct { revision: u64, identity: u64 } = null,
    };
}

/// Local, per-statement scheduling state. A completed apply can race
/// registration of the wake. One immediate repin per observed advance
/// is useful, but a later non-row log entry need not extend the window.
pub const PositionHint = struct {
    load: *const fn (*anyopaque) ?u64,
    last_retry: u64 = 0,
    insufficient_prefix: u64 = 0,

    fn watchAt(self: *const PositionHint, pinned: u64) u64 {
        // Non-row progress can advance the completion cursor without
        // changing this reader's visibility window. After probing it, arm
        // at that cursor so a later close can interrupt the next delay.
        return @max(pinned, self.last_retry);
    }

    fn advanced(self: *PositionHint, ctx: *anyopaque, pinned: u64) bool {
        const current = self.load(ctx) orelse return false;
        if (current <= self.watchAt(pinned)) return false;
        self.last_retry = current;
        return true;
    }

    /// Called only for an optional probe. Record the position *before*
    /// pinning. A close racing capture must still cause another probe.
    fn stationary(self: *PositionHint, ctx: *anyopaque, pinned: u64) bool {
        const current = self.load(ctx) orelse return false;
        if (current == self.watchAt(pinned)) return true;
        if (current > self.watchAt(pinned)) self.last_retry = current;
        return false;
    }
};

const ProgressWait = struct {
    ctx: *anyopaque,
    position_hint: ?*PositionHint,
    position: u64,
    wait: *const fn (*anyopaque, u64, u64, ?*ProgressTiming) anyerror!?ProgressWake,
};

pub fn Participant(comptime Pin: type) type {
    return struct {
        group_id: u64,
        start_key: []const u8 = "",
        end_key: ?[]const u8 = null,
        // A published split can precede installation of the new bounds
        // on its owner. Only the first pin may wait for those bounds.
        opening_range_digest: ?[32]u8 = null,
        ctx: *anyopaque,
        admit: *const fn (*anyopaque) anyerror!void,
        // Only local owners that check routing on capture and prove the
        // frozen prefix again at validation can retry without re-admission.
        recapturable: bool = false,
        // Optional local scheduling hint. Can only defer a redundant
        // capture, never move the interval or attest to a reader.
        position_hint: ?*PositionHint = null,
        wait_position: ?*const fn (*anyopaque, u64, u64, ?*ProgressTiming) anyerror!?ProgressWake = null,
        // Independent remote publications must pin on the owner. Once
        // selected, this path cannot downgrade to an exported fence.
        pin_published: ?*const fn (*anyopaque) anyerror!Reader(Pin) = null,
        validate_interval: ?*const fn (*Pin, u64) anyerror!void = null,
        capture: *const fn (*anyopaque, std.mem.Allocator) anyerror!?Fence,
        pin: *const fn (*anyopaque, std.mem.Allocator, Fence) anyerror!Reader(Pin),

        fn forRefresh(self: @This()) @This() {
            // Once admitted, changed bounds invalidate the entire cut.
            // validateReplacement compares against the original proof.
            var part = self;
            part.opening_range_digest = null;
            return part;
        }
    };
}

pub fn Cohort(comptime Pin: type) type {
    return struct {
        alloc: std.mem.Allocator,
        readers: []Reader(Pin),
        parallel: ?*ParallelCapture = null,
        lease_cleanup: LeaseCleanup = .{},
        revision_domain: ?[16]u8 = null,
        telemetry_statement_id: u128 = 0,
        admission: ?@import("antfly_local_sources").api_query_contract.operation_trace.Admission = null,
        read_time: ?visibility_clock.Time = null,
        /// Every phase must see the entire original cover exactly once.
        /// Validate it once before scoring, then use positional lookups.
        pub fn orderedReaders(self: *@This(), groups: []const u64) ![]Reader(Pin) {
            if (groups.len != self.readers.len) return error.CatalogGenerationChanged;
            for (groups, self.readers) |group, entry| {
                if (group != entry.proof.group_id) return error.CatalogGenerationChanged;
            }
            return self.readers;
        }

        pub fn reader(self: *@This(), group_id: u64) !*Pin {
            for (self.readers) |*entry| if (entry.proof.group_id == group_id) return &entry.value;
            return error.CatalogGenerationChanged;
        }

        /// The response owns its rows after reduction. Detach the readers
        /// before transport backpressure, leaving deferred cleanup harmless.
        pub fn releasePins(self: *@This()) void {
            self.releasePinsUsing(&self.lease_cleanup);
        }

        pub fn releasePinsUsing(self: *@This(), cleanup: *LeaseCleanup) void {
            const readers = self.readers;
            self.readers = &.{};
            releaseReadersWithBudget(Pin, readers, cleanup);
            self.alloc.free(readers);
            if (self.parallel) |pool| pool.destroy();
            self.parallel = null;
        }

        pub fn deinit(self: *@This()) void {
            self.releasePins();
            self.* = undefined;
        }
    };
}

/// Divide one transport allowance among the remaining remote closes.
/// Reassign unused milliseconds on each turn. Even after a scheduler
/// overrun, attempt each close with the minimum nonzero wire timeout:
/// request expiry does not mean an owner's apply fence has expired.
pub const Cleanup = struct {
    const limit_ns = 512 * std.time.ns_per_ms;
    remaining: usize = 0,
    deadline_ns: ?u64 = null,

    pub fn next(self: *@This()) u32 {
        return self.at(time.monotonicNs());
    }

    /// Read-only forks are self-expiring. Repeated aliases can own many
    /// more cursors than fences. Do not extend the deadline by 1 ms per fork.
    pub fn nextLease(self: *@This()) ?u32 {
        const now = time.monotonicNs();
        if (self.deadline_ns) |end| {
            if (end -| now < std.time.ns_per_ms) {
                self.remaining -= 1;
                return null;
            }
        }
        return self.at(now);
    }

    fn at(self: *@This(), now: u64) u32 {
        // A statement can outlive the cleanup slice. The caller's deadline
        // shortens the group allowance but can never grant extra time.
        self.deadline_ns = @min(self.deadline_ns orelse std.math.maxInt(u64), now +| limit_ns);
        const available = (self.deadline_ns.? -| now) / std.time.ns_per_ms;
        const share = available / self.remaining;
        self.remaining -= 1;
        return @intCast(std.math.clamp(share, 1, 100));
    }
};

test "retained read client search cohort shares cleanup across unreachable owners" {
    var budget = Cleanup{ .remaining = 128 };
    var elapsed: u64 = 0;
    while (budget.remaining != 0) {
        const ms = budget.at(elapsed);
        try std.testing.expect(ms >= 1 and ms <= 100);
        elapsed += @as(u64, ms) * std.time.ns_per_ms;
    }
    try std.testing.expectEqual(512 * std.time.ns_per_ms, elapsed);
    budget = .{ .remaining = 8 };
    try std.testing.expectEqual(64, budget.at(0));
    try std.testing.expectEqual(73, budget.at(std.time.ns_per_ms));
    try std.testing.expectEqual(1, budget.at(std.time.ns_per_s));
    budget = .{ .remaining = 8, .deadline_ns = std.time.ns_per_s };
    try std.testing.expectEqual(64, budget.at(0));
    try std.testing.expectEqual(Cleanup.limit_ns, budget.deadline_ns.?);
    budget = .{ .remaining = 8, .deadline_ns = 24 * std.time.ns_per_ms };
    try std.testing.expectEqual(3, budget.at(0));
    try std.testing.expectEqual(1, budget.at(std.time.ns_per_s));
}

/// Immutable leases expire on the owner. A zero allowance means release
/// local resources without attempting transport. Live fences use Cleanup.
/// Reserve before calling a peer so concurrent lanes cannot each spend the
/// full balance. Charge elapsed cleanup time only, excluding query work.
pub const LeaseCleanup = struct {
    deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,
    remaining_ns: std.atomic.Value(u64) = .init(Cleanup.limit_ns),

    pub const Slice = struct {
        start_ns: u64,
        timeout_ms: u32 = 0,
    };

    pub fn begin(self: *LeaseCleanup, remaining: usize) Slice {
        if (self.cancellation) |cancel| if (cancel.isCancelled()) return .{ .start_ns = 0 };
        return self.beginAt(remaining, time.monotonicNs());
    }

    fn beginAt(self: *LeaseCleanup, remaining: usize, now: u64) Slice {
        std.debug.assert(remaining != 0);
        const expired = Slice{ .start_ns = now };
        const until = (self.deadline_ns orelse std.math.maxInt(u64)) -| now;
        var balance = self.remaining_ns.load(.monotonic);
        while (true) {
            const available = @min(until, balance);
            if (available < std.time.ns_per_ms) return expired;
            const ms: u32 = @intCast(std.math.clamp(available / std.time.ns_per_ms / remaining, 1, 100));
            const after = available - @as(u64, ms) * std.time.ns_per_ms;
            balance = self.remaining_ns.cmpxchgWeak(balance, after, .monotonic, .monotonic) orelse
                return .{ .start_ns = now, .timeout_ms = ms };
        }
    }

    pub fn finish(self: *LeaseCleanup, slice: Slice) void {
        if (slice.timeout_ms == 0) return;
        self.finishAt(slice, time.monotonicNs());
    }

    fn finishAt(self: *LeaseCleanup, slice: Slice, now: u64) void {
        if (slice.timeout_ms == 0) return;
        const held = @as(u64, slice.timeout_ms) * std.time.ns_per_ms;
        const elapsed = now -| slice.start_ns;
        if (elapsed < held) {
            _ = self.remaining_ns.fetchAdd(held - elapsed, .monotonic);
        } else if (elapsed > held) {
            // A transport or scheduler overrun also consumes the allowance.
            var balance = self.remaining_ns.load(.monotonic);
            while (balance != 0)
                balance = self.remaining_ns.cmpxchgWeak(balance, balance -| (elapsed - held), .monotonic, .monotonic) orelse break;
        }
    }
};

test "retained read client search cohort shares one immutable cleanup allowance across retries and owners" {
    const ms = std.time.ns_per_ms;
    for ([_]u64{ 0, ms - 1, ms, 5 * ms, 96 * ms, 800 * ms }) |left| {
        var budget = LeaseCleanup{ .deadline_ns = left };
        var elapsed: u64 = 0;
        for (0..16) |i| {
            const slice = budget.beginAt(16 - i, elapsed);
            try std.testing.expect(slice.timeout_ms <= 100);
            elapsed += @as(u64, slice.timeout_ms) * ms;
            budget.finishAt(slice, elapsed);
        }
        try std.testing.expectEqual(@min(left / ms * ms, Cleanup.limit_ns), elapsed);
        try std.testing.expectEqual(0, budget.beginAt(1, elapsed).timeout_ms);
    }

    // Reserve four independent lanes at once. A later retry can only
    // borrow unused time, including when the native clock is near its end.
    const end = std.math.maxInt(u64);
    const start = end - 8 * ms;
    var budget = LeaseCleanup{ .deadline_ns = end };
    var reservations: [4]LeaseCleanup.Slice = undefined;
    for (&reservations, 0..) |*slice, i| {
        slice.* = budget.beginAt(4 - i, start);
        try std.testing.expectEqual(2, slice.timeout_ms);
    }
    try std.testing.expectEqual(0, budget.beginAt(1, start).timeout_ms);
    for (reservations) |slice| budget.finishAt(slice, start + ms);
    const retry = budget.beginAt(1, start + ms);
    try std.testing.expectEqual(4, retry.timeout_ms);
    budget.finishAt(retry, end);
    try std.testing.expectEqual(0, budget.remaining_ns.load(.monotonic));

    var delayed: LeaseCleanup = .{};
    const first = delayed.beginAt(1, 0);
    delayed.finishAt(first, 500 * ms);
    const last = delayed.beginAt(1, 500 * ms);
    try std.testing.expectEqual(12, last.timeout_ms);
    delayed.finishAt(last, 600 * ms);
    try std.testing.expectEqual(0, delayed.beginAt(1, 600 * ms).timeout_ms);
}

fn releaseReader(comptime Pin: type, reader: *Reader(Pin), budget: *LeaseCleanup, remaining: usize) void {
    if (@hasDecl(Pin, "setCleanupTimeout")) {
        if (reader.remote) {
            const share = budget.begin(remaining);
            defer budget.finish(share);
            reader.value.setCleanupTimeout(share.timeout_ms);
            reader.value.deinit();
            return;
        }
    }
    reader.value.deinit();
}

fn releaseReaders(comptime Pin: type, readers: []Reader(Pin)) void {
    var budget: LeaseCleanup = .{};
    releaseReadersWithBudget(Pin, readers, &budget);
}

fn releaseReadersWithBudget(comptime Pin: type, readers: []Reader(Pin), budget: *LeaseCleanup) void {
    // Remote close may wait on transport. Retire local versions first,
    // including a partially pinned cohort on cancellation or proof failure.
    // Only the independent location flag survives deinit of the pin.
    var remaining: usize = 0;
    for (readers) |*entry| remaining += @intFromBool(entry.remote);
    inline for (.{ false, true }) |remote| {
        var i = readers.len;
        while (i > 0) {
            i -= 1;
            if (readers[i].remote != remote) continue;
            releaseReader(Pin, &readers[i], budget, remaining);
            if (remote) remaining -= 1;
        }
    }
}

test "retained read client search cohort retires local versions before remote close" {
    const Pin = struct {
        id: u8,
        log: *[4]u8,
        n: *usize,

        fn deinit(self: *@This()) void {
            self.log[self.n.*] = self.id;
            self.n.* += 1;
            self.* = undefined;
        }
    };
    var order: [4]u8 = undefined;
    var n: usize = 0;
    var readers: [4]Reader(Pin) = undefined;
    for (&readers, 0..) |*entry, i| entry.* = .{
        .proof = undefined,
        .remote = i % 2 == 1,
        .value = .{ .id = @intCast(i), .log = &order, .n = &n },
    };
    releaseReaders(Pin, &readers);
    try std.testing.expectEqual(4, n);
    try std.testing.expectEqualSlices(u8, &.{ 2, 0, 3, 1 }, &order);
}

test "retained read client search cohort expires immutable replacements and cancels between closes without skipping fences" {
    const Record = struct {
        signal: std.atomic.Value(bool) = .init(false),
        released: usize = 0,
        calls: usize = 0,
        fence_ms: u32 = 0,
        fences: usize = 0,

        fn releaseFence(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.fences += 1;
        }
    };
    const Pin = struct {
        record: *Record,
        timeout_ms: ?u32 = null,

        pub fn setCleanupTimeout(self: *@This(), ms: u32) void {
            self.timeout_ms = ms;
        }
        pub fn deinit(self: *@This()) void {
            self.record.released += 1;
            if (self.timeout_ms.? > 0) {
                self.record.calls += 1;
                self.record.signal.store(true, .release);
            }
        }
    };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |expired| {
        var record: Record = .{};
        var cleanup = LeaseCleanup{ .cancellation = .fromAtomic(&record.signal), .deadline_ns = if (expired) 0 else null };
        const opts = Options{ .table_id = 7, .topology_epoch = 2, .lease_cleanup = &cleanup };
        const readers = try a.alloc(Reader(Pin), 16);
        const original = Reader(Pin){
            .proof = .{ .table_id = 7, .topology_epoch = 2, .group_id = 1, .identity_generation = 1, .read_revision = 1, .target_revision = 1 },
            .remote = true,
            .value = .{ .record = &record },
        };
        @memset(readers, original);
        var rejected = original;
        rejected.proof.schema_version = 2;
        const result = installReplacement(Pin, &readers[0], rejected, opts);
        try installReplacement(Pin, &readers[0], original, opts);
        var cohort = Cohort(Pin){ .alloc = a, .readers = readers, .lease_cleanup = cleanup };
        cohort.releasePins();
        cohort.deinit();
        try std.testing.expectError(error.CatalogGenerationChanged, result);
        try std.testing.expectEqual(@as(usize, if (expired) 0 else 1), record.calls);
        try std.testing.expectEqual(18, record.released);

        var storage = [_]Fence{.{ .remote = true, .ptr = &record, .cleanup_timeout_ms = &record.fence_ms, .validate_fn = undefined, .release_fn = Record.releaseFence }};
        var fences = FenceBatch{ .slots = &storage, .held = 1 };
        fences.release();
        try std.testing.expectEqual(1, record.fences);
        try std.testing.expect(record.fence_ms > 0 and record.fence_ms <= 100);
    }
}

fn checkCover(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), opts: Options) !void {
    if (participants.len == 0) return error.CatalogGenerationChanged;
    var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer seen.deinit(alloc);
    var expected: ?[]const u8 = "";
    for (participants) |part| {
        try opts.check();
        if (part.group_id == 0 or !std.mem.eql(u8, part.start_key, expected orelse return error.CatalogGenerationChanged))
            return error.CatalogGenerationChanged;
        if (part.end_key) |end| if (std.mem.order(u8, part.start_key, end) != .lt) return error.CatalogGenerationChanged;
        if ((try seen.getOrPut(alloc, part.group_id)).found_existing) return error.CatalogGenerationChanged;
        expected = part.end_key;
    }
    if (expected != null) return error.CatalogGenerationChanged;
}

/// Every successful pin is independently usable after the fences drop.
/// On all exits drop the fences before retiring any pinned readers.
pub fn acquire(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), opts: Options) !Cohort(Pin) {
    try opts.check();
    try opts.checkDomain();
    try checkCover(Pin, alloc, participants, opts);
    return acquireChecked(Pin, alloc, participants, opts);
}

/// A prepared all-ranges route is already a catalog proof of coverage.
/// Compact catalog routes omit key boundaries. Require the exact ordered
/// owner set from that route instead of synthesizing key intervals.
pub fn acquireRouted(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), groups: []const u64, opts: Options) !Cohort(Pin) {
    try opts.check();
    try opts.checkDomain();
    if (groups.len == 0 or groups.len != participants.len) return error.CatalogGenerationChanged;
    var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer seen.deinit(alloc);
    for (groups, participants) |group, participant| {
        try opts.check();
        if (group == 0 or group != participant.group_id or (try seen.getOrPut(alloc, group)).found_existing) return error.CatalogGenerationChanged;
    }
    // Ordinary reads never propose metadata or sample owner placement
    // for later readers. Only storage can advance durable visibility.
    return acquireChecked(Pin, alloc, participants, opts);
}

/// One cleanup order and one remote timeout budget across all relations.
pub const FenceBatch = struct {
    slots: []Fence,
    held: usize = 0,

    pub fn append(self: *@This(), fence: Fence) void {
        self.slots[self.held] = fence;
        self.held += 1;
    }

    pub fn release(self: *@This()) void {
        releaseFences(self.slots, &self.held);
    }
};

fn releaseFences(fences: []Fence, held: *usize) void {
    // Never hold a local apply fence across a remote cleanup RPC.
    const count = held.*;
    held.* = 0;
    if (count == 0) return;
    var budget = Cleanup{};
    for (fences[0..count]) |fence| budget.remaining += @intFromBool(fence.remote);
    for ([_]bool{ false, true }) |remote| {
        var i = count;
        while (i != 0) {
            i -= 1;
            const fence = fences[i];
            if (fence.remote != remote) continue;
            if (remote) {
                const ms = budget.next();
                if (fence.cleanup_timeout_ms) |slot| slot.* = ms;
            }
            fence.release_fn(fence.ptr);
        }
    }
}

// Until a replicated position covers all query-visible mutations, a
// derived sequence belongs to a physical primary. A higher local sequence
// on a different replica cannot satisfy it. Keep this distinct from the
// logical catalog domain and from a process-local publication.
fn sequenceDomain(opts: Options, readers: anytype) ?[16]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    // A physical replay floor is meaningful only in the history that
    // issued it. Keep physical and timeline-backed token domains distinct.
    if (readers[0].proof.visibility_window) |window| {
        hash.update("antfly.statement.timeline-sequences.v1");
        hash.update(&window.lineage);
    } else hash.update("antfly.statement.local-sequences.v1");
    if (revisionDomain(opts.metadata_group_id, opts.metadata_incarnation, opts.table_id, opts.topology_epoch)) |logical| {
        hash.update(&.{1});
        hash.update(&logical);
    } else {
        hash.update(&.{0});
    }
    for (readers) |entry| {
        const proof = entry.proof;
        const primary = proof.sequence_domain orelse return null;
        const range = proof.range_digest orelse return null;
        for ([_]u64{ proof.table_id, proof.topology_epoch, proof.group_id }) |n| {
            var buf: [8]u8 = undefined;
            std.mem.writeInt(u64, &buf, n, .big);
            hash.update(&buf);
        }
        hash.update(&primary);
        hash.update(&range);
    }
    var result: [16]u8 = undefined;
    hash.final(&result);
    return result;
}

// The windows belong to readers that have already been pinned and
// validated. Intersect their coverage after releasing every fence. A gap
// requires a new intersection proof after any substitution.
fn commonInstant(readers: anytype, opts: Options) !?visibility_clock.Time {
    var pins: visibility_clock.PinnedIntersection = .{};
    for (readers) |entry| {
        try opts.check();
        const proof = entry.proof;
        const window = proof.visibility_window orelse return error.CatalogGenerationChanged;
        const domain = proof.sequence_domain orelse return error.CatalogGenerationChanged;
        if (proof.publication == null or proof.range_digest == null) return error.CatalogGenerationChanged;
        pins.include(window, domain, proof.coversReaders()) catch return error.CatalogGenerationChanged;
    }
    return pins.latest(opts.floor_time orelse 0);
}

fn acquireChecked(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), requested: Options) !Cohort(Pin) {
    var local_cleanup = LeaseCleanup{ .deadline_ns = requested.deadline_ns, .cancellation = requested.cancellation };
    var opts = requested;
    const cleanup = requested.lease_cleanup orelse &local_cleanup;
    opts.lease_cleanup = cleanup;
    if (opts.floor_time != null and (opts.required_lineage == null or opts.minimums.len != 0)) return error.InvalidQueryRequest;
    if (opts.minimums.len != 0 and opts.minimums.len != participants.len) return error.InvalidQueryRequest;
    // All pins, including overlap fallback and replacement readers, can
    // later participate in the same fanout. Keep their allocator stable.
    const pin_alloc = if (opts.parallel) |pool| pool.memory.allocator() else alloc;
    const readers = try alloc.alloc(Reader(Pin), participants.len);
    errdefer alloc.free(readers);
    var pinned: usize = 0;
    errdefer releaseReadersWithBudget(Pin, readers[0..pinned], cleanup);
    // With immutable local owners, prove overlap using the primary
    // mutation epoch. Every pin precedes every validation. If no primary
    // changed in its interval, all primary cuts coexisted at the last pin.
    // Replacing a pin invalidates every earlier interval proof.
    // Contention is transient. Give the simultaneous capture one turn,
    // then allow interval proofs again if it failed to acquire all owners.
    const overlap = if (opts.capture_turn) |turn| blk: {
        defer turn.prefer_overlap_once = false;
        break :blk turn.require_overlap or turn.prefer_overlap_once;
    } else false;
    const intervals = opts.required_lineage == null and opts.companion == null and
        !overlap and
        opts.deadline_ns != null and participants.len > 1 and for (participants) |part|
    {
        if (part.validate_interval == null) break false;
    } else true;
    const independent = intervals or (opts.required_lineage != null and opts.companion == null);
    const parallel = if (independent and participants.len > 1) opts.parallel else null;
    const capture_start = if (independent and opts.required_lineage != null and opts.replay_budget != null)
        opts.replay_budget.?.nowNs()
    else
        0;
    if (parallel == null and (!independent or intervals)) {
        for (participants) |part| {
            try opts.check();
            if (opts.capture_turn) |turn| turn.enter(.admit, part.group_id);
            try part.admit(part.ctx);
        }
    }
    if (independent) {
        if (parallel) |pool| {
            try captureIndependentWindows(Pin, .{ .open = &pinned }, participants, readers, opts, pool);
        } else {
            for (participants, readers) |part, *entry| {
                try opts.check();
                entry.* = try captureWindow(Pin, alloc, part, opts, intervals, !intervals);
                pinned += 1;
                if (entry.proof.schema_version != readers[0].proof.schema_version) return error.CatalogGenerationChanged;
            }
        }
        if (intervals) {
            // Only a full lap after the latest capture proves overlap.
            // Charge the whole invalidated lap against a budget of N
            // extra checks. Even a moving last shard costs at most 2N
            // checks before falling back to simultaneous fencing.
            var index: usize = 0;
            var verified: usize = 0;
            var remaining = readers.len;
            while (verified < readers.len) : (index = (index + 1) % readers.len) {
                try opts.check();
                if (opts.replay_budget) |budget| try budget.checkpoint();
                const part = participants[index];
                const entry = &readers[index];
                if (opts.capture_turn) |turn| turn.enter(.validate, part.group_id);
                part.validate_interval.?(&entry.value, opts.deadline_ns.?) catch |err| {
                    if (err == error.Backpressured and remaining > verified) {
                        remaining -= verified + 1;
                        if (opts.capture_turn) |turn| turn.interval_repins +|= 1;
                        try replaceReader(Pin, alloc, part, entry, opts, true);
                        verified = 0;
                        continue;
                    }
                    if (opts.capture_turn) |turn| switch (err) {
                        error.SqlStatementSnapshotRequired, error.Backpressured => {
                            if (err == error.SqlStatementSnapshotRequired)
                                turn.require_overlap = true
                            else
                                turn.prefer_overlap_once = true;
                            return error.Backpressured;
                        },
                        else => {},
                    };
                    return err;
                };
                verified += 1;
            }
        }
        try opts.check();
    } else {
        // Physical positions and independent table clocks require an overlapping cut.
        const extra = if (opts.companion) |secondary| secondary.fence_count else 0;
        const slots = try alloc.alloc(Fence, participants.len + extra);
        defer alloc.free(slots);
        var batch = FenceBatch{ .slots = slots };
        defer batch.release();
        const fences = slots[0..participants.len];
        // Repeating N successful ReadIndex calls on every try-lock miss
        // starves wide local reads during startup. Retain only the original
        // admission within this request. A retry starts with no fences,
        // pins, remote preparations, or previously observed proofs.
        const recapture = opts.replay_budget != null and opts.companion == null and
            for (participants) |part| {
                if (!part.recapturable) break false;
            } else true;
        var retries: u8 = 0;
        capture: while (true) {
            for (participants) |part| {
                try opts.check();
                if (opts.capture_turn) |turn| turn.enter(.fence, part.group_id);
                const acquired = part.capture(part.ctx, pin_alloc) catch |err| switch (err) {
                    error.ReadUnavailable => if (recapture) blk: {
                        if (opts.capture_turn) |turn| turn.prefix_misses +|= 1;
                        break :blk null;
                    } else return err,
                    else => return err,
                };
                if (acquired) |fence| {
                    batch.append(fence);
                    continue;
                }
                if (opts.capture_turn) |turn| turn.fence_misses +|= 1;
                if (!recapture or retries == 8) return error.Backpressured;
                batch.release();
                try opts.check();
                _ = try opts.sleep(opts.replay_budget.?, std.time.ns_per_ms, .capture, null);
                retries += 1;
                continue :capture;
            }
            break;
        }
        for (participants, fences, readers) |part, fence, *entry| {
            try opts.check();
            if (opts.capture_turn) |turn| turn.enter(.pin, part.group_id);
            entry.* = try part.pin(part.ctx, pin_alloc, fence);
            entry.remote = fence.remote;
            pinned += 1;
            try entry.proof.check(opts, part.group_id);
            if (entry.proof.schema_version != readers[0].proof.schema_version) return error.CatalogGenerationChanged;
        }
        if (opts.companion) |secondary| {
            // Never substitute a historical left publication for a fresh
            // right relation. Drop every fence before waiting for replay.
            try opts.check();
            for (readers) |entry| if (entry.proof.read_revision != entry.proof.target_revision)
                return error.IndexRebuilding;
            try secondary.capture(secondary.ptr, &batch);
        }
        for (participants, fences) |part, fence| {
            try opts.check();
            if (opts.capture_turn) |turn| turn.enter(.validate, part.group_id);
            try fence.validate_fn(fence.ptr);
        }
        try opts.check();
        batch.release();
    }
    // Replay, durable proof lookup and query execution are independent.
    if (opts.capture_turn) |turn| {
        turn.enter(.visibility, 0);
        turn.leave();
    }
    // Validate the complete logical proof before classifying freshness.
    // Even a caught-up owner may contain a partially resolved decision.
    const versioned = opts.required_lineage != null;
    var selected = if (versioned) try commonInstant(readers, opts) else null;
    const domain = sequenceDomain(opts, readers);
    if (opts.minimums.len != 0 and (domain == null or !std.meta.eql(domain, opts.floor_domain)))
        return error.InvalidQueryRequest;
    if (versioned) {
        for (opts.minimums, 0..) |floor, i| {
            if (readers[i].proof.read_revision < floor) return error.StatementFloorPending;
        }
        try opts.check();
        // A companion was pinned under the original overlapping fences.
        // Replacing only one relation would break that statement boundary.
        if (selected == null and opts.companion == null and opts.replay_budget != null)
            selected = try alignWindows(Pin, alloc, participants, readers, opts, capture_start);
        try opts.check();
        if (opts.floor_time) |floor| {
            const instant = selected orelse return error.StatementFloorPending;
            if (@backingInt(instant) < floor) return error.StatementFloorPending;
        }
        return .{ .alloc = alloc, .readers = readers, .lease_cleanup = cleanup.*, .revision_domain = domain, .read_time = selected orelse return error.IndexRebuilding };
    }

    // Without a shared timeline only the primary versions captured by
    // this statement's overlapping fences are comparable. Earlier queries
    // and metadata archives cannot certify a different version vector.
    for (readers) |*entry| {
        entry.fenced = .{
            .revision = entry.proof.target_revision,
            .identity = try entry.proof.fencedIdentity(),
        };
    }
    if (try requiresPhysicalAlignment(readers, opts)) try alignAtFence(Pin, alloc, participants, readers, opts);
    try opts.check();
    return .{ .alloc = alloc, .readers = readers, .lease_cleanup = cleanup.*, .revision_domain = domain };
}

/// Each logical window is proven independently. Losing the final
/// owner's try-lock or frozen prefix cannot invalidate earlier windows.
/// Only re-admit after repin has released the fence and rejected reader.
fn captureAttempt(comptime Pin: type, alloc: std.mem.Allocator, part: Participant(Pin), opts: Options, defer_proof: bool, admit: bool) !Reader(Pin) {
    if (admit) {
        if (opts.capture_turn) |turn| turn.enter(.admit, part.group_id);
        try part.admit(part.ctx);
        try opts.check();
    }
    // Validate owner and prefix first. A displaced leader must return
    // to route discovery even if its local bounds have also changed.
    var reader = try repin(Pin, alloc, part, opts, defer_proof);
    if (part.opening_range_digest) |expected| {
        errdefer opts.retire(Pin, &reader);
        const actual = reader.proof.range_digest orelse return error.CatalogGenerationChanged;
        if (!std.mem.eql(u8, &actual, &expected)) {
            if (opts.capture_turn) |turn| turn.enter(.validate, part.group_id);
            // A stale range must not mask a malformed close proof.
            // Only a complete cohort may use the selected instant.
            _ = try commonInstant(&[_]Reader(Pin){reader}, opts);
            return error.StatementBoundsDisplaced;
        }
    }
    return reader;
}

// Pace attempts from start to start. Work spent acquiring owners, pinning
// and validating counts toward the stride. Use only the routing clock here,
// keeping the request deadline in its original clock domain.
fn retryRemaining(stride: u64, start: u64, now: u64) u64 {
    return stride -| (now -| start);
}

test "retained read client search cohort attributes only unambiguous worker conflicts" {
    const cursor = CaptureConflict.cursor();
    var pauses = CaptureBackoff{};
    pauses.note(CaptureConflict.observedSince(cursor), 37);
    CaptureConflict.record(.replay_mutation);
    pauses.note(CaptureConflict.observedSince(cursor), 11);
    CaptureConflict.record(.primary_capture);
    pauses.note(CaptureConflict.observedSince(cursor), 43);
    var other: CaptureBackoff = .{};
    other.note(.owner_registry, 2);
    other.note(.primary_mutation, 3);
    other.note(.pin_prefix, 5);
    other.note(.transaction, 17);
    pauses.add(other);
    try std.testing.expectEqualDeep(CaptureBackoff{ .registry = 2, .primary = 3, .pin = 5, .replay = 11 }, pauses);
}

test "retained read client search cohort counts work against retry cadence" {
    const us = std.time.ns_per_us;
    const stride = 2 * std.time.ns_per_ms;
    try std.testing.expectEqual(stride, retryRemaining(stride, 10 * us, 9 * us));
    try std.testing.expectEqual(1300 * us, retryRemaining(stride, 10 * us, 710 * us));
    try std.testing.expectEqual(0, retryRemaining(stride, 10 * us, 2010 * us));
    try std.testing.expectEqual(0, retryRemaining(stride, 10 * us, 3010 * us));
}

// Admission and proof acquisition spend one bounded attempt budget.
// Transient owner pressure can be local to one range. A changed route,
// denial, or ambiguous remote operation still unwinds the entire cohort.
const WindowRetry = struct {
    changed_bounds: bool = false,
    retries: u4 = 0,
    readmit: bool = false,
    prefix: enum { fresh, missed, reprobed } = .fresh,
    resume_ns: u64 = 0,
    pin_position: u64 = 0,
    conflict: ?CaptureConflict = null,

    // A null result defers this owner only. The caller can make progress
    // on other owners before the next attempt. Never retain a fence, pin
    // in construction or a reference to the previous lane's turn here.
    fn step(self: *@This(), comptime Pin: type, alloc: std.mem.Allocator, part: Participant(Pin), opts: Options, defer_proof: bool, initial_admission: bool) !?Reader(Pin) {
        const budget = opts.replay_budget orelse return captureAttempt(Pin, alloc, part, opts, defer_proof, initial_admission) catch |err|
            return if (err == error.PublishedOwnerDisplaced or err == error.StatementBoundsDisplaced) error.ReadUnavailable else err;
        const turn = opts.capture_turn.?;
        try opts.check();
        try budget.checkpoint();
        if (self.retries != 0) {
            const left = self.resume_ns -| budget.nowNs();
            if (left != 0) {
                const progress: ?ProgressWait = if (self.pin_position != 0 and part.wait_position != null) .{
                    .ctx = part.ctx,
                    .position_hint = part.position_hint,
                    .position = self.pin_position,
                    .wait = part.wait_position.?,
                } else null;
                const before = turn.capture_wait_ns;
                defer turn.capture_backoff.note(self.conflict, turn.capture_wait_ns -| before);
                _ = try opts.sleep(budget, left, .capture, progress);
                try opts.check();
                try budget.checkpoint();
            }
            turn.window_retries +|= 1;
        }
        const start = budget.nowNs();
        const admit = if (self.retries == 0) initial_admission else self.readmit;
        if (part.position_hint) |hint| hint.insufficient_prefix = 0;
        const cursor = if (turn.phase_start != null) CaptureConflict.cursor() else null;
        return captureAttempt(Pin, alloc, part, opts, defer_proof, admit) catch |failure| {
            // Let one remount finish. If a second validated reader still
            // covers a different range, reconsider the entire routing cut.
            const err = if (failure == error.StatementBoundsDisplaced and !self.changed_bounds) blk: {
                self.changed_bounds = true;
                break :blk error.ReadUnavailable;
            } else failure;
            self.conflict = if (cursor) |prior| CaptureConflict.observedSince(prior) else null;
            turn.capture_failures[@backingInt(turn.phase)] +|= 1;
            // Keep the same split as the overlapping fence path. Empty or
            // busy captures count as misses. ReadUnavailable is the subset
            // that could not establish a readable prefix. An owner remount
            // or a failure after capture is a separate event.
            if (turn.phase == .fence and (err == error.Backpressured or err == error.ReadUnavailable)) {
                turn.fence_misses +|= 1;
                if (err == error.ReadUnavailable) turn.prefix_misses +|= 1;
            }
            // A newly displaced local leader cannot make progress by
            // re-admitting its old route. Return to owner discovery before
            // any pin escapes. Busy mounts and ambiguous replies retain
            // their ordinary handling.
            if (err == error.PublishedOwnerDisplaced and turn.phase == .fence)
                return error.ReadUnavailable;
            if (turn.phase == .admit and opts.required_lineage == null) return err;
            const remount = err == error.StorageReadTemporarilyUnavailable and
                (turn.phase == .admit or turn.phase == .fence);
            if (self.retries == 11 or (!remount and err != error.ReadUnavailable and err != error.Backpressured)) return err;
            const now = budget.nowNs();
            const delay = @as(u64, std.time.ns_per_ms) << @min(self.retries, 3);
            const wait = retryRemaining(delay, start, now);
            if (budget.deadline_ns) |end| if (end -| now <= wait) return err;
            if (opts.deadline_ns) |end| if (end -| time.monotonicNs() <= wait) return err;
            // Only a local owner that rechecks its route on capture may
            // reuse admission, and only before a pin or remount.
            self.readmit = remount or !part.recapturable or turn.phase != .fence;
            // A transient local conflict need not repeat a quorum read.
            // A prefix that stays unavailable can require apply or gap
            // repair. A frozen capture cannot do that work. After releasing
            // its fences, let the owner repeat admission once within this
            // window. Keep the original route, floor and retry budget.
            if (!self.readmit and failure == error.ReadUnavailable and opts.required_lineage != null) {
                switch (self.prefix) {
                    .fresh => self.prefix = .missed,
                    .missed => {
                        self.prefix = .reprobed;
                        self.readmit = true;
                    },
                    .reprobed => {},
                }
            }
            self.resume_ns = now +| wait;
            // The native reader can outrun its owner's completed prefix.
            // Prefer the prefix observed by the failed pin. Apply can finish
            // during fence release. Sampling only afterwards would park on
            // the new value until another write or the cooldown expires.
            // Other failures still take a best-effort sample after release.
            self.pin_position = 0;
            if (wait != 0 and turn.phase == .pin and err == error.ReadUnavailable and
                !defer_proof and opts.required_lineage != null and opts.companion == null and
                opts.floor_time == null and opts.minimums.len == 0 and part.wait_position != null)
            {
                if (part.position_hint) |hint| self.pin_position = if (hint.insufficient_prefix != 0)
                    hint.insufficient_prefix
                else
                    hint.load(part.ctx) orelse 0;
            }
            self.retries += 1;
            return null;
        };
    }
};

fn captureWindow(comptime Pin: type, alloc: std.mem.Allocator, part: Participant(Pin), opts: Options, defer_proof: bool, initial_admission: bool) !Reader(Pin) {
    var local_turn: CaptureQueue.Turn = .{};
    var config = opts;
    config.capture_turn = opts.capture_turn orelse &local_turn;
    var retry: WindowRetry = .{};
    while (true) {
        if (try retry.step(Pin, alloc, part, config, defer_proof, initial_admission)) |reader| return reader;
    }
}

fn replaceReader(comptime Pin: type, alloc: std.mem.Allocator, part: Participant(Pin), entry: *Reader(Pin), opts: Options, defer_proof: bool) !void {
    const replacement = try captureWindow(Pin, alloc, part.forRefresh(), opts, defer_proof, !defer_proof and !part.recapturable);
    try installReplacement(Pin, entry, replacement, opts);
}

fn installReplacement(comptime Pin: type, entry: *Reader(Pin), issued: Reader(Pin), opts: Options) !void {
    var replacement = issued;
    errdefer opts.retire(Pin, &replacement);
    try validateReplacement(Pin, entry.proof, &replacement);
    opts.retire(Pin, entry);
    entry.* = replacement;
}

fn validateReplacement(comptime Pin: type, prior: Proof, replacement: *Reader(Pin)) !void {
    const next = replacement.proof;
    if (!std.meta.eql(next.sequence_domain, prior.sequence_domain) or
        !std.meta.eql(next.range_digest, prior.range_digest) or
        !std.meta.eql(next.publication, prior.publication) or
        next.primary_attached != prior.primary_attached or next.schema_version != prior.schema_version or next.target_revision < prior.target_revision)
        return error.CatalogGenerationChanged;
    if (next.read_revision < prior.read_revision) return error.IndexRebuilding;
}

// Only inspect already validated windows. This summary determines which
// owners to revisit and how long to wait. Only commonInstant can admit a cut.
const Alignment = struct {
    lower: u128,
    upper: u128 = std.math.maxInt(u128),
    max_upper: u128 = 0,
    limiting: usize = 0,
    blocked: usize = 0,
    slot: usize = 0,
    group: u64 = 0,
    lag: u64 = 0,
    empty: usize = 0,
    replay: usize = 0,

    fn inspect(readers: anytype, floor: u128) Alignment {
        var result: Alignment = .{ .lower = floor };
        for (readers, 0..) |entry, slot| {
            const proof = entry.proof;
            const window = proof.visibility_window.?;
            const lag = proof.target_revision - proof.read_revision;
            const upper = std.mem.readInt(u128, &window.upper, .big);
            result.max_upper = @max(result.max_upper, upper);
            if (upper == 0) {
                result.empty += 1;
                if (result.empty > 1) continue;
            } else if (!proof.coversReaders()) {
                result.replay += 1;
                if (result.empty != 0 or lag <= result.lag) continue;
            } else {
                result.lower = @max(result.lower, std.mem.readInt(u128, &window.since, .big));
                if (result.empty != 0 or result.replay != 0 or upper > result.upper) continue;
                if (result.limiting != 0 and upper == result.upper) {
                    result.limiting += 1;
                    continue;
                }
                result.limiting = 1;
            }
            result.group = proof.group_id;
            result.slot = slot;
            result.upper = upper;
            result.lag = lag;
        }
        // since is only final after inspecting every owner. Count the
        // same set that alignWindows would revisit, including owners at
        // the exclusive upper boundary. This is a scheduling hint only.
        if (result.empty != 0 or result.replay != 0 or result.upper <= result.lower) {
            for (readers) |entry| {
                if (!entry.proof.coversReaders() or std.mem.readInt(u128, &entry.proof.visibility_window.?.upper, .big) <= result.lower)
                    result.blocked += 1;
            }
        }
        return result;
    }

    // A ready primary with a disjoint upper bound cannot join this
    // statement until ordered apply advances. Wait on one limiting owner.
    // All peers still require ordinary recapture and interval validation.
    fn progressWait(self: *Alignment, parts: anytype, readers: anytype, opts: Options) ?ProgressWait {
        if (self.empty != 0 or self.replay != 0 or self.upper > self.lower or
            opts.floor_time != null or opts.minimums.len != 0) return null;
        // inspect picked the first owner at this minimum. A remote owner
        // or a lagging index may tie with a primary we can actually watch.
        // Couple the wake to that slot so only it bypasses a stationary hint.
        var left = self.limiting;
        for (self.slot..readers.len) |i| {
            const proof = readers[i].proof;
            const window = proof.visibility_window.?;
            if (std.mem.readInt(u128, &window.upper, .big) != self.upper) continue;
            const part = parts[i];
            if (proof.target_revision == proof.read_revision and window.applied_position != 0 and part.wait_position != null) {
                self.slot = i;
                self.group = proof.group_id;
                self.lag = 0;
                const pinned = window.applied_position;
                const position = if (part.position_hint) |hint| hint.watchAt(pinned) else pinned;
                return .{ .ctx = part.ctx, .position_hint = part.position_hint, .position = position, .wait = part.wait_position.? };
            }
            left -= 1;
            if (left == 0) break;
        }
        return null;
    }

    // Only a tighter bottleneck earns shorter waits. A moving primary
    // target, unrelated apply callbacks and owner rotation do not count.
    fn improved(now: Alignment, best: Alignment) bool {
        if (now.empty != best.empty) return now.empty < best.empty;
        if (now.empty != 0) return false;
        if (now.replay != best.replay) return now.replay < best.replay;
        if (now.replay != 0) return now.lag < best.lag;
        // A slow owner can keep the minimum fixed while other ranges
        // close in waves. Reward a smaller outstanding set, then fewer
        // ties at the minimum. Rotation cannot reset the best count.
        if (now.lower > best.lower) return false;
        if (now.upper != best.upper) return now.upper > best.upper;
        if (now.blocked != best.blocked) return now.blocked < best.blocked;
        return now.limiting < best.limiting;
    }
};

const AlignmentPace = struct {
    const ceiling = 25 * std.time.ns_per_ms;

    const initial_grace = 2 * ceiling;
    const max_grace = 32 * ceiling;

    // A stalled owner may need our leases to drain. After a full release,
    // allow slower closes a longer selective window under the same deadline.
    // A fixed grace shorter than the close interval can starve a hot shard.
    fn yieldCohort(self: *const AlignmentPace, round: Alignment, turn: ?*CaptureQueue.Turn) bool {
        const grace = if (turn) |t| t.alignment_grace_ns else max_grace;
        if (self.idle_ns < grace or round.improved(self.best orelse return false)) return false;
        if (turn) |t| {
            t.alignment_grace_ns = @min(grace * 2, max_grace);
            t.alignment_yields +|= 1;
            t.alignment_yield_owners +|= round.blocked;
        }
        return true;
    }

    idle_ns: u64 = 0,
    best: ?Alignment = null,
    delay: u64 = std.time.ns_per_ms,

    last_probe: ?u64 = null,

    fn allowHint(self: *AlignmentPace, floor: ?u128, remaining: u64, start: u64, end: u64, woke: bool) bool {
        // An early wake on one owner does not require reopening its
        // stationary peers. At the ceiling, bound that deferral by real
        // elapsed time even if a busy group keeps generating early wakes.
        if (floor != null or remaining <= ceiling) return false;
        if (self.delay < ceiling) return true;
        if (self.last_probe == null) self.last_probe = start;
        if (woke and end -| self.last_probe.? < ceiling) return true;
        self.last_probe = end;
        return false;
    }

    fn next(self: *AlignmentPace, round: Alignment) u64 {
        if (self.best) |best| {
            if (!round.improved(best)) {
                self.delay = @min(self.delay * 2, ceiling);
                self.idle_ns += self.delay;
                return self.delay;
            }
            self.delay = @max(self.delay / 2, std.time.ns_per_ms);
        }
        self.best = round;
        self.idle_ns = self.delay;
        return self.delay;
    }
};

/// A busy range can advance on every new acquisition while an idle
/// range closes just behind it. Keep the busy reader. Only durable
/// logical intervals permit this, never a physical fence.
/// No fence spans a wait. Each active lane holds at most one extra
/// reader regardless of the number of incompatible shards.
fn alignWindows(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), readers: []Reader(Pin), opts: Options, capture_start: u64) !?visibility_clock.Time {
    const budget = opts.replay_budget.?;
    var previous_start = capture_start;
    var pace: AlignmentPace = .{};
    var unspent_ns: u64 = 0;
    var reported_disjoint = false;
    var local_indexes: [64]usize = undefined;
    const indexes = if (opts.parallel != null and participants.len > local_indexes.len)
        try alloc.alloc(usize, participants.len)
    else
        local_indexes[0..];
    defer if (indexes.len > local_indexes.len) alloc.free(indexes);
    for (0..128) |_| {
        try opts.check();
        budget.checkpoint() catch |err| return if (err == error.CatalogRoutingSnapshotTimeout) error.IndexRebuilding else err;
        const floor = opts.floor_time orelse 0;
        var round = Alignment.inspect(readers, floor);
        // No shard has reached the requested floor. Release all pins.
        if (opts.floor_time != null and round.max_upper <= floor) return error.StatementFloorPending;
        // A non-row apply can wake the watch without advancing visibility.
        // Throttle repeated remote probes only until the original cadence
        // boundary. An early probe must not push the next one further out.
        const paced = unspent_ns != 0 and !round.improved(pace.best.?);
        const progress = if (paced) null else round.progressWait(participants, readers, opts);
        if (opts.capture_turn) |turn| {
            // The fault ladder releases delivery only once the original
            // statement observes incompatible windows. No key or request
            // payload is emitted, even in a qualification build.
            if (comptime @hasDecl(@import("root"), "statement_terminal_trace") and @import("root").statement_terminal_trace) {
                if (!reported_disjoint and round.empty == 0 and round.replay == 0 and round.upper <= round.lower and
                    opts.floor_time == null and std.c.getenv("ANTFLY_TEST_HOLD_PARTICIPANT_RECOVERY") != null)
                {
                    reported_disjoint = true;
                    std.debug.print("statement_alignment waiting_for_visibility disjoint\n", .{});
                }
            }
            turn.alignment_rounds +|= 1;
            turn.waiting_group = round.group;
            turn.waiting_lower = round.lower;
            turn.waiting_upper = round.upper;
            turn.waiting_lag = round.lag;
        }
        // Return through the normal cohort unwind. The caller drops
        // structural admission too, and retains the original deadline.
        if (pace.yieldCohort(round, opts.capture_turn)) return null;
        const now = budget.nowNs();
        // Charge the unused part back once when resuming a stride. Repinning
        // and validation since the wake count toward the time already spent.
        const stride = if (paced) unspent_ns else pace.next(round);
        if (paced) pace.idle_ns += stride;
        var wait = retryRemaining(stride, previous_start, now);
        if (budget.deadline_ns) |end| wait = @min(wait, end -| now);
        if (opts.deadline_ns) |end| wait = @min(wait, end -| time.monotonicNs());
        const woke = wait != 0 and if (paced)
            try opts.sleep(budget, wait, .paced, null)
        else
            try opts.sleep(budget, wait, .alignment, progress);
        try opts.check();
        previous_start = budget.nowNs();
        // next() accounts for the planned cadence. Early notifications
        // must not exhaust the idle grace while this cohort is progressing.
        unspent_ns = if (woke) retryRemaining(wait, now, previous_start) else 0;
        pace.idle_ns -|= unspent_ns;
        var remaining: u64 = std.math.maxInt(u64);
        if (budget.deadline_ns) |end| remaining = end -| previous_start;
        if (opts.deadline_ns) |end| remaining = @min(remaining, end -| time.monotonicNs());
        const allow_hint = opts.minimums.len == 0 and pace.allowHint(opts.floor_time, remaining, now, previous_start, woke);
        const parallel = opts.parallel;
        var count: usize = 0;
        var replaced = false;
        for (participants, readers, 0..) |part, *entry, index| {
            const prior = entry.proof;
            const upper = std.mem.readInt(u128, &prior.visibility_window.?.upper, .big);
            const lag = prior.target_revision - prior.read_revision;
            if (prior.coversReaders() and upper > round.lower) continue;
            try opts.check();
            try budget.checkpoint();
            // A disjoint, caught-up primary cannot close further without
            // another apply. Replay can change a lagging view in place.
            // Never postpone empty views, explicit minimums, or the full
            // probe at the pacing ceiling, even with a stale hint.
            // Ordered apply can signal just before the prefix cache updates.
            // Give that owner one ordinary capture, including proof validation.
            if (allow_hint and !(woke and index == round.slot) and lag == 0 and upper != 0) {
                if (part.position_hint) |position| {
                    const applied = prior.visibility_window.?.applied_position;
                    if (applied != 0 and position.stationary(part.ctx, applied)) {
                        if (opts.capture_turn) |turn| turn.alignment_unchanged +|= 1;
                        continue;
                    }
                }
            }
            replaced = true;
            if (opts.capture_turn) |turn| {
                turn.enter(.replay, part.group_id);
                turn.alignment_repins +|= 1;
                turn.window_retries +|= 1;
                if (upper == 0) {
                    turn.alignment_empty +|= 1;
                } else if (!prior.coversReaders()) {
                    turn.alignment_replay_lag +|= 1;
                } else if (upper <= floor) {
                    turn.alignment_floor +|= 1;
                } else {
                    turn.alignment_disjoint +|= 1;
                }
            }
            if (parallel != null) {
                indexes[count] = index;
                count += 1;
            } else {
                try replaceReader(Pin, alloc, part, entry, opts, false);
            }
        }
        if (count == 1) {
            const i = indexes[0];
            try opts.check();
            try replaceReader(Pin, parallel.?.memory.allocator(), participants[i], &readers[i], opts, false);
        } else if (count != 0) {
            try captureIndependentWindows(Pin, .{ .refresh = indexes[0..count] }, participants, readers, opts, parallel.?);
        }
        if (!replaced) continue;
        if (opts.capture_turn) |turn| turn.enter(.visibility, 0);
        if (try commonInstant(readers, opts)) |instant| return instant;
    }
    return null;
}

fn requiresPhysicalAlignment(readers: anytype, opts: Options) !bool {
    var lagging = false;
    for (readers, 0..) |entry, i| {
        const p = entry.proof;
        const floor = if (opts.minimums.len == 0) 0 else opts.minimums[i];
        if (p.target_revision < floor) return error.StatementFloorPending;
        if (p.read_revision == p.target_revision) continue;
        if (readers.len == 1 and opts.allow_single_publication and opts.companion == null and
            p.publication != null and p.range_digest != null and p.read_revision >= floor and
            p.coversReaders()) continue;
        lagging = true;
    }
    return lagging;
}

/// The validated, overlapping fences establish one exact primary vector.
/// A later pin can join that cut only at the *original* target, even if
/// newer writes committed in the meantime. Never combine arbitrary local
/// watermarks. The previous cohort remains owned until each swap succeeds.
fn alignAtFence(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), readers: []Reader(Pin), opts: Options) !void {
    const budget = opts.replay_budget orelse return error.IndexRebuilding;
    var pending: usize = 0;
    for (readers) |entry| {
        if (entry.proof.read_revision == entry.proof.target_revision) continue;
        if (entry.proof.publication == null or entry.proof.range_digest == null) return error.IndexRebuilding;
        pending += 1;
    }
    if (pending == 0) return;
    var delay: u64 = std.time.ns_per_ms;
    // The request deadline and an independent attempt bound both apply.
    // Retain at most one extra reader while replacing a lagging component.
    for (0..128) |_| {
        try opts.check();
        budget.checkpoint() catch |err| return if (err == error.CatalogRoutingSnapshotTimeout) error.IndexRebuilding else err;
        var wait = delay;
        if (budget.deadline_ns) |end| wait = @min(wait, end -| budget.nowNs());
        if (opts.deadline_ns) |end| wait = @min(wait, end -| time.monotonicNs());
        if (wait > 0) _ = try opts.sleep(budget, wait, .alignment, null);
        delay = @min(delay * 2, 25 * std.time.ns_per_ms);
        for (participants, readers) |part, *entry| {
            const original = entry.fenced orelse return error.CatalogGenerationChanged;
            const target = original.revision;
            if (entry.proof.read_revision == target) continue;
            try opts.check();
            budget.checkpoint() catch |err| return if (err == error.CatalogRoutingSnapshotTimeout) error.IndexRebuilding else err;
            // Prefer a native pair retained by the original owner. Replay
            // may already have replaced its latest published generation.
            if (try consumeReservation(Pin, entry, target)) {
                pending -= 1;
                continue;
            }
            // An exact reservation already owns the original primary.
            // Reopening the busy owner here would race the next write and
            // throw away all the other fenced shards. The producer signals
            // a retired reservation through alignReserved. Waiting shares
            // the statement deadline, cancellation and replay budget.
            if (comptime @hasDecl(Pin, "hasReservation")) {
                if (entry.value.hasReservation()) continue;
            }
            if (opts.capture_turn) |turn| turn.enter(.replay, part.group_id);
            try part.admit(part.ctx);
            var replacement = try repin(Pin, alloc, part, opts, false);
            var transferred = false;
            defer if (!transferred) opts.retire(Pin, &replacement);
            const next = replacement.proof;
            const prior = entry.proof;
            if (next.publication == null or next.range_digest == null or
                !std.meta.eql(next.sequence_domain, prior.sequence_domain) or
                !std.mem.eql(u8, &next.publication.?, &prior.publication.?) or
                !std.mem.eql(u8, &next.range_digest.?, &prior.range_digest.?) or
                next.primary_attached != prior.primary_attached or next.schema_version != prior.schema_version or next.target_revision < target)
                return error.IndexRebuilding;
            // Reaching the old target is insufficient if the replacement
            // brought a newer primary attachment. Only the reservation on
            // the original pair may still complete that cut.
            if (next.read_revision > target or (next.read_revision == target and !next.coversReaders())) {
                if (!try consumeReservation(Pin, entry, target)) return error.IndexRebuilding;
                pending -= 1;
                continue;
            }
            if (next.read_revision != target) continue;
            if (next.identity_generation != original.identity)
                return error.IndexRebuilding;
            replacement.fenced = original;
            opts.retire(Pin, entry);
            entry.* = replacement;
            transferred = true;
            pending -= 1;
        }
        if (pending == 0) return;
    }
    return error.IndexRebuilding;
}

fn consumeReservation(comptime Pin: type, entry: *Reader(Pin), target: u64) !bool {
    if (comptime !@hasDecl(Pin, "alignReserved")) return false;
    if (!try entry.value.alignReserved()) return false;
    const identity = entry.value.identity();
    if (entry.value.revision() != target or identity !=
        (try entry.proof.fencedIdentity())) return error.CatalogGenerationChanged;
    entry.proof.visibility_window = null;
    entry.proof.read_revision = target;
    entry.proof.identity_generation = identity;
    return true;
}

fn repin(comptime Pin: type, parent: std.mem.Allocator, part: Participant(Pin), opts: Options, defer_proof: bool) !Reader(Pin) {
    const alloc = if (opts.parallel) |pool| pool.memory.allocator() else parent;
    var pinned: ?Reader(Pin) = null;
    errdefer if (pinned) |*entry| opts.retire(Pin, entry);
    if (opts.capture_turn) |turn| turn.enter(.fence, part.group_id);
    if (part.pin_published) |capture| {
        if (defer_proof or opts.required_lineage == null or opts.companion != null) return error.CatalogGenerationChanged;
        pinned = try capture(part.ctx);
        try pinned.?.proof.check(opts, part.group_id);
        try opts.check();
        return pinned.?;
    }
    const fence = (try part.capture(part.ctx, alloc)) orelse return error.Backpressured;
    var held = true;
    defer if (held) fence.releaseCaptured();
    try opts.check();
    if (opts.capture_turn) |turn| turn.enter(.pin, part.group_id);
    pinned = try part.pin(part.ctx, alloc, fence);
    pinned.?.remote = fence.remote;
    try pinned.?.proof.check(opts, part.group_id);
    if (defer_proof) {
        if (fence.remote or part.validate_interval == null) return error.SqlStatementSnapshotRequired;
        return pinned.?;
    }
    if (opts.capture_turn) |turn| turn.enter(.validate, part.group_id);
    // A bound logical interval needs proof of its immutable completed
    // prefix, not equality with the current commit tip. Do not wait for
    // quorum while holding a mutation fence. Physical cuts, companions
    // and owners lacking retained proof still require frozen validation.
    if (comptime @hasDecl(Pin, "supportsRetainedAdmission")) {
        if (opts.required_lineage != null and opts.companion == null and opts.deadline_ns != null and
            part.recapturable and !fence.remote and pinned.?.proof.visibility_window != null and
            pinned.?.value.supportsRetainedAdmission())
        {
            fence.releaseCaptured();
            held = false;
            try pinned.?.value.validateRetainedAdmission(opts.deadline_ns.?);
            try opts.check();
            return pinned.?;
        }
    }
    try fence.validate_fn(fence.ptr);
    try opts.check();
    return pinned.?;
}

const Fixture = struct {
    independent: bool = false,
    successor: ?*CaptureQueue.Turn = null,
    changed: enum { none, missing, replaced, identity, bounds } = .none,
    width: usize = 2,
    admitted: usize = 0,
    held: usize = 0,
    pinned: usize = 0,
    total_pins: usize = 0,
    validated: usize = 0,
    omit_window: ?usize = null,
    windows: ?[2]visibility_clock.Window = null,
    next_idle: ?visibility_clock.Window = null,
    idle_id: u64 = 4,
    displaced: usize = 0,
    unavailable_fence: bool = false,
    remount: bool = false,
    busy_pin: bool = false,
    miss_one_fence: bool = false,
    retained_check: bool = false,
    interval_check: bool = false,
    interval_fault: enum { none, persistent, remount } = .none,
    signal: std.atomic.Value(bool) = .init(false),
    alignment: enum { none, recover, overtake, replace, cancel, lost } = .none,
    fault: enum { none, busy, stale, split, lost, cancel, ahead, fail_pin } = .none,

    const options: Options = .{ .table_id = 7, .topology_epoch = 8, .schema_version = 9 };
    const Pin = struct {
        state: *Fixture,
        revision: u64,

        pub fn supportsRetainedAdmission(self: *const @This()) bool {
            return self.state.retained_check;
        }
        pub fn validateRetainedAdmission(self: *@This(), deadline: u64) !void {
            try std.testing.expectEqual(std.math.maxInt(u64), deadline);
            try std.testing.expectEqual(0, self.state.held);
            try std.testing.expectEqual(self.state.validated + 1, self.state.pinned);
            self.state.validated += 1;
            if (self.state.fault == .lost and self.state.validated == 2) return error.NotLeader;
        }

        pub fn deinit(self: *@This()) void {
            std.debug.assert(self.state.held == 0);
            self.state.pinned -= 1;
        }
    };

    const Owner = struct {
        state: *Fixture,
        id: u64,
        initial: ?u64 = null,
        expected_allocator: ?std.mem.Allocator = null,
        lag: u64 = 1,
        primary_attached: bool = false,
        delayed: usize = 0,
        hint: PositionHint = .{ .load = currentPosition },
        stationary: usize = 0,
        probed: usize = 0,

        fn currentPosition(raw: *anyopaque) ?u64 {
            const owner = get(raw);
            owner.probed += 1;
            return if (owner.probed <= owner.stationary) 6 else null;
        }

        fn get(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
        fn admit(ptr: *anyopaque) !void {
            const state = get(ptr).state;
            try std.testing.expectEqual(0, state.held);
            state.admitted += 1;
        }
        fn denyOnReadmission(ptr: *anyopaque) !void {
            const owner = Fixture.Owner.get(ptr);
            try Fixture.Owner.admit(ptr);
            if (owner.delayed != 0) return error.PermissionDenied;
        }
        fn stalledPrefix(ptr: *anyopaque, alloc: std.mem.Allocator) !?Fence {
            const owner = Fixture.Owner.get(ptr);
            const state = owner.state;
            try std.testing.expectEqual(0, state.held);
            try std.testing.expectEqual(state.width - 1, state.pinned);
            // Two misses require a new admission, then apply remains
            // behind for two more attempts. Only this owner may re-admit.
            try std.testing.expectEqual(state.width + @as(usize, @intFromBool(owner.delayed >= 2)), state.admitted);
            if (owner.delayed < 4) {
                owner.delayed += 1;
                CaptureConflict.record(.owner_registry);
                return error.ReadUnavailable;
            }
            state.displaced += 1;
            return capture(ptr, alloc);
        }
        fn capture(ptr: *anyopaque, _: std.mem.Allocator) !?Fence {
            const state = get(ptr).state;
            if (!state.interval_check and state.validated >= state.width) {
                if (state.successor) |next| try std.testing.expect(next.ready(false));
                try std.testing.expect(state.alignment != .none);
                try std.testing.expectEqual(0, state.held);
            } else {
                const admitted = if (state.independent and !state.interval_check) state.pinned + 1 else state.width;
                try std.testing.expectEqual(admitted + state.displaced, state.admitted);
            }
            if (state.independent) {
                try std.testing.expectEqual(0, state.held);
                // Validation counts replacements too. A successful swap
                // keeps only one pin per participant between attempts.
                if (!state.interval_check) try std.testing.expectEqual(@min(state.validated, state.width), state.pinned);
            }
            if (state.unavailable_fence and state.validated == 1) {
                state.unavailable_fence = false;
                CaptureConflict.record(.owner_registry);
                if (state.remount) {
                    state.displaced += 1;
                    return error.StorageReadTemporarilyUnavailable;
                }
                return error.ReadUnavailable;
            }
            if (state.miss_one_fence and state.held == 1) {
                state.miss_one_fence = false;
                return null;
            }
            if (state.fault == .busy and state.held == 1) return null;
            state.held += 1;
            return .{ .ptr = ptr, .release_fn = release, .validate_fn = validate };
        }
        fn validate(ptr: *anyopaque) !void {
            const state = get(ptr).state;
            if (!state.interval_check and state.validated >= state.width) {
                try std.testing.expectEqual(1, state.held);
                try std.testing.expectEqual(state.width + 1, state.pinned);
                state.validated += 1;
                if (state.alignment == .lost) return error.ReadUnavailable;
                return;
            }
            try std.testing.expectEqual(if (state.independent) @as(usize, 1) else state.width, state.held);
            try std.testing.expectEqual(if (state.independent) state.validated + 1 else state.width, state.pinned);
            state.validated += 1;
            if (state.independent and state.next_idle != null and state.validated == 2 and state.displaced == 0) {
                state.displaced += 1;
                state.validated -= 1;
                return error.ReadUnavailable;
            }
            if (state.fault == .lost and state.validated == 2) return error.ReadUnavailable;
        }
        fn release(ptr: *anyopaque) void {
            get(ptr).state.held -= 1;
        }
        fn pin(ptr: *anyopaque, pin_alloc: std.mem.Allocator, fence: Fence) !Reader(Pin) {
            const owner = get(ptr);
            if (owner.expected_allocator) |expected| {
                try std.testing.expect(expected.ptr == pin_alloc.ptr);
                try std.testing.expect(expected.vtable == pin_alloc.vtable);
            }
            const state = owner.state;
            try std.testing.expectEqual(ptr, fence.ptr);
            const reacquiring = !state.interval_check and state.validated >= state.width;
            try std.testing.expectEqual(@as(usize, if (reacquiring or state.independent) 1 else state.width), state.held);
            if (state.busy_pin and state.pinned == 1 and state.displaced == 0) {
                CaptureConflict.record(.pin_native);
                state.displaced += 1;
                return error.Backpressured;
            }
            const revision = owner.initial orelse owner.id * 123;
            var proof: Proof = .{ .table_id = 7, .group_id = owner.id, .topology_epoch = 8, .schema_version = 9, .read_revision = revision, .target_revision = revision, .identity_generation = owner.id };
            proof.primary_attached = owner.primary_attached;
            proof.publication = @splat(@intCast(owner.id));
            proof.sequence_domain = @splat(@intCast(owner.id));
            if (state.interval_check and state.pinned == state.width) {
                try std.testing.expectEqual(4, owner.id);
                proof.read_revision += 1;
                proof.target_revision += 1;
                if (state.interval_fault == .remount) proof.sequence_domain = @splat(99);
            }
            if (state.windows) |pair| {
                if (reacquiring) {
                    try std.testing.expectEqual(state.idle_id, owner.id);
                    proof.visibility_window = state.next_idle;
                } else proof.visibility_window = if (state.omit_window == state.pinned) null else pair[state.pinned];
            }
            proof.range_digest = @splat(@intCast(owner.id));
            if (state.pinned == 0) switch (state.changed) {
                .none => {},
                .missing => proof.publication = null,
                .replaced => proof.publication = @splat(42),
                .bounds => proof.range_digest = @splat(42),
                .identity => proof.identity_generation += 1,
            };
            if (state.pinned == 1) switch (state.fault) {
                .stale => {
                    proof.target_revision += 1;
                    proof.target_identity_generation = proof.identity_generation;
                },
                .ahead => proof.read_revision += 1,
                .split => proof.topology_epoch += 1,
                .fail_pin => return error.OutOfMemory,
                .cancel => state.signal.store(true, .release),
                else => {},
            };
            if (state.alignment != .none) {
                proof.target_revision += owner.lag;
                proof.target_identity_generation = proof.target_revision + 1000;
                proof.identity_generation = proof.read_revision + 1000;
                if (reacquiring) {
                    // The primary moved on. Only the previous exact target
                    // can join the first acquisition.
                    if (owner.delayed == 0) {
                        proof.read_revision += owner.lag;
                    } else {
                        owner.delayed -= 1;
                    }
                    proof.target_revision += 1;
                    proof.identity_generation = proof.read_revision + 1000;
                    proof.target_identity_generation = proof.target_revision + 1000;
                    switch (state.alignment) {
                        .overtake => {
                            proof.read_revision += 1;
                            proof.identity_generation = proof.target_identity_generation.?;
                        },
                        .replace => proof.publication = @splat(0xaa),
                        .cancel => state.signal.store(true, .release),
                        else => {},
                    }
                }
            }
            state.pinned += 1;
            state.total_pins += 1;
            return .{ .value = .{ .state = state, .revision = proof.read_revision }, .proof = proof };
        }
        fn participant(self: *@This(), from: []const u8, to: ?[]const u8) Participant(Pin) {
            return .{ .ctx = self, .group_id = self.id, .start_key = from, .end_key = to, .admit = admit, .capture = capture, .pin = pin };
        }
    };

    fn run(state: *Fixture, alloc: std.mem.Allocator) !void {
        var left: Owner = .{ .state = state, .id = 10 };
        var right: Owner = .{ .state = state, .id = 4 };
        var opts = options;
        if (state.windows != null) {
            state.independent = true;
            opts.required_lineage = @splat(1);
        }
        opts.cancellation = .fromAtomic(&state.signal);
        var cohort = try acquire(Pin, alloc, &.{ left.participant("", "m"), right.participant("m", null) }, opts);
        defer cohort.deinit();
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(2, state.validated);
        if (state.windows != null) for (cohort.readers) |reader| try std.testing.expect(reader.fenced == null);
        if (state.windows != null) try std.testing.expectEqual(@backingInt(visibility_clock.Time.tick(8)) - 1, @backingInt(cohort.read_time orelse return error.MissingVisibility));
        try std.testing.expectEqual(1230, (try cohort.reader(10)).revision);
        try std.testing.expectEqual(492, (try cohort.reader(4)).revision);
        try std.testing.expectError(error.CatalogGenerationChanged, cohort.reader(999));
    }
};

test "retained read client search cohort retries only a fully local fence pass before pinning" {
    var state = Fixture{ .miss_one_fence = true };
    var left = Fixture.Owner{ .state = &state, .id = 10 };
    var right = Fixture.Owner{ .state = &state, .id = 4 };
    var parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
    var opts = Fixture.options;
    opts.replay_budget = .init(null);
    parts[0].recapturable = true;
    try std.testing.expectError(error.Backpressured, acquire(Fixture.Pin, std.testing.allocator, &parts, opts));
    try std.testing.expectEqual(0, state.held);
    try std.testing.expectEqual(0, state.pinned);
    state = .{ .miss_one_fence = true };
    parts[1].recapturable = true;
    var cohort = try acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
    defer cohort.deinit();
    try std.testing.expectEqual(2, state.admitted);
    try std.testing.expectEqual(2, state.validated);
    try std.testing.expectEqual(0, state.held);
    try std.testing.expectEqual(2, state.pinned);
}

test "retained read client search cohort reuses local admission only before pinning" {
    const Scenario = enum { busy_pin, transient, remount, stalled, denied };
    for (std.enums.values(Scenario)) |scenario| {
        const busy_pin = scenario == .busy_pin;
        const remount = scenario == .remount;
        const stalled = scenario == .stalled or scenario == .denied;
        const T = visibility_clock.Time;
        var state = Fixture{ .independent = true, .busy_pin = busy_pin, .remount = remount, .unavailable_fence = !busy_pin and !stalled, .windows = .{
            visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(8), .upper = T.tick(10) }, 5, 6),
            visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(9) }, 42, 42),
        } };
        var first = Fixture.Owner{ .state = &state, .id = 10 };
        var second = Fixture.Owner{ .state = &state, .id = 4 };
        var parts = [_]Participant(Fixture.Pin){ first.participant("", "m"), second.participant("m", null) };
        parts[1].recapturable = true;
        if (stalled) parts[1].capture = Fixture.Owner.stalledPrefix;
        if (scenario == .denied) parts[1].admit = Fixture.Owner.denyOnReadmission;
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        if (stalled) opts.floor_time = @backingInt(T.tick(8));
        opts.replay_budget = .init(null);
        var turn: CaptureQueue.Turn = .{ .phase_start = time.monotonicNs() };
        opts.capture_turn = &turn;
        const result = acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
        if (scenario == .denied) {
            try std.testing.expectError(error.PermissionDenied, result);
            turn.stopPhase();
            try std.testing.expectEqual(2, turn.window_retries);
            try std.testing.expectEqual(2, turn.prefix_misses);
            try std.testing.expectEqual(3, state.admitted);
            try std.testing.expectEqual(1, state.total_pins);
            try std.testing.expectEqual(0, state.held);
            try std.testing.expectEqual(0, state.pinned);
            continue;
        }
        {
            var cohort = try result;
            defer cohort.deinit();
            try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(cohort.read_time.?));
            try std.testing.expectEqual(2, state.pinned);
            try std.testing.expectEqual(0, state.held);
        }
        turn.stopPhase();
        const expected: CaptureBackoff = if (busy_pin) .{ .pin = turn.capture_wait_ns } else .{ .registry = turn.capture_wait_ns };
        try std.testing.expectEqualDeep(expected, turn.capture_backoff);
        const failures: usize = if (stalled) 4 else 1;
        try std.testing.expectEqual(failures, turn.window_retries);
        try std.testing.expectEqual(0, turn.alignment_repins);
        try std.testing.expectEqual(failures, turn.capture_failures[@backingInt(if (busy_pin) CaptureQueue.Turn.Phase.pin else CaptureQueue.Turn.Phase.fence)]);
        const failed_prefix: usize = if (busy_pin or remount) 0 else failures;
        try std.testing.expectEqual(failed_prefix, turn.fence_misses);
        try std.testing.expectEqual(failed_prefix, turn.prefix_misses);
        try std.testing.expectEqual(@as(usize, if (busy_pin or remount or stalled) 3 else 2), state.admitted);
        try std.testing.expectEqual(2, state.validated);
        try std.testing.expectEqual(0, state.pinned);
    }
}

test "retained read client search cohort refreshes a stalled local prefix once without losing other pins" {
    const Scenario = enum { recover, unavailable, busy };
    const Test = struct {
        fn admit(raw: *anyopaque) !void {
            const owner = Fixture.Owner.get(raw);
            if (owner.state.admitted == 2) {
                // A vote arrived between the first quorum read and capture.
                // Only another admission can drive the prefix forward.
                try std.testing.expectEqual(@as(usize, if (owner.state.fault == .none) 3 else 2), owner.probed);
                owner.state.displaced += 1;
            }
            try Fixture.Owner.admit(raw);
        }

        fn capture(raw: *anyopaque, a: std.mem.Allocator) !?Fence {
            const owner = Fixture.Owner.get(raw);
            const state = owner.state;
            try std.testing.expectEqual(1, state.pinned);
            try std.testing.expectEqual(0, state.held);
            owner.probed += 1;
            // Interleave a busy capture between two prefix misses.
            // It consumes a retry without advancing or resetting the prefix.
            if (state.fault == .busy or (state.fault == .none and owner.probed == 2)) return null;
            if (state.admitted == 2 or state.fault == .lost) return error.ReadUnavailable;
            return Fixture.Owner.capture(raw, a);
        }
    };

    for ([_]Scenario{ .recover, .unavailable, .busy }) |scenario| {
        const T = visibility_clock.Time;
        var state = Fixture{ .independent = true, .windows = .{
            visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(8), .upper = T.tick(10) }, 5, 6),
            visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(9) }, 42, 42),
        } };
        state.fault = switch (scenario) {
            .recover => .none,
            .unavailable => .lost,
            .busy => .busy,
        };
        var first = Fixture.Owner{ .state = &state, .id = 10 };
        var second = Fixture.Owner{ .state = &state, .id = 4 };
        var parts = [_]Participant(Fixture.Pin){ first.participant("", "m"), second.participant("m", null) };
        parts[1].recapturable = true;
        parts[1].admit = Test.admit;
        parts[1].capture = Test.capture;
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        opts.replay_budget = .init(null);
        var turn: CaptureQueue.Turn = .{};
        opts.capture_turn = &turn;
        if (scenario == .recover) {
            var cohort = try acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
            defer cohort.deinit();
            try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(cohort.read_time.?));
            try std.testing.expectEqual(2, state.validated);
            try std.testing.expectEqual(2, state.total_pins);
            try std.testing.expectEqual(3, turn.window_retries);
            try std.testing.expectEqual(3, turn.fence_misses);
            try std.testing.expectEqual(2, turn.prefix_misses);
        } else {
            const expected = if (scenario == .busy) error.Backpressured else error.ReadUnavailable;
            try std.testing.expectError(expected, acquire(Fixture.Pin, std.testing.allocator, &parts, opts));
            try std.testing.expectEqual(1, state.total_pins);
            try std.testing.expectEqual(11, turn.window_retries);
            try std.testing.expectEqual(@as(usize, if (scenario == .busy) 0 else 12), turn.prefix_misses);
        }
        try std.testing.expectEqual(@as(usize, if (scenario == .busy) 2 else 3), state.admitted);
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
    }
}

test "retained read client search cohort only rewards progress of limiting windows" {
    const T = visibility_clock.Time;
    const W = visibility_clock.Window;
    const empty = W.init(@splat(1), @splat(2), .{ .since = T.tick(0), .upper = T.tick(0) }, 1, 1);
    const early = W.init(@splat(1), @splat(2), .{ .since = T.tick(2), .upper = T.tick(4) }, 2, 2);
    const later = W.init(@splat(1), @splat(2), .{ .since = T.tick(2), .upper = T.tick(5) }, 3, 3);
    const stride = std.time.ns_per_ms;
    var owners: [2]struct { proof: Proof } = undefined;
    for (&owners, 0..) |*owner, i| {
        owner.proof = .{
            .table_id = 7,
            .group_id = i + 1,
            .topology_epoch = 8,
            .read_revision = 1,
            .target_revision = 1,
            .identity_generation = 1,
            .visibility_window = later,
        };
    }
    var pace: AlignmentPace = .{};
    const floor = @backingInt(T.tick(8));
    owners[0].proof.visibility_window = empty;
    try std.testing.expectEqual(stride, pace.next(Alignment.inspect(&owners, floor)));
    owners[1].proof.target_revision = max_statement_lag + 3;
    const stalled = Alignment.inspect(&owners, floor);
    try std.testing.expectEqual(1, stalled.group);
    try std.testing.expectEqual(2 * stride, pace.next(stalled));
    owners[0].proof.visibility_window = early;
    const replay = Alignment.inspect(&owners, floor);
    try std.testing.expectEqual(2, replay.group);
    try std.testing.expectEqual(stride, pace.next(replay));
    try std.testing.expectEqual(2 * stride, pace.next(replay));
    owners[1].proof.read_revision += 1;
    try std.testing.expectEqual(stride, pace.next(Alignment.inspect(&owners, floor)));
    owners[1].proof.read_revision += 1;
    const limiting = Alignment.inspect(&owners, floor);
    try std.testing.expectEqual(1, limiting.group);
    try std.testing.expectEqual(stride, pace.next(limiting));
    try std.testing.expectEqual(2 * stride, pace.next(limiting));
    owners[0].proof.visibility_window = later;
    try std.testing.expectEqual(4 * stride, pace.next(Alignment.inspect(&owners, @backingInt(T.tick(9)))));
    try std.testing.expectEqual(2 * stride, pace.next(Alignment.inspect(&owners, floor)));
    // Repeating the same gain cannot continually reset the backoff.
    try std.testing.expectEqual(4 * stride, pace.next(limiting));
    try std.testing.expectEqual(8 * stride, pace.next(Alignment.inspect(&owners, floor)));
    for (0..20) |_| _ = pace.next(limiting);
    try std.testing.expectEqual(25 * stride, pace.delay);
}

test "retained read client search cohort recognizes partial advances of a tied frontier" {
    const T = visibility_clock.Time;
    const W = visibility_clock.Window;
    const early = W.init(@splat(1), @splat(2), .{ .since = T.tick(2), .upper = T.tick(4) }, 2, 2);
    const current = W.init(@splat(1), @splat(2), .{ .since = T.tick(8), .upper = T.tick(10) }, 3, 3);
    const ms = std.time.ns_per_ms;
    var owners: [16]struct { proof: Proof } = undefined;
    for (&owners, 0..) |*owner, index| {
        owner.proof = .{
            .table_id = 7,
            .group_id = index + 1,
            .topology_epoch = 8,
            .read_revision = 1,
            .target_revision = 1,
            .identity_generation = 1,
            .visibility_window = if (index < 4) current else early,
        };
    }
    var pace: AlignmentPace = .{};
    var turn: CaptureQueue.Turn = .{};
    var previous: usize = 12;
    for ([_]usize{ 12, 8, 4, 1 }) |left| {
        for (owners[4 + left .. 4 + previous]) |*owner| owner.proof.visibility_window = current;
        const round = Alignment.inspect(&owners, 0);
        try std.testing.expectEqual(left, round.limiting);
        try std.testing.expectEqual(@backingInt(T.tick(4)), round.upper);
        try std.testing.expect(!pace.yieldCohort(round, &turn));
        try std.testing.expectEqual(ms, pace.next(round));
        try std.testing.expectEqual(2 * ms, pace.next(round));
        previous = left;
    }
    // Returning to the same minimum at a different owner is not progress.
    owners[4].proof.visibility_window = current;
    owners[9].proof.visibility_window = early;
    try std.testing.expectEqual(4 * ms, pace.next(Alignment.inspect(&owners, 0)));
    owners[1].proof.visibility_window = early;
    try std.testing.expectEqual(8 * ms, pace.next(Alignment.inspect(&owners, 0)));
    owners[1].proof.visibility_window = current;
    try std.testing.expectEqual(16 * ms, pace.next(Alignment.inspect(&owners, 0)));
    try std.testing.expectEqual(AlignmentPace.ceiling, pace.next(Alignment.inspect(&owners, 0)));
    try std.testing.expect(pace.yieldCohort(Alignment.inspect(&owners, 0), &turn));

    const higher_floor = Alignment.inspect(&owners, @backingInt(T.tick(9)));
    owners[1].proof.visibility_window = early;
    try std.testing.expect(!higher_floor.improved(Alignment.inspect(&owners, 0)));
}

test "retained read client search cohort keeps a fixed cut as unequal upper bounds cross it" {
    const T = visibility_clock.Time;
    const W = visibility_clock.Window;
    const hot = W.init(@splat(1), @splat(2), .{ .since = T.tick(100), .upper = T.tick(110) }, 20, 20);
    var owners: [16]struct { proof: Proof } = undefined;
    for (&owners, 0..) |*owner, index| {
        // Discover the lower bound last. The minimum is unique and stays
        // fixed even as all but one of the lagging ranges become usable.
        owner.proof = .{
            .table_id = 7,
            .group_id = index + 1,
            .topology_epoch = 8,
            .read_revision = 1,
            .target_revision = 1,
            .identity_generation = 1,
            .visibility_window = if (index == 15) hot else W.init(@splat(1), @splat(2), .{
                .since = T.tick(2),
                .upper = T.tick(@intCast(20 + index)),
            }, 2, 2),
        };
    }
    var pace: AlignmentPace = .{};
    var turn: CaptureQueue.Turn = .{};
    for (1..16) |wave| {
        const round = Alignment.inspect(&owners, 0);
        try std.testing.expectEqual(1, round.group);
        try std.testing.expectEqual(@backingInt(T.tick(20)), round.upper);
        try std.testing.expectEqual(16 - wave, round.blocked);
        try std.testing.expect(!pace.yieldCohort(round, &turn));
        try std.testing.expectEqual(std.time.ns_per_ms, pace.next(round));
        if (wave < 15) owners[wave].proof.visibility_window = hot;
    }
    const stalled = Alignment.inspect(&owners, 0);
    // A changing target does not imply alignment at the original cut.
    owners[0].proof.visibility_window = hot;
    const joined = Alignment.inspect(&owners, 0);
    try std.testing.expectEqual(0, joined.blocked);
    try std.testing.expect(joined.upper > joined.lower);
    try std.testing.expect(!Alignment.inspect(&owners, @backingInt(T.tick(101))).improved(stalled));

    // A permanently stuck owner still forces release under the same budget.
    for (0..6) |_| _ = pace.next(stalled);
    try std.testing.expect(pace.yieldCohort(stalled, &turn));
    try std.testing.expectEqual(1, turn.alignment_yields);
    try std.testing.expectEqual(1, turn.alignment_yield_owners);
}

test "retained read client search cohort preserves hot ranges across slower idle closes" {
    const ms = std.time.ns_per_ms;
    var turn: CaptureQueue.Turn = .{};
    var now: u64 = 200 * ms;
    var aligned = false;
    for (0..8) |_| {
        const pinned = now;
        var pace: AlignmentPace = .{};
        for (0..128) |_| {
            const closed = (now / (100 * ms)) * (100 * ms) - 150 * ms;
            if (closed > pinned) {
                aligned = true;
                break;
            }
            const round: Alignment = .{ .lower = pinned, .upper = closed };
            if (pace.yieldCohort(round, &turn)) break;
            now += pace.next(round);
        }
        if (aligned) break;
        turn.leave();
    }
    try std.testing.expect(aligned);
    try std.testing.expect(turn.alignment_grace_ns > AlignmentPace.initial_grace);

    // Permanently stalled owners must still see periodic full release.
    const stuck: Alignment = .{ .lower = 8, .upper = 3 };
    for (0..10) |_| {
        var pace: AlignmentPace = .{};
        for (0..128) |_| {
            if (pace.yieldCohort(stuck, &turn)) break;
            _ = pace.next(stuck);
        } else return error.ExpectedCohortRelease;
        try std.testing.expect(pace.idle_ns < AlignmentPace.max_grace + AlignmentPace.ceiling);
    }
    try std.testing.expectEqual(AlignmentPace.max_grace, turn.alignment_grace_ns);
}

test "retained read client search cohort treats a limiting applied wake as a hint only" {
    const T = visibility_clock.Time;
    const Probe = struct {
        fn park(raw: *anyopaque, position: u64, duration: u64, timing: ?*ProgressTiming) !?ProgressWake {
            if (timing) |t| t.register_ns +|= 1;
            const owner = Fixture.Owner.get(raw);
            try std.testing.expectEqual(4, owner.id);
            try std.testing.expectEqual(41, position);
            try std.testing.expect(duration > 0 and duration <= AlignmentPace.ceiling);
            try std.testing.expectEqual(0, owner.state.held);
            owner.probed += 1;
            if (owner.state.signal.load(.acquire)) return error.Canceled;
            if (owner.probed == 1) return null;
            if (owner.probed == 2) return .replaced;
            return .unchanged;
        }

        fn completed(raw: *anyopaque) ?u64 {
            return Fixture.Owner.get(raw).initial;
        }

        fn watchAfterNonRow(raw: *anyopaque, cursor: u64, _: u64, _: ?*ProgressTiming) !?ProgressWake {
            const owner = Fixture.Owner.get(raw);
            try std.testing.expectEqual(@as(?u64, 42), owner.initial);
            try std.testing.expectEqual(42, cursor);
            // The next ordered close arrives while the waiter is armed.
            owner.initial = 43;
            return .{ .applied = 43 };
        }
    };
    var state: Fixture = .{};
    var hot = Fixture.Owner{ .state = &state, .id = 10 };
    var idle = Fixture.Owner{ .state = &state, .id = 4 };
    var parts = [_]Participant(Fixture.Pin){ hot.participant("", "m"), idle.participant("m", null) };
    for (&parts) |*part| part.wait_position = Probe.park;
    const windows = [_]visibility_clock.Window{
        visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(8), .upper = T.tick(10) }, 5, 6),
        visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(8) }, 40, 41),
    };
    var readers: [2]Reader(Fixture.Pin) = undefined;
    for (&readers, windows, parts) |*reader, window, part| {
        reader.proof = .{
            .group_id = part.group_id,
            .table_id = 7,
            .topology_epoch = 8,
            .schema_version = 9,
            .read_revision = 1,
            .target_revision = 1,
            .identity_generation = 2,
            .visibility_window = window,
        };
    }
    var opts = Fixture.options;
    var turn: CaptureQueue.Turn = .{};
    opts.capture_turn = &turn;
    var round = Alignment.inspect(&readers, 0);
    const hint = round.progressWait(&parts, &readers, opts).?;
    turn.phase_start = time.monotonicNs();
    for ([_]bool{ false, true, false }) |expected| {
        try std.testing.expectEqual(expected, try opts.sleep(.init(null), 1, .alignment, hint));
    }
    try std.testing.expectEqual(3, turn.alignment_requested_ns);
    try std.testing.expectEqual(3, turn.alignment_watch.register_ns);
    try std.testing.expect(turn.alignment_overrun_ns <= turn.alignment_wait_ns);
    try std.testing.expectEqual(2, turn.alignment_parks);
    try std.testing.expectEqual(1, turn.alignment_wakes);
    try std.testing.expectEqualDeep(round, Alignment.inspect(&readers, 0));
    try std.testing.expectEqual(0, hot.probed);

    // The owner completes apply between our capture at 41 and the first
    // attempt to arm its watch. The same non-row progress, a regression
    // or an unavailable prefix must not repeatedly short-circuit pacing.
    var position = PositionHint{ .load = Probe.completed };
    parts[1].position_hint = &position;
    const raced = round.progressWait(&parts, &readers, opts).?;
    for ([_]?u64{ 42, 42, 40, null, 41, 43 }, [_]bool{ true, false, false, false, false, true }) |prefix, expected| {
        idle.probed = 0;
        idle.initial = prefix;
        try std.testing.expectEqual(expected, try opts.sleep(.init(null), 1, .alignment, raced));
        try std.testing.expectEqualDeep(round, Alignment.inspect(&readers, 0));
    }
    try std.testing.expectEqual(2, turn.alignment_parks);
    try std.testing.expectEqual(1, turn.alignment_wakes);

    // A capture at prefix 42 can still return the old window at 41.
    // Defer a repeat pin, but watch the actual completion cursor. No
    // hint, even the closing entry at 43, can change the statement cut.
    position.last_retry = 0;
    idle.initial = 42;
    try std.testing.expect(!position.stationary(&idle, 41));
    try std.testing.expect(position.stationary(&idle, 41));
    parts[1].wait_position = Probe.watchAfterNonRow;
    const resumed = round.progressWait(&parts, &readers, opts).?;
    try std.testing.expect(try opts.sleep(.init(null), AlignmentPace.ceiling, .alignment, resumed));
    try std.testing.expectEqual(43, round.progressWait(&parts, &readers, opts).?.position);
    try std.testing.expect(position.stationary(&idle, 41));
    // A second close can race the first recapture and still earns a turn.
    idle.initial = 44;
    try std.testing.expect(!position.stationary(&idle, 41));
    try std.testing.expectEqualDeep(round, Alignment.inspect(&readers, 0));
    idle.initial = null;
    try std.testing.expect(!position.stationary(&idle, 41));
    idle.initial = 40;
    try std.testing.expect(!position.stationary(&idle, 41));
    state.signal.store(true, .release);
    try std.testing.expectError(error.Canceled, opts.sleep(.init(null), 1, .alignment, hint));

    // Replay can advance without apply, and a minimum may require stronger
    // coordination. Neither is eligible for this local pacing hint.
    opts.floor_time = 1;
    try std.testing.expect(round.progressWait(&parts, &readers, opts) == null);
    opts.floor_time = null;
    readers[1].proof.target_revision += 1;
    var lagging = Alignment.inspect(&readers, 0);
    try std.testing.expect(lagging.progressWait(&parts, &readers, opts) == null);
    parts[1].wait_position = null;
    try std.testing.expect(round.progressWait(&parts, &readers, opts) == null);
}

test "retained read client search cohort releases all owners when selective alignment stalls" {
    const T = visibility_clock.Time;
    const lagging = visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(8) }, 40, 41);
    var state = Fixture{ .independent = true, .alignment = .recover, .windows = .{
        visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(8), .upper = T.tick(10) }, 5, 6),
        lagging,
    }, .next_idle = lagging };
    var hot = Fixture.Owner{ .state = &state, .id = 10 };
    var idle = Fixture.Owner{ .state = &state, .id = 4 };
    var parts = [_]Participant(Fixture.Pin){ hot.participant("", "m"), idle.participant("m", null) };
    var opts = Fixture.options;
    opts.required_lineage = @splat(1);
    opts.replay_budget = .init(null);
    var turn: CaptureQueue.Turn = .{};
    opts.capture_turn = &turn;
    try std.testing.expectError(error.IndexRebuilding, acquire(Fixture.Pin, std.testing.allocator, &parts, opts));
    try std.testing.expect(turn.alignment_repins > 1 and turn.alignment_repins <= 8);
    try std.testing.expectEqual(0, state.pinned + state.held);
    // The next capture can observe a newly installed owner.
    state = .{ .independent = true, .windows = state.windows };
    state.windows.?[1] = visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(9) }, 42, 42);
    var ready = try acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
    defer ready.deinit();
    try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(ready.read_time.?));
}

test "retained read client search cohort binds primary attachments before graph traversal" {
    const T = visibility_clock.Time;
    const W = visibility_clock.Window;
    const a = std.testing.allocator;
    // These published windows *already* overlap. The second owner's graph
    // snapshot is at 105, so only the ranked-only request may use 103.
    for ([_]bool{ false, true }) |attached| {
        var state = Fixture{ .independent = true, .alignment = .overtake, .windows = .{
            W.init(@splat(1), @splat(10), .{ .since = T.tick(8), .upper = T.tick(10) }, 5, 6),
            W.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(9) }, 40, 41),
        }, .next_idle = W.init(@splat(1), @splat(4), .{ .since = T.tick(9), .upper = T.tick(11) }, 42, 42) };
        var left = Fixture.Owner{ .state = &state, .id = 10, .lag = 0, .primary_attached = attached };
        var right = Fixture.Owner{ .state = &state, .id = 4, .initial = 103, .lag = 2, .primary_attached = attached };
        const parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
        var turn: CaptureQueue.Turn = .{};
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        opts.replay_budget = .init(null);
        opts.capture_turn = &turn;
        {
            var pins = try acquire(Fixture.Pin, a, &parts, opts);
            defer pins.deinit();
            try std.testing.expectEqual(1230, (try pins.reader(10)).revision);
            try std.testing.expectEqual(@as(u64, if (attached) 106 else 103), (try pins.reader(4)).revision);
            try std.testing.expectEqual(@as(u64, if (attached) 106 else 105), pins.readers[1].proof.target_revision);
            try std.testing.expectEqual(@as(usize, @intFromBool(attached)), turn.alignment_repins);
        }
        try std.testing.expectEqual(0, state.pinned + state.held);
    }

    // A physical singleton cannot use the lag exemption either. A later
    // pair with text at 105 and graph at 106 still cannot serve the cut.
    var state = Fixture{ .width = 1, .alignment = .recover };
    var owner = Fixture.Owner{ .state = &state, .id = 4, .initial = 103, .lag = 2, .primary_attached = true };
    const parts = [_]Participant(Fixture.Pin){owner.participant("", null)};
    var opts = Fixture.options;
    opts.allow_single_publication = true;
    opts.replay_budget = .init(null);
    try std.testing.expectError(error.IndexRebuilding, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned + state.held);
}

test "retained read client search cohort keeps a hot pin while an idle range closes" {
    const T = visibility_clock.Time;
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |local| {
        for ([_]bool{ false, true }) |replaced| {
            var state = Fixture{ .independent = true, .alignment = if (replaced) .replace else .recover, .windows = .{
                visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(8), .upper = T.tick(10) }, 5, 6),
                visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(8) }, 40, 41),
            }, .next_idle = visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(9) }, 42, 42) };
            var hot = Fixture.Owner{ .state = &state, .id = 10 };
            var idle = Fixture.Owner{ .state = &state, .id = 4 };
            var parts = [_]Participant(Fixture.Pin){ hot.participant("", "m"), idle.participant("m", null) };
            parts[1].recapturable = local;
            var opts = Fixture.options;
            opts.required_lineage = @splat(1);
            opts.replay_budget = .init(null);
            var turn: CaptureQueue.Turn = .{};
            opts.capture_turn = &turn;
            const result = acquire(Fixture.Pin, a, &parts, opts);
            if (replaced) {
                try std.testing.expectError(error.CatalogGenerationChanged, result);
            } else {
                var cohort = try result;
                defer cohort.deinit();
                try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(cohort.read_time.?));
            }
            try std.testing.expectEqual(3, state.validated);
            try std.testing.expectEqual(2, turn.window_retries);
            try std.testing.expectEqual(1, turn.alignment_repins);
            try std.testing.expectEqual(1, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.validate)]);
            try std.testing.expectEqual(1, state.displaced);
            try std.testing.expectEqual(@as(usize, if (local) 3 else 4), state.admitted);
            try std.testing.expectEqual(0, state.pinned);
            try std.testing.expectEqual(0, state.held);
        }
    }
}

test "retained read client search cohort isolates transient owner admission from healthy windows" {
    const a = std.testing.allocator;
    const pool = try ParallelCapture.create(a, std.testing.io, 2);
    defer pool.destroy();
    const Test = struct {
        // Count all lanes' waits directly. A failed lane need not be the
        // last to join, and admission profiling may be disabled.
        slept: std.atomic.Value(u64) = .init(0),
        fn now(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return .{ .nanoseconds = self.slept.load(.monotonic) };
        }
        fn sleep(raw: ?*anyopaque, timeout: std.Io.Timeout) std.Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (timeout != .duration or timeout.duration.clock != .awake) return error.Canceled;
            _ = self.slept.fetchAdd(@intCast(timeout.duration.raw.nanoseconds), .monotonic);
        }
        fn displaced(raw: *anyopaque, _: std.mem.Allocator) !?Fence {
            const owner = Fixture.Owner.get(raw);
            owner.state.displaced += 1;
            return error.PublishedOwnerDisplaced;
        }
        fn delayed(raw: *anyopaque) !void {
            const owner = Fixture.Owner.get(raw);
            try std.testing.expectEqual(0, owner.state.held);
            if (owner.delayed > 0) {
                owner.delayed -= 1;
                return switch (owner.initial.?) {
                    1 => error.Backpressured,
                    2 => error.StorageReadTemporarilyUnavailable,
                    3 => error.ReadUnavailable,
                    4 => error.PermissionDenied,
                    5 => error.TopologyChanged,
                    else => error.Cancelled,
                };
            }
            try Fixture.Owner.admit(raw);
        }
    };
    const ids = [_]u64{ 1, 2, 3, 4 };
    var clock = std.Io.failing.vtable.*;
    clock.now = Test.now;
    clock.sleep = Test.sleep;
    for ([_]?*ParallelCapture{ null, pool }) |parallel| {
        for (1..10) |trial| {
            var states: [4]Fixture = undefined;
            var owners: [4]Fixture.Owner = undefined;
            var parts: [4]Participant(Fixture.Pin) = undefined;
            for (ids, 0..) |id, i| {
                const win = visibility_clock.Window.init(@splat(1), @splat(@intCast(id)), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(9) }, 7, 7);
                states[i] = .{ .independent = true, .width = 1, .windows = .{ win, win } };
                owners[i] = .{ .state = &states[i], .id = id };
                parts[i] = owners[i].participant("", null);
            }
            if (trial == 8 or trial == 9) {
                parts[3].capture = if (trial == 8) Test.displaced else Fixture.Owner.stalledPrefix;
                parts[3].recapturable = true;
            } else parts[3].admit = Test.delayed;
            owners[3].initial = if (trial == 7) 1 else trial;
            owners[3].delayed = if (trial == 7) 20 else if (trial >= 8) 0 else 1;
            var turn: CaptureQueue.Turn = .{};
            var timer = Test{};
            var opts = Fixture.options;
            opts.required_lineage = @splat(1);
            if (trial == 9) opts.floor_time = @backingInt(visibility_clock.Time.tick(8));
            opts.replay_budget = .initIo(null, .{ .userdata = &timer, .vtable = &clock });
            opts.parallel = parallel;
            opts.capture_turn = &turn;
            const result = acquireRouted(Fixture.Pin, a, &parts, &ids, opts);
            if (trial <= 3 or trial == 9) {
                var cohort = try result;
                defer cohort.deinit();
                try std.testing.expect(cohort.read_time != null);
                if (trial == 9) {
                    try std.testing.expectEqual(4, turn.prefix_misses);
                    try std.testing.expectEqual(4, turn.window_retries);
                    try std.testing.expect(@backingInt(cohort.read_time.?) >= opts.floor_time.?);
                } else try std.testing.expectEqual(1, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.admit)]);
                for (&states, 0..) |*state, i| {
                    try std.testing.expectEqual(@as(usize, if (trial == 9 and i == 3) 2 else 1), state.admitted);
                    try std.testing.expectEqual(1, state.total_pins);
                }
            } else {
                try std.testing.expectError(switch (trial) {
                    4 => error.PermissionDenied,
                    5 => error.TopologyChanged,
                    6 => error.Cancelled,
                    8 => error.ReadUnavailable,
                    else => error.Backpressured,
                }, result);
                try std.testing.expectEqual(if (trial == 7) @as(usize, 8) else 0, owners[3].delayed);
                if (trial == 8) {
                    try std.testing.expectEqual(1, states[3].displaced);
                    try std.testing.expectEqual(1, states[3].admitted);
                    try std.testing.expectEqual(0, timer.slept.load(.monotonic));
                }
                if (trial == 7) try std.testing.expectEqual(71 * std.time.ns_per_ms, timer.slept.load(.monotonic));
                try std.testing.expectEqual(0, states[3].total_pins);
                try std.testing.expectEqual(if (trial == 7) @as(usize, 11) else 0, turn.window_retries);
            }
            for (&states) |*state| try std.testing.expectEqual(0, state.pinned + state.held);
        }
    }
}

test "retained read client search cohort isolates installing bounds and rediscovers displaced owners" {
    const Test = struct {
        fn installing(raw: *anyopaque) !void {
            // This fence is valid but the physical owner still covers its
            // pre-split range. The next admission must own a new pin.
            Fixture.Owner.get(raw).state.displaced += 1;
        }

        fn capture(raw: *anyopaque, a: std.mem.Allocator) !?Fence {
            const state = Fixture.Owner.get(raw).state;
            if (state.total_pins != 0) {
                try std.testing.expectEqual(0, state.held + state.pinned);
                if (state.remount) return error.PublishedOwnerDisplaced;
            }
            var fence = (try Fixture.Owner.capture(raw, a)).?;
            if (state.total_pins == 0) fence.validate_fn = installing;
            return fence;
        }

        fn pin(raw: *anyopaque, a: std.mem.Allocator, fence: Fence) !Reader(Fixture.Pin) {
            var reader = try Fixture.Owner.pin(raw, a, fence);
            if (Fixture.Owner.get(raw).state.total_pins == 1) reader.proof.range_digest = @splat(99);
            return reader;
        }

        fn published(raw: *anyopaque) !Reader(Fixture.Pin) {
            const fence = (try capture(raw, std.testing.allocator)).?;
            defer fence.release_fn(fence.ptr);
            var reader = try pin(raw, std.testing.allocator, fence);
            reader.remote = true;
            try fence.validate_fn(fence.ptr);
            return reader;
        }
    };
    const a = std.testing.allocator;
    const pool = try ParallelCapture.create(a, std.testing.io, 4);
    defer pool.destroy();
    const ids = [_]u64{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
    const split = 12;
    for ([_]?*ParallelCapture{ null, pool }) |parallel| {
        for (0..8) |trial| {
            const displaced = trial == 2 or trial == 3;
            const malformed = trial == 4 or trial == 5;
            const stale = trial >= 6;
            var states: [ids.len]Fixture = undefined;
            var owners: [ids.len]Fixture.Owner = undefined;
            var parts: [ids.len]Participant(Fixture.Pin) = undefined;
            for (ids, 0..) |id, i| {
                const win = visibility_clock.Window.init(@splat(1), @splat(@intCast(id)), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(9) }, 7, 7);
                states[i] = .{ .independent = true, .width = 1, .windows = .{ win, win } };
                owners[i] = .{ .state = &states[i], .id = id };
                parts[i] = owners[i].participant("", null);
                parts[i].opening_range_digest = @splat(@intCast(id));
            }
            states[split].remount = displaced;
            if (stale) parts[split].opening_range_digest = @splat(98);
            if (malformed) states[split].windows.?[0].close_position = 8;
            parts[split].capture = Test.capture;
            parts[split].pin = Test.pin;
            if (trial % 2 == 1) parts[split].pin_published = Test.published;
            var turn: CaptureQueue.Turn = .{};
            var opts = Fixture.options;
            opts.required_lineage = @splat(1);
            opts.replay_budget = .init(null);
            opts.parallel = parallel;
            opts.capture_turn = &turn;
            const result = acquireRouted(Fixture.Pin, a, &parts, &ids, opts);
            if (malformed) {
                try std.testing.expectError(error.CatalogGenerationChanged, result);
                try std.testing.expectEqual(1, states[split].total_pins);
            } else if (stale) {
                try std.testing.expectError(error.StatementBoundsDisplaced, result);
                try std.testing.expectEqual(2, states[split].total_pins);
            } else if (displaced) {
                try std.testing.expectError(error.ReadUnavailable, result);
                try std.testing.expectEqual(1, states[split].total_pins);
            } else {
                var cohort = try result;
                defer cohort.deinit();
                try std.testing.expect(cohort.read_time != null);
                for (&states, cohort.readers, 0..) |*state, reader, i| {
                    try std.testing.expectEqual(if (i == split) @as(usize, 2) else 1, state.total_pins);
                    try std.testing.expectEqual(1, state.pinned);
                    try std.testing.expectEqual(parts[i].opening_range_digest, reader.proof.range_digest);
                }
            }
            try std.testing.expectEqual(if (malformed) @as(usize, 1) else 2, states[split].admitted);
            try std.testing.expectEqual(@as(usize, @intFromBool(!malformed)), turn.window_retries);
            for (&states) |*state| try std.testing.expectEqual(0, state.held + state.pinned);
        }
    }
}

test "retained read client search cohort wakes a watchable owner tied with a remote minimum" {
    const Clock = struct {
        observed: *Fixture,
        repin_ns: u64,
        requested_ns: ?u64 = null,

        // Apply wakes the reader three quarters through the first 1 ms
        // period. A stationary interval may defer the next remote probe
        // until the original boundary, never a fresh doubled interval.
        fn now(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (!self.observed.signal.load(.acquire)) return .{ .nanoseconds = 0 };
            const repin_elapsed = if (self.observed.total_pins > 1) self.repin_ns else 0;
            return .{ .nanoseconds = 750_000 + repin_elapsed + (self.requested_ns orelse 0) };
        }
        fn sleep(raw: ?*anyopaque, timeout: std.Io.Timeout) std.Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (timeout != .duration or self.requested_ns != null) return error.Canceled;
            self.requested_ns = @intCast(timeout.duration.raw.nanoseconds);
            if (self.repin_ns == 0) return error.Canceled;
        }
        fn wait(raw: *anyopaque, cursor: u64, duration: u64, _: ?*ProgressTiming) !?ProgressWake {
            const state = Fixture.Owner.get(raw).state;
            try std.testing.expectEqual(0, state.held);
            if (state.signal.load(.acquire)) {
                // Only the remote minimum needed a second retry at the
                // original boundary. Resume watching the new cursor.
                try std.testing.expectEqual(2, state.total_pins);
                try std.testing.expectEqual(7, cursor);
                try std.testing.expectEqual(2 * std.time.ns_per_ms, duration);
                return error.Canceled;
            }
            try std.testing.expectEqual(1, state.total_pins);
            try std.testing.expectEqual(6, cursor);
            state.signal.store(true, .release);
            return .{ .applied = 7 };
        }
        fn prefix(raw: *anyopaque) ?u64 {
            Fixture.Owner.get(raw).probed += 1;
            return 7;
        }
    };
    var clock = std.Io.failing.vtable.*;
    clock.now = Clock.now;
    clock.sleep = Clock.sleep;
    const T = visibility_clock.Time;
    const ids = [_]u64{ 1, 2, 3 };
    const Case = struct { local: u64, stalled: bool = false, repin_ns: u64 = 0 };
    for ([_]Case{
        .{ .local = 3 },
        .{ .local = 1 },
        .{ .local = 3, .stalled = true },
        .{ .local = 3, .stalled = true, .repin_ns = 100_000 },
        .{ .local = 3, .stalled = true, .repin_ns = 350_000 },
    }) |case| {
        const local = case.local;
        const stalled = case.stalled;
        var states: [ids.len]Fixture = undefined;
        var owners: [ids.len]Fixture.Owner = undefined;
        var parts: [ids.len]Participant(Fixture.Pin) = undefined;
        for (ids, &states, &owners, &parts) |id, *state, *owner, *part| {
            const domain: [16]u8 = @splat(@intCast(id));
            const first = visibility_clock.Window.init(@splat(1), domain, if (id == 2)
                .{ .since = T.tick(8), .upper = T.tick(10) }
            else
                .{ .since = T.tick(3), .upper = T.tick(8) }, 5, 6);
            state.* = .{
                .independent = true,
                .width = 1,
                .idle_id = id,
                .windows = .{ first, first },
                .next_idle = if (stalled) first else visibility_clock.Window.init(@splat(1), domain, .{ .since = T.tick(3), .upper = T.tick(9) }, 7, 7),
                .alignment = if (stalled) .overtake else .recover,
            };
            owner.* = .{ .id = id, .state = state, .lag = 0 };
            part.* = owner.participant("", null);
            if (id == local) {
                owner.hint.load = Clock.prefix;
                part.position_hint = &owner.hint;
                part.wait_position = Clock.wait;
            }
        }
        var turn: CaptureQueue.Turn = .{};
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        var timer = Clock{ .observed = &states[local - 1], .repin_ns = case.repin_ns };
        opts.replay_budget = .initIo(null, .{ .userdata = &timer, .vtable = &clock });
        opts.capture_turn = &turn;
        const result = acquireRouted(Fixture.Pin, std.testing.allocator, &parts, &ids, opts);
        if (stalled) {
            // Cancel in the remainder or after the watch is armed again.
            try std.testing.expectError(error.Canceled, result);
            const expected: ?u64 = if (case.repin_ns >= 250_000) null else 250_000 - case.repin_ns;
            try std.testing.expectEqual(expected, timer.requested_ns);
            try std.testing.expectEqual(1, turn.alignment_wakes);
            const pins: usize = if (case.repin_ns == 0) 2 else 3;
            try std.testing.expectEqual(pins, turn.alignment_repins);
            try std.testing.expectEqual(pins, states[0].total_pins);
            for (&states) |*state| try std.testing.expectEqual(0, state.held + state.pinned);
            continue;
        }
        var cohort = try result;
        defer cohort.deinit();
        try std.testing.expect(timer.requested_ns == null);
        try std.testing.expectEqual(local, turn.waiting_group);
        try std.testing.expectEqual(1, turn.alignment_wakes);
        try std.testing.expectEqual(2, turn.alignment_repins);
        try std.testing.expectEqual(0, owners[local - 1].probed);
        try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(cohort.read_time.?));
    }
}

test "retained read client search cohort aligns sparse logical windows in bounded waves" {
    const T = visibility_clock.Time;
    const a = std.testing.allocator;
    const pool = try ParallelCapture.create(a, std.testing.io, 2);
    defer pool.destroy();
    const limit = AlignmentPace.ceiling;
    var pace = AlignmentPace{};
    try std.testing.expect(!pace.allowHint(null, limit, 0, 1, true));
    try std.testing.expect(!pace.allowHint(1, 2 * limit, 0, 1, true));
    try std.testing.expect(pace.allowHint(null, 2 * limit, 0, 1, false));
    pace.delay = limit;
    try std.testing.expect(pace.allowHint(null, 2 * limit, 0, 1, true));
    try std.testing.expect(pace.allowHint(null, 2 * limit, 1, limit - 1, true));
    try std.testing.expect(!pace.allowHint(null, 2 * limit, limit - 1, limit, true));
    try std.testing.expect(!pace.allowHint(null, 2 * limit, limit, limit + 1, false));
    // Trials 5 and 6 report one unchanged prefix or a permanently
    // stale hint. A lagging index (7) must still probe the same prefix.
    for (0..8) |trial| {
        const groups = [_]u64{ 1, 2, 3, 4, 5 };
        var states: [groups.len]Fixture = undefined;
        var owners: [groups.len]Fixture.Owner = undefined;
        var parts: [groups.len]Participant(Fixture.Pin) = undefined;
        for (&states, &owners, &parts, groups, 0..) |*state, *owner, *part, id, i| {
            const hot = i == 1 or i == 3;
            const domain: [16]u8 = @splat(@intCast(id));
            const first = visibility_clock.Window.init(@splat(1), domain, if (hot)
                .{ .since = T.tick(if (trial == 3) 3 else 8), .upper = T.tick(10) }
            else
                .{ .since = T.tick(3), .upper = T.tick(8) }, 5, 6);
            state.* = .{
                .independent = true,
                .width = 1,
                .idle_id = id,
                // Miss a prefix at both ends of the replacement set.
                .unavailable_fence = trial == 4 and (i == 0 or i == 4),
                .windows = .{ first, first },
                .next_idle = visibility_clock.Window.init(@splat(1), domain, .{ .since = T.tick(3), .upper = T.tick(9) }, 7, 7),
                .alignment = if (trial == 1 and i == 2) .replace else .recover,
                .fault = if (trial == 2 and i == 4) .fail_pin else .none,
            };
            owner.* = .{ .state = state, .id = id };
            part.* = owner.participant("", null);
            part.recapturable = i != 2;
            if (trial >= 5) {
                owner.lag = if (trial == 7) 1 else 0;
                owner.stationary = if (trial == 5) 1 else std.math.maxInt(usize);
                part.position_hint = &owner.hint;
            }
        }
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        opts.replay_budget = .init(null);
        // All windows overlap at 7 in trial 3. Only the three with an
        // exclusive upper of 8 need to reopen for a minimum of 8.
        if (trial == 3) opts.floor_time = @backingInt(T.tick(8));
        opts.parallel = pool;
        var turn: CaptureQueue.Turn = .{ .phase_start = time.monotonicNs() };
        opts.capture_turn = &turn;
        const start = opts.replay_budget.?.nowNs();
        const result = acquireRouted(Fixture.Pin, a, &parts, &groups, opts);
        turn.stopPhase();
        if (trial == 0 or trial >= 3) {
            var cohort = try result;
            defer cohort.deinit();
            try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(cohort.read_time.?));
            try std.testing.expectEqual(3, turn.alignment_repins);
            const deferred: usize = switch (trial) {
                5 => 1,
                6 => 5, // 1, 2, 4, 8, 16 ms. The 25 ms round must recapture.
                else => 0,
            };
            try std.testing.expectEqual(deferred + 1, turn.alignment_rounds);
            try std.testing.expectEqual(deferred * 3, turn.alignment_unchanged);
            for (owners, 0..) |owner, i| {
                const checks: usize = if (i % 2 != 0) 0 else switch (trial) {
                    5 => 2,
                    6 => deferred,
                    else => 0,
                };
                try std.testing.expectEqual(checks, owner.probed);
            }
            try std.testing.expectEqual(1, turn.waiting_group);
            try std.testing.expectEqual(0, turn.alignment_empty + turn.alignment_replay_lag);
            try std.testing.expectEqual(@as(usize, if (trial == 3) 3 else 0), turn.alignment_floor);
            try std.testing.expectEqual(@as(usize, if (trial == 3) 0 else 3), turn.alignment_disjoint);
            // Under load the first capture itself may consume the stride.
            try std.testing.expect(turn.alignment_wait_ns > 0 or opts.replay_budget.?.nowNs() -| start >= std.time.ns_per_ms);
            const misses: usize = if (trial == 4) 2 else 0;
            try std.testing.expectEqual(misses, turn.fence_misses);
            try std.testing.expectEqual(misses, turn.prefix_misses);
            if (trial != 4) try std.testing.expectEqual(0, turn.capture_wait_ns);
            for (&states, 0..) |*state, i| {
                try std.testing.expectEqual(@as(usize, if (i == 2) 2 else 1), state.admitted);
                try std.testing.expectEqual(@as(usize, if (i % 2 == 0) 2 else 1), state.total_pins);
            }
        } else try std.testing.expectError(if (trial == 1) error.CatalogGenerationChanged else error.OutOfMemory, result);
        for (&states) |*state| try std.testing.expectEqual(0, state.pinned + state.held);
    }
}

test "retained read client search cohort joins physical windows before interval validation" {
    const Test = struct {
        fn validate(pin: *Fixture.Pin, _: u64) !void {
            const state = pin.state;
            try std.testing.expectEqual(0, state.held);
            try std.testing.expectEqual(1, state.pinned);
            state.validated += 1;
            if (state.fault == .cancel) return error.Cancelled;
            if (state.fault == .busy and state.validated == 1) return error.Backpressured;
        }
        fn reject(_: *anyopaque) !void {
            return error.NotLeader;
        }
    };
    const a = std.testing.allocator;
    const pool = try ParallelCapture.create(a, std.testing.io, 2);
    defer pool.destroy();
    for (0..4) |trial| {
        var first = Fixture{ .independent = true, .interval_check = true, .width = 1 };
        var second = first;
        if (trial == 1) second.fault = .busy;
        if (trial == 2) second.fault = .cancel;
        var left = Fixture.Owner{ .state = &first, .id = 10 };
        var right = Fixture.Owner{ .state = &second, .id = 4 };
        var parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
        for (&parts) |*part| part.validate_interval = Test.validate;
        left.expected_allocator = pool.memory.allocator();
        right.expected_allocator = pool.memory.allocator();
        if (trial == 3) parts[1].admit = Test.reject;
        var options = Fixture.options;
        options.parallel = pool;
        options.deadline_ns = std.math.maxInt(u64);
        const result = acquire(Fixture.Pin, a, &parts, options);
        if (trial == 3) {
            try std.testing.expectError(error.NotLeader, result);
            // A serial admission pass would reject before either pin.
            try std.testing.expectEqual(1, first.total_pins);
            try std.testing.expectEqual(0, first.validated + second.validated);
        } else if (trial == 2) {
            try std.testing.expectError(error.Cancelled, result);
        } else {
            var cohort = try result;
            defer cohort.deinit();
            try std.testing.expect(cohort.read_time == null);
            try std.testing.expectEqual(@as(usize, if (trial == 1) 2 else 1), first.validated);
            try std.testing.expectEqual(first.validated, second.validated);
        }
        try std.testing.expectEqual(0, first.pinned + second.pinned + first.held + second.held);
    }

    // A failure in the final wave must unwind earlier completed waves
    // before any interval validation or result delivery.
    {
        var states: [5]Fixture = @splat(.{ .independent = true, .interval_check = true, .width = 1 });
        var owners: [5]Fixture.Owner = undefined;
        var parts: [5]Participant(Fixture.Pin) = undefined;
        const bounds = [_][]const u8{ "", "b", "d", "f", "h" };
        for (&states, &owners, &parts, 0..) |*state, *owner, *part, i| {
            owner.* = .{ .state = state, .id = i + 1 };
            part.* = owner.participant(bounds[i], if (i + 1 == parts.len) null else bounds[i + 1]);
            part.validate_interval = Test.validate;
        }
        parts[4].admit = Test.reject;
        var options = Fixture.options;
        options.parallel = pool;
        options.deadline_ns = std.math.maxInt(u64);
        try std.testing.expectError(error.NotLeader, acquire(Fixture.Pin, a, &parts, options));
        for (&states, 0..) |*state, i| {
            try std.testing.expectEqual(@as(usize, @intFromBool(i < 4)), state.total_pins);
            try std.testing.expectEqual(0, state.held + state.pinned + state.validated);
        }
    }
}

test "retained read client search cohort validates every physical interval after the last pin" {
    const Test = struct {
        fn validate(pin: *Fixture.Pin, _: u64) anyerror!void {
            const state = pin.state;
            try std.testing.expectEqual(0, state.held);
            try std.testing.expectEqual(state.width, state.pinned);
            state.validated += 1;
            if (state.validated == 3) try std.testing.expectEqual(10 * 123, pin.revision);
            if (state.validated == 4) try std.testing.expectEqual(4 * 123 + 1, pin.revision);
            if ((state.interval_fault == .persistent and state.validated % state.width == 0) or state.validated == 2) switch (state.fault) {
                .busy => return error.Backpressured,
                .lost => return error.NotLeader,
                .cancel => return error.Cancelled,
                else => {},
            };
        }
    };
    const Case = struct {
        fault: @FieldType(Fixture, "fault"),
        interval: @FieldType(Fixture, "interval_fault") = .none,
        expected: ?anyerror = null,
        checks: usize = 2,
    };
    for ([_]Case{
        .{ .fault = .none },
        .{ .fault = .busy, .checks = 4 },
        .{ .fault = .lost, .expected = error.NotLeader },
        .{ .fault = .cancel, .expected = error.Cancelled },
        .{ .fault = .busy, .interval = .persistent, .expected = error.Backpressured, .checks = 4 },
        .{ .fault = .busy, .interval = .remount, .expected = error.CatalogGenerationChanged },
    }) |case| {
        var state = Fixture{ .independent = true, .interval_check = true, .fault = case.fault, .interval_fault = case.interval };
        var left = Fixture.Owner{ .state = &state, .id = 10 };
        var right = Fixture.Owner{ .state = &state, .id = 4 };
        var parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
        for (&parts) |*part| part.validate_interval = Test.validate;
        var opts = Fixture.options;
        opts.deadline_ns = std.math.maxInt(u64);
        var turn: CaptureQueue.Turn = .{};
        opts.capture_turn = &turn;
        const result = acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
        if (case.expected) |expected| {
            try std.testing.expectError(expected, result);
        } else {
            var cohort = try result;
            defer cohort.deinit();
            try std.testing.expect(cohort.read_time == null);
            if (case.fault == .busy) try std.testing.expectEqual(4 * 123 + 1, cohort.readers[1].fenced.?.revision);
        }
        try std.testing.expect(!turn.require_overlap);
        try std.testing.expectEqual(case.interval == .persistent, turn.prefer_overlap_once);
        try std.testing.expectEqual(case.checks, state.validated);
        try std.testing.expectEqual(@as(usize, if (case.fault == .busy) 1 else 0), turn.interval_repins);
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
        if (case.interval == .persistent) {
            // The simultaneous attempt also misses. The next attempt
            // must again be able to prove independent capture intervals.
            state = .{ .miss_one_fence = true };
            try std.testing.expectError(error.Backpressured, acquire(Fixture.Pin, std.testing.allocator, &parts, opts));
            try std.testing.expect(!turn.prefer_overlap_once);
            try std.testing.expectEqual(0, state.held);
            try std.testing.expectEqual(0, state.pinned);
            state = .{ .independent = true, .interval_check = true };
            var recovered = try acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
            defer recovered.deinit();
            try std.testing.expectEqual(state.width, state.validated);
        }
    }
}

test "retained read client search cohort certifies a bound prefix outside the fence and unwinds lost leadership" {
    const T = visibility_clock.Time;
    for ([_]bool{ false, true }) |lost| {
        var state = Fixture{ .independent = true, .retained_check = true, .unavailable_fence = lost, .fault = if (lost) .lost else .none, .windows = .{
            visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(2), .upper = T.tick(8) }, 5, 6),
            visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(5), .upper = T.tick(10) }, 40, 41),
        } };
        var left = Fixture.Owner{ .state = &state, .id = 10 };
        var right = Fixture.Owner{ .state = &state, .id = 4 };
        var parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
        for (&parts) |*part| part.recapturable = true;
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        opts.deadline_ns = std.math.maxInt(u64);
        var turn: CaptureQueue.Turn = .{};
        opts.capture_turn = &turn;
        opts.replay_budget = .init(null);
        const result = acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
        if (lost) {
            try std.testing.expectError(error.NotLeader, result);
            try std.testing.expectEqual(1, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.fence)]);
            try std.testing.expectEqual(2, state.admitted);
        } else {
            var cohort = try result;
            defer cohort.deinit();
            try std.testing.expectEqual(@backingInt(T.tick(8)) - 1, @backingInt(cohort.read_time.?));
        }
        try std.testing.expectEqual(2, state.validated);
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
    }
}

test "retained read client search cohort selects a cold logical cut across unrelated owner revisions" {
    const a = std.testing.allocator;
    const T = visibility_clock.Time;
    var state = Fixture{ .fault = .stale, .windows = .{
        visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(2), .upper = T.tick(8) }, 5, 6),
        visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(5), .upper = T.tick(10) }, 40, 41),
    } };
    try state.run(a);
    // A replacement coordinator needs no prior statement or replay budget.
    state = .{ .fault = .stale, .windows = state.windows };
    try state.run(a);
    const original = state.windows;
    // A physical minimum must never promote an uncertified target or
    // hide a mismatched timeline. Release every pin before waiting.
    var left = Fixture.Owner{ .state = &state, .id = 10 };
    var right = Fixture.Owner{ .state = &state, .id = 4 };
    const parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
    var opts = Fixture.options;
    opts.required_lineage = @splat(1);
    state = .{ .independent = true };
    try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .independent = true, .windows = original };
    for (&state.windows.?) |*window| window.lineage = @splat(9);
    try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .independent = true, .windows = original };
    state.fault = .lost;
    try std.testing.expectError(error.ReadUnavailable, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.held);
    try std.testing.expectEqual(0, state.pinned);
    state = .{ .independent = true, .windows = original };
    var prior = try acquire(Fixture.Pin, a, &parts, opts);
    opts.floor_domain = prior.revision_domain;
    const observed = @backingInt(prior.read_time.?);
    prior.deinit();
    state = .{ .independent = true, .windows = original };

    opts.floor_time = observed + 1;
    try std.testing.expectError(error.StatementFloorPending, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .independent = true, .windows = original };

    opts.floor_time = observed;
    prior = try acquire(Fixture.Pin, a, &parts, opts);
    opts.floor_time = null;
    prior.deinit();
    opts.minimums = &.{ 1230, 493 };
    state = .{ .independent = true, .windows = original, .fault = .stale };
    try std.testing.expectError(error.StatementFloorPending, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .independent = true, .windows = original, .fault = .stale };
    state.windows.?[1].lineage = @splat(9);
    try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    // Even unanimous replacement owners must not accept a token issued
    // under the previous history with identical physical revisions.
    state = .{ .independent = true, .windows = original };
    opts.required_lineage = @splat(9);
    for (&state.windows.?) |*window| window.lineage = @splat(9);
    try std.testing.expectError(error.InvalidQueryRequest, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    opts.required_lineage = null;
    state = .{};
    try std.testing.expectError(error.InvalidQueryRequest, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.held);
    opts.floor_domain = null;
    state = .{ .windows = original, .changed = .missing };
    try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .windows = original, .omit_window = 1, .changed = .missing };
    try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    // Both pins are at their physical targets. That cannot establish a
    // logical cut across an unresolved prepare or a missing owner proof.
    for (0..2) |i| {
        state = .{ .windows = original, .omit_window = i, .fault = .stale };
        try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
        state = .{ .windows = original, .omit_window = i };
        try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
        state = .{ .windows = original, .omit_window = i };
        // A route without a timeline must not infer one from a peer either.
        try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, Fixture.options));
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
        state = .{ .windows = original };
        state.windows.?[i].since = @splat(0);
        state.windows.?[i].upper = @splat(0);
        try std.testing.expectError(error.IndexRebuilding, state.run(a));
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
        state.windows.?[1 - i].lineage = @splat(9);
        state = .{ .windows = state.windows };
        try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
    }
    state = .{ .windows = original };
    state.windows.?[1].since = state.windows.?[0].upper;
    try std.testing.expectError(error.IndexRebuilding, state.run(a));
    state = .{ .fault = .stale, .windows = original };
    state.windows.?[0].applied_position = 4;
    try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
    state = .{ .fault = .stale, .windows = original };
    state.windows.?[0].since = @splat(0);
    state.windows.?[0].upper = @splat(0);
    try std.testing.expectError(error.IndexRebuilding, state.run(a));
    state = .{ .fault = .stale, .windows = original };
    state.windows.?[1].incarnation = @splat(3);
    try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
    state = .{ .fault = .stale, .windows = state.windows };
    state.windows.?[1].incarnation = @splat(4);
    state.windows.?[1].lineage = @splat(9);
    try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
    state = .{ .fault = .stale, .windows = state.windows };
    state.windows.?[1].lineage = @splat(1);
    state.windows.?[1].since = state.windows.?[0].upper;
    try std.testing.expectError(error.IndexRebuilding, state.run(a));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
}

test "retained read client search cohort releases every fence before executing on distinct owner sequences" {
    const Case = struct { fault: @FieldType(Fixture, "fault"), expected: ?anyerror };
    for ([_]Case{
        .{ .fault = .none, .expected = null },
        .{ .fault = .busy, .expected = error.Backpressured },
        .{ .fault = .split, .expected = error.CatalogGenerationChanged },
        .{ .fault = .stale, .expected = error.IndexRebuilding },
        .{ .fault = .ahead, .expected = error.CatalogGenerationChanged },
        .{ .fault = .lost, .expected = error.ReadUnavailable },
        .{ .fault = .cancel, .expected = error.Cancelled },
        .{ .fault = .fail_pin, .expected = error.OutOfMemory },
    }) |case| {
        var state: Fixture = .{ .fault = case.fault };
        const result = state.run(std.testing.allocator);
        if (case.expected) |err| try std.testing.expectError(err, result) else try result;
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
    }
}

test "retained read client search cohort attributes a blocked fence after releasing earlier owners" {
    var state: Fixture = .{ .fault = .busy };
    var left: Fixture.Owner = .{ .state = &state, .id = 10 };
    var right: Fixture.Owner = .{ .state = &state, .id = 42 };
    var turn: CaptureQueue.Turn = .{};
    var opts = Fixture.options;
    opts.capture_turn = &turn;
    try std.testing.expectError(error.Backpressured, acquire(Fixture.Pin, std.testing.allocator, &.{ left.participant("", "m"), right.participant("m", null) }, opts));
    turn.conflict();
    turn.enter(.route, 0);
    try std.testing.expectEqual(42, turn.last_busy_group);
    try std.testing.expectEqual(1, turn.conflicts[@backingInt(CaptureQueue.Turn.Phase.fence)]);
    try std.testing.expectEqual(0, state.held);
    try std.testing.expectEqual(0, state.pinned);
}

test "retained read client search cohort rejects incomplete and duplicate routes before admission" {
    var state: Fixture = .{};
    var left: Fixture.Owner = .{ .state = &state, .id = 1 };
    var right: Fixture.Owner = .{ .state = &state, .id = 2 };
    for ([_][2]Participant(Fixture.Pin){
        .{ left.participant("", "m"), right.participant("n", null) },
        .{ left.participant("", "m"), right.participant("l", null) },
        .{ left.participant("", "m"), left.participant("m", null) },
        .{ left.participant("", "m"), right.participant("m", "z") },
    }) |parts| try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, std.testing.allocator, &parts, Fixture.options));
    var opts = Fixture.options;
    // A cold coordinator validates the token against the pinned domain.
    opts.metadata_group_id = 1;
    opts.metadata_incarnation = @as([32]u8, @splat('0'));
    try std.testing.expectError(error.CatalogGenerationChanged, acquireRouted(Fixture.Pin, std.testing.allocator, &.{left.participant("", null)}, &.{1}, opts));
    opts.metadata_group_id = 0;
    opts.metadata_incarnation = @as([32]u8, @splat('a'));
    try std.testing.expectError(error.CatalogGenerationChanged, acquireRouted(Fixture.Pin, std.testing.allocator, &.{left.participant("", null)}, &.{1}, opts));
    opts = Fixture.options;
    opts.deadline_ns = 0;
    try std.testing.expectError(error.Timeout, acquire(Fixture.Pin, std.testing.allocator, &.{left.participant("", null)}, opts));
    try std.testing.expectEqual(0, state.admitted);
}

test "retained read client search cohort binds lag to validated publications on every owner" {
    const a = std.testing.allocator;
    var state = Fixture{ .fault = .lost };
    try std.testing.expectError(error.ReadUnavailable, state.run(a));
    state = .{ .fault = .stale };
    try std.testing.expectError(error.IndexRebuilding, state.run(a));
    state = .{};
    try state.run(a);
    // Change the current participant while its peer lags. Even identical
    // local sequences cannot prove that a replacement coexisted with it.
    for ([_]@FieldType(Fixture, "changed"){ .missing, .replaced, .identity, .bounds }) |change| {
        state = .{ .fault = .stale, .changed = change };
        try std.testing.expectError(error.IndexRebuilding, state.run(a));
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
    }
    state = .{ .fault = .stale };
    try std.testing.expectError(error.IndexRebuilding, state.run(a));
}

test "retained read client search cohort never infers a primary identity across lag" {
    const opts = Options{ .table_id = 7, .topology_epoch = 8 };
    const Entry = struct { proof: Proof };
    var rows = [_]Entry{.{ .proof = .{
        .table_id = 7,
        .group_id = 1,
        .topology_epoch = 8,
        .read_revision = 10,
        .target_revision = 11,
        .identity_generation = 7,
        .publication = @splat(1),
        .range_digest = @splat(2),
    } }};
    const p = &rows[0].proof;
    try std.testing.expectError(error.CatalogGenerationChanged, p.check(opts, 1));
    try std.testing.expectError(error.CatalogGenerationChanged, p.fencedIdentity());
    p.read_revision = 11;
    p.target_revision = 12;
    p.target_identity_generation = 8;
    try std.testing.expect(try requiresPhysicalAlignment(&rows, opts));
    p.read_revision = 12;
    try std.testing.expectError(error.CatalogGenerationChanged, p.check(opts, 1));
    p.identity_generation = 8;
    p.target_identity_generation = null;
    try p.check(opts, 1);
    try std.testing.expect(!try requiresPhysicalAlignment(&rows, opts));
}

test "retained read client search cohort never splices lagging owners from two atomic batches" {
    const opts = Options{ .table_id = 7, .topology_epoch = 8 };
    const Entry = struct { proof: Proof };
    var rows: [4]Entry = undefined;
    // Unrelated local commits skew the sequence numbers. Each atomic batch
    // below changes all four owners, so a proper subset is never a cut.
    for (&rows, 1..) |*row, n| row.* = .{ .proof = .{
        .table_id = 7,
        .group_id = n,
        .topology_epoch = 8,
        .read_revision = 10 * n,
        .target_revision = 10 * n,
        .identity_generation = 4,
        .target_identity_generation = 4,
        .publication = @splat(@intCast(n)),
        .range_digest = @splat(@intCast(n)),
    } };
    try std.testing.expect(!try requiresPhysicalAlignment(&rows, opts));
    for (&rows) |*row| row.proof.target_revision += 1;
    for (0..16) |mask| {
        for (&rows, 0..) |*row, i| {
            row.proof.read_revision = 10 * (i + 1) + ((mask >> @intCast(i)) & 1);
        }
        // A complete old vector and every mixed vector need alignment.
        // The original target itself is the sole already proven cut.
        try std.testing.expectEqual(mask != 15, try requiresPhysicalAlignment(&rows, opts));
    }
}

test "retained read client search cohort applies freshness floors before choosing historical readers" {
    const a = std.testing.allocator;
    var opts = Fixture.options;
    opts.replay_budget = .init(null);
    var state = Fixture{ .alignment = .recover };
    var left = Fixture.Owner{ .state = &state, .id = 10, .lag = 0 };
    var right = Fixture.Owner{ .state = &state, .id = 4, .lag = 0 };
    const parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
    // A previous statement establishes only the floor domain.
    var initial = try acquire(Fixture.Pin, a, &parts, opts);
    opts.floor_domain = initial.revision_domain;
    try std.testing.expect(opts.floor_domain != null);
    initial.deinit();
    left.lag = 1;
    right.lag = 1;
    state = .{ .alignment = .recover };
    opts.minimums = &.{ 1230, 492 };
    var covered = try acquire(Fixture.Pin, a, &parts, opts);
    try std.testing.expectEqual(4, state.validated);
    covered.deinit();

    state = .{ .alignment = .recover };
    opts.minimums = &.{ 1231, 492 };
    var aligned = try acquire(Fixture.Pin, a, &parts, opts);
    try std.testing.expectEqual(1231, (try aligned.reader(10)).revision);
    try std.testing.expectEqual(493, (try aligned.reader(4)).revision);
    aligned.deinit();
    try std.testing.expectEqual(4, state.validated);

    state = .{ .alignment = .recover };
    opts.minimums = &.{ 1231, 494 };
    // A mismatched root must fail before even an impossible future floor
    // starts waiting. Release the entire cohort, including remote pins.
    var wrong = opts;
    wrong.floor_domain = @as([16]u8, @splat(0));
    try std.testing.expectError(error.InvalidQueryRequest, acquire(Fixture.Pin, a, &parts, wrong));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .alignment = .recover };
    try std.testing.expectError(error.StatementFloorPending, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(2, state.validated);
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    opts.minimums = &.{1231};
    try std.testing.expectError(error.InvalidQueryRequest, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(2, state.admitted);
}

test "retained read client search cohort waits for a reserved physical cut without readmission" {
    const Pin = struct {
        polls: usize = 0,

        pub fn hasReservation(_: *const @This()) bool {
            return true;
        }

        pub fn alignReserved(self: *@This()) !bool {
            self.polls += 1;
            return self.polls == 3;
        }

        pub fn revision(_: *@This()) u64 {
            return 13;
        }

        pub fn identity(_: *@This()) u64 {
            return 25;
        }

        pub fn deinit(_: *@This()) void {}

        fn reject(_: *anyopaque) anyerror!void {
            return error.Backpressured;
        }
    };
    var entries = [_]Reader(Pin){.{
        .proof = .{
            .table_id = 7,
            .group_id = 10,
            .topology_epoch = 8,
            .schema_version = 9,
            .read_revision = 12,
            .target_revision = 13,
            .identity_generation = 21,
            .target_identity_generation = 25,
            .publication = @splat(5),
            .range_digest = @splat(8),
        },
        .fenced = .{ .revision = 13, .identity = 25 },
        .value = .{},
    }};
    const reader = &entries[0];
    const part = Participant(Pin){ .ctx = reader, .group_id = 10, .admit = Pin.reject, .capture = undefined, .pin = undefined };
    var opts = Fixture.options;
    opts.replay_budget = .init(null);
    try alignAtFence(Pin, std.testing.allocator, &.{part}, &entries, opts);
    try std.testing.expectEqual(3, reader.value.polls);
    try std.testing.expectEqual(13, reader.proof.read_revision);
    try std.testing.expectEqual(25, reader.proof.identity_generation);
}

test "retained read client search cohort aligns exact targets after releasing fences without history" {
    const a = std.testing.allocator;
    for ([_]@FieldType(Fixture, "alignment"){ .recover, .overtake, .replace, .cancel, .lost }) |mode| {
        var queue: CaptureQueue = .{};
        var current = CaptureQueue.Turn{ .queue = &queue };
        defer current.leave();
        var next = CaptureQueue.Turn{ .queue = &queue };
        defer next.leave();
        try std.testing.expect(current.ready(true));
        try std.testing.expect(!next.ready(false));
        var state = Fixture{ .alignment = mode, .successor = &next };
        var left = Fixture.Owner{ .state = &state, .id = 10 };
        var right = Fixture.Owner{ .state = &state, .id = 4 };
        var opts = Fixture.options;
        opts.capture_turn = &current;
        opts.replay_budget = .init(null);
        opts.cancellation = .fromAtomic(&state.signal);
        const attempt = acquire(Fixture.Pin, a, &.{ left.participant("", "m"), right.participant("m", null) }, opts);
        switch (mode) {
            .recover => {
                var cohort = try attempt;
                defer cohort.deinit();
                try std.testing.expectEqual(1231, (try cohort.reader(10)).revision);
                try std.testing.expectEqual(493, (try cohort.reader(4)).revision);
                try std.testing.expectEqual(4, state.validated);
            },
            .overtake, .replace => try std.testing.expectError(error.IndexRebuilding, attempt),
            .cancel => try std.testing.expectError(error.Cancelled, attempt),
            .lost => try std.testing.expectError(error.ReadUnavailable, attempt),
            .none => unreachable,
        }
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
    }
}

test "retained read client search cohort converges skewed owners or releases a stalled cohort" {
    for ([_]bool{ false, true }) |stalled| {
        var state = Fixture{ .alignment = .recover, .width = 3 };
        var a = Fixture.Owner{ .state = &state, .id = 1, .initial = 103, .lag = 2, .delayed = 1 };
        var b = Fixture.Owner{ .state = &state, .id = 2, .initial = 206 };
        var c = Fixture.Owner{ .state = &state, .id = 3, .initial = 305, .lag = 4, .delayed = if (stalled) 500 else 2 };
        var opts = Fixture.options;
        const clock = RoutingBudget.init(null);
        opts.replay_budget = .init(if (stalled) clock.nowNs() + 20 * std.time.ns_per_ms else null);
        const attempt = acquire(Fixture.Pin, std.testing.allocator, &.{ a.participant("", "j"), b.participant("j", "q"), c.participant("q", null) }, opts);
        if (stalled) {
            try std.testing.expectError(error.IndexRebuilding, attempt);
        } else {
            var pins = try attempt;
            defer pins.deinit();
            for ([_]u64{ 105, 207, 309 }, 1..) |revision, id| try std.testing.expectEqual(revision, (try pins.reader(id)).revision);
            // Three initial pins and 2 + 1 + 3 independent replacements.
            try std.testing.expectEqual(9, state.validated);
        }
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
    }
}

test "retained read client search cohort drops local fences before remote cleanup on partial capture" {
    const Probe = struct {
        order: *[3]u8,
        count: *usize,
        id: u8,

        fn validate(_: *anyopaque) !void {}
        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.order[self.count.*] = self.id;
            self.count.* += 1;
        }
        fn fence(self: *@This(), remote: bool) Fence {
            return .{ .remote = remote, .ptr = self, .validate_fn = validate, .release_fn = release };
        }
    };
    var order: [3]u8 = undefined;
    var count: usize = 0;
    var probes: [3]Probe = undefined;
    for (&probes, 0..) |*probe, i| probe.* = .{ .order = &order, .count = &count, .id = @intCast(i) };
    var fences = [_]Fence{ probes[0].fence(false), probes[1].fence(false), probes[2].fence(true), undefined };
    var held: usize = 3;
    releaseFences(&fences, &held);
    releaseFences(&fences, &held);
    try std.testing.expectEqual(3, count);
    try std.testing.expectEqualSlices(u8, &.{ 1, 0, 2 }, &order);
}

test "retained read client search cohort one owner needs no coordinator history during replay" {
    const a = std.testing.allocator;
    var opts = Fixture.options;
    opts.replay_budget = .init(null);
    opts.allow_single_publication = true;
    var state = Fixture{ .width = 1, .alignment = .recover };
    var owner = Fixture.Owner{ .state = &state, .id = 1, .initial = 103, .lag = 2 };
    const parts = [_]Participant(Fixture.Pin){owner.participant("", null)};
    var page = try acquire(Fixture.Pin, a, &parts, opts);
    defer page.deinit();
    try std.testing.expectEqual(103, page.readers[0].proof.read_revision);
    try std.testing.expectEqual(105, page.readers[0].proof.target_revision);
    try std.testing.expectEqual(1, state.admitted);
}

test "retained read client search cohort selects complete logical history without witnesses" {
    const timeline = @import("antfly_local_sources").storage_statement_read_fence.timeline;
    const T = timeline.Time;
    const a = T.tick(103);
    const b = try a.next();
    const c = try b.next();
    const zero = T.tick(0);
    // Clock rollback cannot admit a new fast write below a replicated close.
    try std.testing.expectEqual(c, try timeline.earliest(10, zero, a, b));
    try std.testing.expectEqual(b, try timeline.decision(2, &.{ b, a }));
    try std.testing.expectError(error.IncompletePrepare, timeline.decision(2, &.{a}));
    const dense = [_]timeline.Interval{.{ .since = a, .upper = try c.next() }};
    const sparse = [_]timeline.Interval{ try timeline.Interval.point(a), try timeline.Interval.point(c) };
    const primary = timeline.Component{
        .lineage = @splat(1),
        .closed = c,
        .close_position = 10,
        .applied_position = 11,
        .unresolved_min = null,
        .history = &dense,
    };
    var sources = [_]timeline.Component{ primary, primary, primary };
    var scratch: [sources.len]usize = undefined;
    sources[0].history = &sparse;
    sources[1].unresolved_min = b;
    try std.testing.expectEqual(@as(?T, a), try timeline.select(&sources, zero, &scratch));
    sources[1].unresolved_min = null;
    sources[2].closed = b;
    try std.testing.expectEqual(@as(?T, null), try timeline.select(&sources, b, &scratch));
    try std.testing.expectEqual(@as(?T, a), try timeline.select(&sources, zero, &scratch));
    sources[2].closed = c;
    try std.testing.expectEqual(@as(?T, c), try timeline.select(&sources, b, &scratch));
    sources[1].applied_position = 9;
    try std.testing.expectError(error.CloseNotApplied, timeline.select(&sources, zero, &scratch));
    sources[1] = primary;
    sources[0].lineage = @splat(2);
    try std.testing.expectError(error.IncompatibleTimeline, timeline.select(&sources, zero, &scratch));
}

test "retained read client search cohort preserves idle close wakes across control rounds" {
    try @import("../data/statement_close.zig").checkControlWake();
}

test "retained read client search cohort preserves idle close slices across lookup timeouts" {
    try @import("../data/statement_close.zig").checkCloseSchedule();
}

test "retained read client search cohort keeps both close ticks across clock rollback" {
    try @import("../data/statement_close.zig").checkObservedCloseRollback();
}

test "retained read client search cohort checks idle close leadership and active ownership" {
    try @import("../data/statement_close.zig").checkAdmission();
}

test "retained read client search cohort requires a bound ordered statement envelope" {
    try @import("../data/statement_entry.zig").checkOrderedEnvelope();
}

test "retained read client search cohort join forks inside overlap and unwinds failed captures" {
    const Probe = struct {
        state: *Fixture,
        calls: usize = 0,
        reject: bool,
        closes: usize = 0,
        blocked_local: bool = false,
        cleanup_ms: u32 = 0,

        fn validate(_: *anyopaque) !void {}

        fn close(ptr: *anyopaque) void {
            const p: *@This() = @ptrCast(@alignCast(ptr));
            p.closes += 1;
            p.blocked_local = p.state.held != 0;
        }

        fn fork(ptr: *anyopaque, batch: *FenceBatch) !void {
            const p: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(p.state.width, p.state.held);
            try std.testing.expectEqual(p.state.width, p.state.pinned);
            try std.testing.expectEqual(0, p.state.validated);
            p.calls += 1;
            batch.append(.{ .ptr = ptr, .remote = true, .cleanup_timeout_ms = &p.cleanup_ms, .validate_fn = validate, .release_fn = close });
            if (p.reject) return error.Backpressured;
        }
    };
    for (0..4) |scenario| {
        var state = Fixture{};
        if (scenario == 2) state.fault = .stale;
        if (scenario == 3) state.fault = .lost;
        var probe = Probe{ .state = &state, .reject = scenario == 1 };
        var first = Fixture.Owner{ .state = &state, .id = 10 };
        var second = Fixture.Owner{ .state = &state, .id = 4 };
        const parts = [_]Participant(Fixture.Pin){ first.participant("", "m"), second.participant("m", null) };
        var opts = Fixture.options;
        opts.companion = .{ .ptr = &probe, .fence_count = 1, .capture = Probe.fork };
        const result = acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
        switch (scenario) {
            0 => {
                var cohort = try result;
                defer cohort.deinit();
                try std.testing.expectEqual(0, state.held);
                try std.testing.expectEqual(2, state.validated);
            },
            1 => try std.testing.expectError(error.Backpressured, result),
            2 => try std.testing.expectError(error.IndexRebuilding, result),
            else => try std.testing.expectError(error.ReadUnavailable, result),
        }
        try std.testing.expectEqual(@as(usize, if (scenario == 2) 0 else 1), probe.calls);
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(probe.calls, probe.closes);
        try std.testing.expect(!probe.blocked_local);
        if (probe.calls != 0) try std.testing.expect(probe.cleanup_ms > 0 and probe.cleanup_ms <= 100);
    }
}

test "retained read client search cohort drains timeline siblings on failed admission and incompatible cuts" {
    const a = std.testing.allocator;
    const T = visibility_clock.Time;
    const pool = try ParallelCapture.create(a, std.testing.io, 2);
    defer pool.destroy();
    var options = Fixture.options;
    options.required_lineage = @splat(1);
    options.parallel = pool;
    for (0..6) |trial| {
        const x = visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(2), .upper = T.tick(8) }, 5, 6);
        const y = visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(if (trial == 1) 8 else 5), .upper = T.tick(10) }, 40, 41);
        var first = Fixture{ .independent = true, .width = 1, .windows = .{ x, x } };
        var second = Fixture{ .independent = true, .width = 1, .windows = .{ y, y } };
        var left = Fixture.Owner{ .state = &first, .id = 10 };
        var right = Fixture.Owner{ .state = &second, .id = 4 };
        var parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
        // An independently pinned remote sibling must unwind on
        // incompatible windows and failed sibling admission, exactly like
        // a local reader. Exporting a short fence here would be a bug.
        parts[1].pin_published = struct {
            fn pin(ptr: *anyopaque) !Reader(Fixture.Pin) {
                const a_inner = std.testing.allocator;
                const fence = (try Fixture.Owner.capture(ptr, a_inner)).?;
                defer fence.release_fn(fence.ptr);
                var entry = try Fixture.Owner.pin(ptr, a_inner, fence);
                try fence.validate_fn(fence.ptr);
                entry.remote = true;
                return entry;
            }
        }.pin;
        parts[1].capture = struct {
            fn reject(_: *anyopaque, _: std.mem.Allocator) !?Fence {
                return error.UnexpectedExportedFence;
            }
        }.reject;
        if (trial == 0 or trial == 3) parts[0].admit = struct {
            fn reject(_: *anyopaque) !void {
                return error.ReadUnavailable;
            }
        }.reject;
        if (trial == 4) parts[0].admit = struct {
            fn reject(_: *anyopaque) !void {
                return error.GroupLeaderUnavailable;
            }
        }.reject;
        if (trial == 5) parts[0].admit = struct {
            fn reject(_: *anyopaque) !void {
                return error.TopologyChanged;
            }
        }.reject;
        if (trial >= 3) {
            parts[1].admit = struct {
                fn reject(_: *anyopaque) !void {
                    return error.InvalidQueryRequest;
                }
            }.reject;
            try std.testing.expectError(error.InvalidQueryRequest, acquireRouted(Fixture.Pin, a, &parts, &.{ 10, 4 }, options));
            try std.testing.expectEqual(0, first.pinned + second.pinned + first.held + second.held);
            continue;
        }
        const attempt = acquireRouted(Fixture.Pin, a, &parts, &.{ 10, 4 }, options);
        if (trial == 2) {
            var cohort = try attempt;
            defer cohort.deinit();
            try std.testing.expect(cohort.read_time != null);
            _ = try cohort.orderedReaders(&.{ 10, 4 });
        } else try std.testing.expectError(if (trial == 0) error.ReadUnavailable else error.IndexRebuilding, attempt);
        try std.testing.expectEqual(1, second.validated);
        try std.testing.expectEqual(0, first.pinned + second.pinned + first.held + second.held);
    }
}

test "retained read client search cohort closes rejected remote replacements once and orders mixed refresh failures" {
    const Probe = struct {
        owner: Fixture.Owner,
        leases: [3]Lease = @splat(.{}),
        failure: ?anyerror = null,

        const Lease = struct {
            assignments: usize = 0,
            closes: usize = 0,
            closed_with_ms: u32 = 0,

            fn check(self: *const @This(), remote: bool, closed: bool) !void {
                try std.testing.expectEqual(@as(usize, @intFromBool(closed)), self.closes);
                try std.testing.expectEqual(@as(usize, @intFromBool(remote and closed)), self.assignments);
                try std.testing.expectEqual(@as(u32, if (remote and closed) 100 else 0), self.closed_with_ms);
            }
        };
        const Pin = struct {
            base: Fixture.Pin,
            lease: *Lease,
            timeout_ms: u32 = 0,

            pub fn setCleanupTimeout(self: *@This(), ms: u32) void {
                self.lease.assignments += 1;
                self.timeout_ms = ms;
            }
            pub fn deinit(self: *@This()) void {
                self.lease.closes += 1;
                self.lease.closed_with_ms = self.timeout_ms;
                self.base.deinit();
            }
        };

        fn get(raw: *anyopaque) *@This() {
            return @fieldParentPtr("owner", Fixture.Owner.get(raw));
        }
        fn capture(raw: *anyopaque, a: std.mem.Allocator) !?Fence {
            const self = get(raw);
            if (self.owner.id == 3) return error.UnexpectedExportedFence;
            if (self.failure) |err| return err;
            return Fixture.Owner.capture(raw, a);
        }
        fn pin(raw: *anyopaque, a: std.mem.Allocator, fence: Fence) !Reader(Pin) {
            const self = get(raw);
            const issued = try Fixture.Owner.pin(raw, a, fence);
            return .{
                .proof = issued.proof,
                .value = .{ .base = issued.value, .lease = &self.leases[self.owner.state.total_pins - 1] },
            };
        }
        fn published(raw: *anyopaque) !Reader(Pin) {
            const a = std.testing.allocator;
            const fence = (try Fixture.Owner.capture(raw, a)) orelse return error.Backpressured;
            var result: ?Reader(Pin) = null;
            errdefer if (result) |*entry| entry.value.deinit();
            defer fence.release_fn(fence.ptr);
            result = try pin(raw, a, fence);
            try fence.validate_fn(fence.ptr);
            result.?.remote = true;
            return result.?;
        }
    };
    const pool = try ParallelCapture.create(std.testing.allocator, std.testing.io, 3);
    defer pool.destroy();
    const Scenario = enum { peer_ok, peer_busy, denied };
    for ([_]Scenario{ .peer_ok, .peer_busy, .denied }) |scenario| {
        var states: [3]Fixture = undefined;
        var probes: [3]Probe = undefined;
        var parts: [3]Participant(Probe.Pin) = undefined;
        var readers: [3]Reader(Probe.Pin) = undefined;
        for (&states, &probes, &parts, 1..) |*state, *probe, *part, id| {
            const window = visibility_clock.Window.init(@splat(1), @splat(@intCast(id)), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(8) }, 5, 6);
            state.* = .{ .independent = true, .width = 1, .idle_id = id, .windows = .{ window, window }, .next_idle = window, .alignment = .recover };
            probe.* = .{ .owner = .{ .state = state, .id = id, .lag = 0 } };
            part.* = .{
                .ctx = &probe.owner,
                .group_id = id,
                .admit = Fixture.Owner.admit,
                .capture = Probe.capture,
                .pin = Probe.pin,
                .recapturable = id != 3,
                .pin_published = if (id == 3) Probe.published else null,
            };
        }
        var turn: CaptureQueue.Turn = .{};
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        opts.capture_turn = &turn;
        var pinned: usize = 0;
        {
            defer releaseReaders(Probe.Pin, readers[0..pinned]);
            try captureIndependentWindows(Probe.Pin, .{ .open = &pinned }, &parts, &readers, opts, pool);
            // All selected slots start in separate lanes. The remote pin
            // passes its own fence, then fails the publication comparison.
            if (scenario != .peer_ok) probes[0].failure = error.Backpressured;
            if (scenario == .denied) probes[1].failure = error.PermissionDenied;
            states[2].alignment = .replace;
            const refresh = CaptureSet{ .refresh = if (scenario == .denied) &.{ 0, 1, 2 } else &.{ 0, 2 } };
            const result = captureIndependentWindows(Probe.Pin, refresh, &parts, &readers, opts, pool);
            // Route order breaks a pressure/generation tie. A later
            // permission denial takes precedence over both.
            const expected: anyerror = switch (scenario) {
                .peer_ok => error.CatalogGenerationChanged,
                .peer_busy => error.Backpressured,
                .denied => error.PermissionDenied,
            };
            const group: u64 = switch (scenario) {
                .peer_ok => 3,
                .peer_busy => 1,
                .denied => 2,
            };
            try std.testing.expectError(expected, result);
            try std.testing.expectEqual(group, turn.group);
            try std.testing.expectEqual(2, states[2].validated);
            try probes[2].leases[1].check(true, true);
            try probes[2].leases[0].check(true, false);
            try probes[0].leases[0].check(false, scenario == .peer_ok);
            try std.testing.expect(readers[2].value.lease == &probes[2].leases[0]);
            try std.testing.expect(readers[0].value.lease == &probes[0].leases[@intFromBool(scenario == .peer_ok)]);
            if (scenario == .peer_busy) {
                // Exercise a second refresh of the surviving slots. Only
                // the local peer can reuse its original admission.
                probes[0].failure = null;
                states[2].alignment = .recover;
                try captureIndependentWindows(Probe.Pin, refresh, &parts, &readers, opts, pool);
                try std.testing.expectEqual(3, states[2].admitted);
                try probes[2].leases[0].check(true, true);
                try probes[2].leases[2].check(true, false);
            }
            try std.testing.expectEqual(1, states[0].admitted);
            try std.testing.expectEqual(1, states[1].total_pins);
            for (&states) |*state| {
                try std.testing.expectEqual(1, state.pinned);
                try std.testing.expectEqual(0, state.held);
            }
        }
        for (&states, &probes, 0..) |*state, *probe, i| {
            try std.testing.expectEqual(0, state.pinned + state.held);
            for (probe.leases[0..state.total_pins]) |*lease| try lease.check(i == 2, true);
        }
    }
}

test "retained read client search cohort attributes only the work of each retried shard" {
    var first = CaptureCost{};
    var busy = CaptureCost{};
    first.add(.{ .elapsed_ns = 10, .queue_ns = 3, .cpu_ns = 4, .lock_ns = 1, .reader_io = .{ .reader_route_ns = 1, .reader_release_ns = 3 } });
    busy.add(.{ .elapsed_ns = 14, .cpu_ns = 12, .lock_ns = 2, .reader_io = .{ .reader_route_ns = 8 } });
    first.add(.{ .elapsed_ns = 8, .cpu_ns = 1, .backoff_ns = 6, .reader_io = .{ .reader_route_ns = 1, .reader_validation_ns = 1 } });
    try std.testing.expectEqual(2, first.reader_io.reader_route_ns);
    try std.testing.expectEqual(3, first.reader_io.reader_release_ns);
    try std.testing.expectEqual(1, first.reader_io.reader_validation_ns);
    try std.testing.expectEqual(0, first.reader_io.reader_prefix_ns);
    try std.testing.expect(first.elapsed_ns > busy.elapsed_ns);
    try std.testing.expectEqual(18, first.elapsed_ns);
    try std.testing.expectEqual(3, first.queue_ns);
    try std.testing.expectEqual(5, first.cpu_ns.?);
    try std.testing.expectEqual(1, first.lock_ns);
    try std.testing.expectEqual(6, first.backoff_ns);
    first.add(.{ .elapsed_ns = 1, .cpu_ns = null });
    first.add(.{ .elapsed_ns = 1, .cpu_ns = 1 });
    try std.testing.expect(first.cpu_ns == null);
}

test "retained read client search cohort interrupts only failed published pin cooldowns on local apply" {
    const ms = std.time.ns_per_ms;
    const Scenario = enum { applied, raced, released, stationary, timeout, no_position, busy, cancelled, deadline };
    const Probe = struct {
        owner: Fixture.Owner,
        scenario: Scenario,
        ns: u64 = 0,
        position: u64 = 41,
        hint: PositionHint = .{ .load = current },
        attempts: usize = 0,

        fn get(raw: *anyopaque) *@This() {
            return @fieldParentPtr("owner", Fixture.Owner.get(raw));
        }
        fn now(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return .{ .nanoseconds = self.ns };
        }
        fn sleep(raw: ?*anyopaque, timeout: std.Io.Timeout) std.Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (timeout != .duration or timeout.duration.clock != .awake or self.owner.state.held != 0) return error.Canceled;
            self.ns += @intCast(timeout.duration.raw.nanoseconds);
        }
        fn capture(raw: *anyopaque, a: std.mem.Allocator) !?Fence {
            var fence = (try Fixture.Owner.capture(raw, a)) orelse return null;
            fence.release_fn = release;
            return fence;
        }

        fn release(raw: *anyopaque) void {
            const self = get(raw);
            Fixture.Owner.release(raw);
            // The owner finishes applying once. A waiter that sampled
            // after cleanup would never see another notification.
            if (self.scenario == .released and self.hint.insufficient_prefix != 0)
                self.position += 1;
        }

        fn pin(raw: *anyopaque, a: std.mem.Allocator, fence: Fence) !Reader(Fixture.Pin) {
            const self = get(raw);
            const state = self.owner.state;
            try std.testing.expectEqual(1, state.held);
            try std.testing.expectEqual(0, self.hint.insufficient_prefix);
            if (self.scenario == .released and state.displaced == 0)
                self.hint.insufficient_prefix = self.position;
            // The first completion may be unrelated. A second failed pin
            // must watch the new cursor and acquire another full proof.
            if (state.displaced == 0 or (self.scenario == .applied and state.displaced == 1)) {
                state.displaced += 1;
                if (self.scenario == .busy) return error.Backpressured;
                return error.ReadUnavailable;
            }
            return Fixture.Owner.pin(raw, a, fence);
        }
        fn current(raw: *anyopaque) ?u64 {
            const self = get(raw);
            self.owner.probed += 1;
            if (self.scenario == .no_position or self.owner.state.held != 0) return null;
            return self.position;
        }
        fn park(raw: *anyopaque, position: u64, duration: u64, _: ?*ProgressTiming) !?ProgressWake {
            const self = get(raw);
            try std.testing.expectEqual(0, self.owner.state.held + self.owner.state.pinned);
            if (self.scenario == .released) {
                try std.testing.expectEqual(position + 1, self.position);
                return null;
            }
            try std.testing.expectEqual(self.position, position);
            self.attempts += 1;
            try std.testing.expectEqual(self.attempts * ms, duration);
            switch (self.scenario) {
                .timeout => {
                    self.ns += duration;
                    return .unchanged;
                },
                .cancelled => self.owner.state.signal.store(true, .release),
                .applied, .raced => self.position += 1,
                .stationary => {},
                else => return error.TestUnexpectedResult,
            }
            self.ns += ms / 4;
            if (self.scenario == .applied) return .{ .applied = self.position };
            // Registration lost a race, or was unavailable. Only a new
            // completion can skip the rest of the original cooldown.
            return null;
        }
    };

    var ops = std.Io.failing.vtable.*;
    ops.now = Probe.now;
    ops.sleep = Probe.sleep;
    const pool = try ParallelCapture.create(std.testing.allocator, std.testing.io, 1);
    defer pool.destroy();
    for (std.enums.values(Scenario)) |scenario| {
        const window = visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(8) }, 42, 43);
        var state = Fixture{ .independent = true, .width = 1, .windows = .{ window, window } };
        var probe = Probe{ .owner = .{ .state = &state, .id = 4 }, .scenario = scenario };
        probe.hint.last_retry = 99;
        var part = probe.owner.participant("", null);
        part.capture = Probe.capture;
        part.pin = Probe.pin;
        part.recapturable = true;
        part.position_hint = &probe.hint;
        part.wait_position = Probe.park;
        var turn: CaptureQueue.Turn = .{};
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        opts.capture_turn = &turn;
        opts.cancellation = .fromAtomic(&state.signal);
        opts.replay_budget = .initIo(if (scenario == .deadline) ms else null, .{ .userdata = &probe, .vtable = &ops });
        var readers: [1]Reader(Fixture.Pin) = undefined;
        var pinned: usize = 0;
        {
            defer releaseReaders(Fixture.Pin, readers[0..pinned]);
            const result = captureIndependentWindows(Fixture.Pin, .{ .open = &pinned }, &.{part}, &readers, opts, pool);
            switch (scenario) {
                .cancelled => try std.testing.expectError(error.Cancelled, result),
                .deadline => try std.testing.expectError(error.ReadUnavailable, result),
                else => try result,
            }
            const served = scenario != .cancelled and scenario != .deadline;
            try std.testing.expectEqual(@as(usize, @intFromBool(served)), pinned);
            try std.testing.expectEqual(pinned, state.validated);
            try std.testing.expectEqual(pinned + state.displaced, state.admitted);
            try std.testing.expectEqual(if (served) state.displaced else 0, turn.window_retries);
        }
        try std.testing.expectEqual(0, state.held + state.pinned);
        try std.testing.expectEqual(99, probe.hint.last_retry);
        if (scenario == .released) {
            try std.testing.expectEqual(42, probe.position);
            try std.testing.expectEqual(1, probe.owner.probed);
        }
        try std.testing.expectEqual(0, turn.alignment_parks + turn.alignment_wakes);
        try std.testing.expectEqual(state.displaced, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.pin)]);
        const wakes: usize = if (scenario == .applied) 2 else 0;
        try std.testing.expectEqual(wakes, turn.capture_wakes);
        try std.testing.expectEqual(wakes + @as(usize, @intFromBool(scenario == .timeout)), turn.capture_parks);
        const elapsed: u64 = switch (scenario) {
            .deadline, .released => 0,
            .applied => ms / 2,
            .raced, .cancelled => ms / 4,
            else => ms,
        };
        try std.testing.expectEqual(elapsed, probe.ns);
        if (scenario == .busy or scenario == .deadline) try std.testing.expectEqual(0, probe.owner.probed);
    }
}

test "retained read client search cohort shares one cooldown across inline reserved owners" {
    // Saturate all lanes, then just the first and third. The other lanes
    // use the real executor and never fail, so their scheduling cannot
    // advance the synthetic clock or affect the inline owners' readiness.
    const Eager = struct {
        inner: std.Io,
        mask: u16,
        offers: usize = 0,
        seen: std.atomic.Value(u16) = .init(0),
        before_wait: u16 = 0,
        now_ns: std.atomic.Value(u64) = .init(0),

        fn submit(raw: ?*anyopaque, group: *std.Io.Group, bytes: []const u8, alignment: std.mem.Alignment, start: *const fn (*const anyopaque) void) void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const bit = @as(u16, 1) << @intCast(self.offers);
            self.offers += 1;
            if (self.mask & bit != 0) return start(bytes.ptr);
            self.inner.vtable.groupAsync(self.inner.userdata, group, bytes, alignment, start);
        }
        fn join(raw: ?*anyopaque, group: *std.Io.Group, token: *anyopaque) std.Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try self.inner.vtable.groupAwait(self.inner.userdata, group, token);
        }
        fn now(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return .{ .nanoseconds = self.now_ns.load(.monotonic) };
        }
        fn sleep(raw: ?*anyopaque, timeout: std.Io.Timeout) std.Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (timeout != .duration or timeout.duration.clock != .awake) return error.Canceled;
            const ns: u64 = @intCast(timeout.duration.raw.nanoseconds);
            if (self.now_ns.fetchAdd(ns, .monotonic) == 0) self.before_wait = self.seen.load(.acquire);
        }
    };
    const Fault = enum { none, on_retry, mixed };
    const Probe = struct {
        owner: Fixture.Owner,
        backend: *Eager,
        fault: Fault,

        fn capture(raw: *anyopaque, a: std.mem.Allocator) !?Fence {
            const owner = Fixture.Owner.get(raw);
            const self: *@This() = @fieldParentPtr("owner", owner);
            const bit = @as(u16, 1) << @intCast(owner.id - 1);
            const previous = self.backend.seen.fetchOr(bit, .release);
            if (self.fault == .mixed) {
                // A failed first attempt must still let its reserved
                // siblings report a denial and return any successful pin.
                if (owner.id == 1) return error.CatalogGenerationChanged;
                if (owner.id == 2 or owner.id == 3) return error.PermissionDenied;
            } else {
                if (self.backend.mask & bit != 0 and previous & bit == 0) return null;
                if (self.fault == .on_retry and owner.id == 2) return error.PermissionDenied;
            }
            return Fixture.Owner.capture(raw, a);
        }
    };
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{ .async_limit = .limited(4) });
    defer threaded.deinit();
    var ops = std.Io.failing.vtable.*;
    ops.groupAsync = Eager.submit;
    ops.groupAwait = Eager.join;
    ops.now = Eager.now;
    ops.sleep = Eager.sleep;
    for ([_]u16{ 0b1111, 0b0101, 0b1111, 0b1111 }, [_]Fault{ .none, .none, .on_retry, .mixed }) |mask, fault| {
        var backend = Eager{ .inner = threaded.io(), .mask = mask };
        const io = std.Io{ .userdata = &backend, .vtable = &ops };
        const pool = try ParallelCapture.create(a, io, 4);
        defer pool.destroy();
        var states: [16]Fixture = @splat(.{ .independent = true, .width = 1 });
        var probes: [16]Probe = undefined;
        var parts: [16]Participant(Fixture.Pin) = undefined;
        var readers: [16]Reader(Fixture.Pin) = undefined;
        for (&parts, &probes, &states, 1..) |*part, *probe, *state, id| {
            const window = visibility_clock.Window.init(@splat(1), @splat(@intCast(id)), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(8) }, 5, 6);
            state.windows = .{ window, window };
            probe.* = .{ .owner = .{ .state = state, .id = id }, .backend = &backend, .fault = fault };
            part.* = probe.owner.participant("", null);
            part.capture = Probe.capture;
            part.recapturable = true;
        }
        var opts = Fixture.options;
        var turn: CaptureQueue.Turn = .{};
        opts.capture_turn = &turn;
        opts.required_lineage = @splat(1);
        opts.replay_budget = .initIo(null, io);
        var pinned: usize = 0;
        {
            defer releaseReaders(Fixture.Pin, readers[0..pinned]);
            const result = captureIndependentWindows(Fixture.Pin, .{ .open = &pinned }, &parts, &readers, opts, pool);
            if (fault != .none) {
                try std.testing.expectError(error.PermissionDenied, result);
                try std.testing.expectEqual(2, turn.group);
                try std.testing.expectEqual(0, states[1].total_pins);
                try std.testing.expect(pinned > 0);
            } else {
                try result;
                try std.testing.expectEqual(16, pinned);
                try std.testing.expectEqual(@as(usize, @popCount(mask)), turn.window_retries);
                for (readers, 1..) |reader, id| try std.testing.expectEqual(id, reader.proof.group_id);
            }
            try std.testing.expectEqual(4, backend.offers);
            // The executor may run a delegated offer inline under pressure.
            try std.testing.expect(turn.inline_capture_lanes >= @popCount(mask) and turn.inline_capture_lanes <= 4);
            // Only assert about caller-owned slots when actual workers
            // may have claimed a range but not yet reached its probe.
            if (fault == .mixed) {
                try std.testing.expectEqual(mask, backend.seen.load(.acquire));
                try std.testing.expectEqual(1, pinned);
                try std.testing.expectEqual(4, readers[0].proof.group_id);
                try std.testing.expectEqual(0, backend.now_ns.load(.monotonic));
            } else {
                const required: u16 = if (mask == 0b1111) 0xffff else mask;
                try std.testing.expectEqual(required, backend.before_wait & required);
                try std.testing.expectEqual(@as(usize, @popCount(mask)), turn.fence_misses);
                try std.testing.expectEqual(std.time.ns_per_ms, backend.now_ns.load(.monotonic));
            }
        }
        for (states, 0..) |state, i| {
            const visited = fault != .mixed or i < 4;
            try std.testing.expectEqual(@as(usize, @intFromBool(visited)), state.admitted);
            try std.testing.expectEqual(0, state.held + state.pinned);
        }
    }
}

test "retained read client search cohort spends owner cooldown on unvisited ranges" {
    const Clock = struct {
        now_ns: std.atomic.Value(u64) = .init(0),
        slept_ns: std.atomic.Value(u64) = .init(0),
        serial: bool,
        second_retried: bool = false,
        fn now(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return .{ .nanoseconds = self.now_ns.load(.monotonic) };
        }
        fn sleep(raw: ?*anyopaque, timeout: std.Io.Timeout) std.Io.Cancelable!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (timeout != .duration or timeout.duration.clock != .awake) return error.Canceled;
            const ns: u64 = @intCast(timeout.duration.raw.nanoseconds);
            _ = self.now_ns.fetchAdd(ns, .monotonic);
            _ = self.slept_ns.fetchAdd(ns, .monotonic);
        }
    };
    const Probe = struct {
        owner: Fixture.Owner,
        clock: *Clock,
        deny: bool,

        fn capture(raw: *anyopaque, a: std.mem.Allocator) !?Fence {
            const owner = Fixture.Owner.get(raw);
            const self: *@This() = @fieldParentPtr("owner", owner);
            owner.probed += 1;
            if (owner.id == 65) {
                // Cover half the first cooldown. A single lane must sleep
                // the remaining half once, never once per owner.
                _ = self.clock.now_ns.fetchAdd(500 * std.time.ns_per_us, .monotonic);
            } else if (owner.probed == 1) {
                return null;
            } else if (self.deny and owner.id == 3) {
                return error.PermissionDenied;
            } else if (self.clock.serial) {
                if (owner.id == 1) {
                    if (owner.probed == 2) return null;
                    try std.testing.expect(self.clock.second_retried);
                }
                if (owner.id == 2) self.clock.second_retried = true;
            }
            return Fixture.Owner.capture(raw, a);
        }
    };
    const a = std.testing.allocator;
    var ops = std.Io.failing.vtable.*;
    ops.now = Clock.now;
    ops.sleep = Clock.sleep;
    for ([_]usize{ 1, 4 }) |width| {
        const pool = try ParallelCapture.create(a, std.testing.io, width);
        defer pool.destroy();
        for ([_]bool{ false, true }) |deny| {
            var clock: Clock = .{ .serial = width == 1 };
            var states: [65]Fixture = @splat(.{ .independent = true, .width = 1 });
            var probes: [65]Probe = undefined;
            var parts: [65]Participant(Fixture.Pin) = undefined;
            var readers: [65]Reader(Fixture.Pin) = undefined;
            for (&parts, &probes, &states, 1..) |*part, *probe, *state, id| {
                const window = visibility_clock.Window.init(@splat(1), @splat(@intCast(id)), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(8) }, 5, 6);
                state.windows = .{ window, window };
                probe.* = .{ .owner = .{ .state = state, .id = id }, .clock = &clock, .deny = deny };
                part.* = probe.owner.participant("", null);
                part.capture = Probe.capture;
                part.recapturable = true;
            }
            var opts = Fixture.options;
            var turn: CaptureQueue.Turn = .{};
            opts.capture_turn = &turn;
            opts.required_lineage = @splat(1);
            opts.replay_budget = .initIo(null, .{ .userdata = &clock, .vtable = &ops });
            var pinned: usize = 0;
            {
                defer releaseReaders(Fixture.Pin, readers[0..pinned]);
                const result = captureIndependentWindows(Fixture.Pin, .{ .open = &pinned }, &parts, &readers, opts, pool);
                if (deny) {
                    try std.testing.expectError(error.PermissionDenied, result);
                    try std.testing.expectEqual(3, turn.group);
                    try std.testing.expectEqual(0, states[2].pinned);
                } else {
                    try result;
                    try std.testing.expectEqual(65, pinned);
                    try std.testing.expectEqual(@as(usize, if (width == 1) 65 else 64), turn.window_retries);
                    for (readers, 1..) |reader, id| try std.testing.expectEqual(id, reader.proof.group_id);
                }
                // The serial lane sees the second miss on owner 1
                // before owner 3 can deny, even on the rejection path.
                try std.testing.expectEqual(@as(usize, if (width == 1) 65 else 64), turn.fence_misses);
                try std.testing.expectEqual(1, states[64].pinned);
                if (width == 1) {
                    const expected_us: u64 = if (deny) 500 else 2500;
                    try std.testing.expectEqual(expected_us * std.time.ns_per_us, clock.slept_ns.load(.monotonic));
                }
            }
            for (states) |state| {
                try std.testing.expectEqual(1, state.admitted);
                try std.testing.expectEqual(0, state.held + state.pinned);
            }
        }
    }
}

test "retained read client search cohort advances past a blocked owner and unwinds holes" {
    const Probe = struct {
        owner: Fixture.Owner,
        reached: *std.atomic.Value(bool),
        io: std.Io,
        outcome: enum { deliver, reject, cancel, tied },

        fn admit(ptr: *anyopaque) !void {
            const owner = Fixture.Owner.get(ptr);
            const self: *@This() = @fieldParentPtr("owner", owner);
            if (owner.id == 2) {
                // A barrier after the first pair would stop owner 65 from
                // ever starting. Exercise both successful and failed joins.
                const deadline = std.Io.Clock.awake.now(self.io).nanoseconds + 5 * std.time.ns_per_s;
                while (!self.reached.load(.acquire)) {
                    if (std.Io.Clock.awake.now(self.io).nanoseconds >= deadline) return error.Timeout;
                    try self.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
                }
                switch (self.outcome) {
                    .deliver => {},
                    .reject, .tied => return error.NotLeader,
                    .cancel => return error.Cancelled,
                }
            }
            try Fixture.Owner.admit(ptr);
        }

        fn pin(ptr: *anyopaque, a: std.mem.Allocator, fence: Fence) !Reader(Fixture.Pin) {
            const owner = Fixture.Owner.get(ptr);
            const self: *@This() = @fieldParentPtr("owner", owner);
            if (owner.id == 65 and self.outcome == .tied) {
                self.reached.store(true, .release);
                return error.CatalogGenerationChanged;
            }
            const reader = try Fixture.Owner.pin(ptr, a, fence);
            if (owner.id == 65) self.reached.store(true, .release);
            return reader;
        }
    };
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{ .async_limit = .limited(4) });
    defer threaded.deinit();
    const pool = try ParallelCapture.create(a, threaded.io(), 2);
    defer pool.destroy();
    for ([_]@FieldType(Probe, "outcome"){ .deliver, .reject, .cancel, .tied }) |outcome| {
        const rejected = outcome != .deliver;
        var reached = std.atomic.Value(bool).init(false);
        var states: [65]Fixture = @splat(.{ .independent = true, .width = 1 });
        var probes: [65]Probe = undefined;
        var parts: [65]Participant(Fixture.Pin) = undefined;
        var readers: [65]Reader(Fixture.Pin) = undefined;
        for (&parts, &probes, &states, 1..) |*part, *probe, *state, id| {
            const window = visibility_clock.Window.init(@splat(1), @splat(@intCast(id)), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(8) }, 5, 6);
            state.windows = .{ window, window };
            probe.* = .{ .owner = .{ .state = state, .id = id }, .io = threaded.io(), .reached = &reached, .outcome = outcome };
            part.* = probe.owner.participant("", null);
            part.admit = Probe.admit;
            part.pin = Probe.pin;
        }
        var opts = Fixture.options;
        var turn: CaptureQueue.Turn = .{};
        opts.capture_turn = &turn;
        opts.required_lineage = @splat(1);
        var pinned: usize = 0;
        {
            defer releaseReaders(Fixture.Pin, readers[0..pinned]);
            const result = captureIndependentWindows(Fixture.Pin, .{ .open = &pinned }, &parts, &readers, opts, pool);
            switch (outcome) {
                .deliver => try result,
                .reject, .tied => {
                    try std.testing.expectError(error.NotLeader, result);
                    try std.testing.expectEqual(2, turn.group);
                    try std.testing.expect(turn.canRediscoverOwner(error.NotLeader));
                },
                .cancel => try std.testing.expectError(error.Cancelled, result),
            }
            try std.testing.expectEqual(@as(usize, if (outcome == .tied) 63 else if (rejected) 64 else 65), pinned);
            for (readers[0..pinned], 1..) |entry, id| {
                try std.testing.expectEqual(id + @as(usize, @intFromBool(rejected and id >= 2)), entry.proof.group_id);
            }
            if (outcome == .deliver) {
                // Revisit only three separated slots. Owner 2 waits for
                // owner 65, so a join after the first two would time out.
                const sparse = [_]usize{ 1, 9, 64 };
                for (sparse) |i| {
                    states[i].alignment = .recover;
                    states[i].idle_id = i + 1;
                    states[i].next_idle = states[i].windows.?[0];
                }
                for ([_]@FieldType(Probe, "outcome"){ .deliver, .reject, .cancel }) |next| {
                    probes[1].outcome = next;
                    reached.store(false, .release);
                    const refreshed = captureIndependentWindows(Fixture.Pin, .{ .refresh = &sparse }, &parts, &readers, opts, pool);
                    switch (next) {
                        .deliver => try refreshed,
                        .reject => try std.testing.expectError(error.NotLeader, refreshed),
                        .cancel => try std.testing.expectError(error.Cancelled, refreshed),
                        .tied => unreachable,
                    }
                    for (&states, &readers, 0..) |*state, *reader, i| {
                        try std.testing.expectEqual(1, state.pinned);
                        try std.testing.expectEqual(0, state.held);
                        try std.testing.expectEqual(i + 1, reader.proof.group_id);
                        if (i != 1 and i != 9 and i != 64) try std.testing.expectEqual(1, state.total_pins);
                    }
                }
                try std.testing.expectEqual(2, states[1].total_pins);
                try std.testing.expectEqual(4, states[9].total_pins);
                try std.testing.expectEqual(4, states[64].total_pins);
            }
        }
        for (&states) |*state| try std.testing.expectEqual(0, state.held + state.pinned);
    }
}
