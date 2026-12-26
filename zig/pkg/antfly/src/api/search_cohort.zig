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

/// A witness describes primary versions coexisting under all owner fences.
/// The engine has already bound each index, scope and document reader to
/// that owner's primary version. No query plans, readers or grants live here.
pub const Frontier = struct {
    const Witness = struct { ordinal: u128, digest: [32]u8 };

    alloc: std.mem.Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    observations: std.AutoHashMapUnmanaged(u128, Witness) = .empty,
    high_water: u128 = 0,

    pub fn init(alloc: std.mem.Allocator) Frontier {
        return .{ .alloc = alloc };
    }

    /// The last routing generation reference owns this call.
    pub fn deinit(self: *Frontier) void {
        self.observations.deinit(self.alloc);
        self.* = undefined;
    }

    // Canonical, ordered evidence for a live statement. A publication
    // includes a process lease, so this digest cannot certify a reopened
    // owner by itself. Absent cluster metadata stays in a separate domain.
    const Cut = struct {
        hash: std.crypto.hash.Blake3 = .init(.{}),

        fn number(self: *Cut, n: u64) void {
            var buf: [8]u8 = undefined;
            std.mem.writeInt(u64, &buf, n, .big);
            self.hash.update(&buf);
        }

        fn init(opts: Options, count: usize) !Cut {
            try opts.checkDomain();
            var cut = Cut{};
            cut.hash.update("antfly.statement.live.v2");
            cut.number(opts.metadata_group_id);
            cut.hash.update(&.{@intFromBool(opts.metadata_incarnation != null)});
            if (opts.metadata_incarnation) |id| {
                cut.hash.update(&id);
            }
            cut.number(count);
            return cut;
        }

        fn append(self: *Cut, proof: Proof, identity: u64, revision: u64) void {
            self.number(proof.table_id);
            self.number(proof.group_id);
            self.number(proof.topology_epoch);
            // Schema versions are u32. Encode absence outside their domain.
            self.number(if (proof.schema_version) |v| v else std.math.maxInt(u64));
            self.number(identity);
            self.hash.update(&proof.range_digest.?);
            self.hash.update(&proof.publication.?);
            // A lease identifies a running owner. The replay domain also
            // identifies its physical history and document namespace.
            self.hash.update(&.{@intFromBool(proof.sequence_domain != null)});
            if (proof.sequence_domain) |domain| self.hash.update(&domain);
            self.number(revision);
        }
    };

    fn verify(self: *Frontier, readers: anytype, opts: Options) !void {
        var observed = try Cut.init(opts, readers.len);
        var target = observed;
        var observed_key: u128 = 0;
        var target_key: u128 = 0;
        var complete = true;
        for (readers) |*entry| {
            try opts.check();
            const p = entry.proof;
            if (p.read_revision > p.target_revision) return error.CatalogGenerationChanged;
            if (p.target_revision - p.read_revision > max_statement_lag) return error.IndexRebuilding;
            observed_key += p.read_revision;
            target_key += p.target_revision;
            if (p.publication == null or p.range_digest == null) {
                complete = false;
                continue;
            }
            observed.append(p, p.identity_generation, p.read_revision);
            target.append(p, try p.fencedIdentity(), p.target_revision);
        }
        const current = observed_key == target_key;
        if (!complete) {
            if (!current) return error.IndexRebuilding;
            return;
        }
        var wanted: [32]u8 = undefined;
        var fenced: [32]u8 = undefined;
        observed.hash.final(&wanted);
        target.hash.final(&fenced);
        // The sum is only a sparse ring address. Every owner can lag by
        // max_statement_lag commits. Even if they all advance independently, no
        // two distinct sums in the recoverable window alias a slot.
        // Only an exact ordered digest can prove a read, never arithmetic.
        const span = @as(u128, max_statement_lag) * readers.len + 1;
        while (!self.mutex.tryLock()) {
            try opts.check();
            std.atomic.spinLoopHint();
        }
        defer self.mutex.unlock();
        const prior = self.observations.get(observed_key % span);
        const proven = current or (prior != null and prior.?.ordinal == observed_key and std.mem.eql(u8, &prior.?.digest, &wanted));
        // After validating all fences, even a lagging read has observed
        // an exact primary target vector. Remember it for later replay.
        // A delayed coordinator must not evict a newer observation.
        if (self.high_water -| target_key < span) {
            self.high_water = @max(self.high_water, target_key);
            self.observations.put(self.alloc, target_key % span, .{ .ordinal = target_key, .digest = fenced }) catch {
                // Failure to save optional history cannot invalidate a
                // current or previously certified statement.
                if (!proven) return error.IndexRebuilding;
                return;
            };
        }
        if (!proven) return error.IndexRebuilding;
    }
};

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

const durable = @import("../metadata/storage/statement_frontier.zig");

/// Supplied by the storage route owner only. Lookup must verify the live
/// table transition generation, definition, placement and enrollment in
/// one metadata read. Never take this evidence from the query payload.
pub const Placement = durable.Placement;

pub const Recovery = struct {
    ptr: *anyopaque,
    lookup: *const fn (*anyopaque, std.mem.Allocator, u64, u64, RoutingBudget) anyerror!?[]u8,

    fn covers(self: Recovery, alloc: std.mem.Allocator, readers: anytype, opts: Options) !bool {
        const incarnation = opts.metadata_incarnation orelse return false;
        const budget = opts.replay_budget orelse return false;
        var lagging = false;
        for (readers) |entry| {
            const proof = entry.proof;
            if (proof.publication == null or proof.range_digest == null or proof.sequence_domain == null or
                proof.target_revision - proof.read_revision > max_statement_lag) return false;
            lagging = lagging or proof.target_revision > proof.read_revision;
        }
        if (!lagging) return false;
        try opts.check();
        try budget.checkpoint();
        const bytes = (self.lookup(self.ptr, alloc, opts.metadata_group_id, opts.table_id, budget) catch |err| switch (err) {
            // A missing optimization may cost replay time. It cannot relax
            // identity, cancellation, or the original admission deadline.
            error.CatalogRoutingUnavailable, error.MissingMetadataStore, error.MetadataLinearizableReadTimeout, error.LeaderUnavailable, error.NotLeader => {
                try opts.check();
                try budget.checkpoint();
                return false;
            },
            else => return err,
        }) orelse return false;
        defer alloc.free(bytes);
        try opts.check();
        try budget.checkpoint();
        var recovered = try durable.decode(alloc, bytes);
        defer recovered.deinit();
        const head = recovered.value;
        if (head.metadata_group != opts.metadata_group_id or head.table != opts.table_id or
            !std.mem.eql(u8, &head.incarnation, &incarnation) or !head.matchesReaders(readers)) return false;
        if (comptime !@hasDecl(@TypeOf(readers[0].value), "retainedPlacement")) return false;
        for (head.participants, readers) |expected, *reader| {
            try opts.check();
            try budget.checkpoint();
            const actual = (reader.value.retainedPlacement() catch |err| switch (@as(anyerror, err)) {
                error.ConnectionResetByPeer, error.ConnectionRefused, error.BrokenPipe, error.EndOfStream, error.Timeout, error.DeadlineExceeded, error.RetainedReadRestartRequired => {
                    try opts.check();
                    try budget.checkpoint();
                    // The failed RPC may still own an exclusive loan. Only
                    // a fresh pin at the original exact cut may replace it.
                    reader.placement_in_doubt = true;
                    return false;
                },
                else => return err,
            }) orelse return false;
            if (!std.meta.eql(actual, expected.placement)) return false;
        }
        try budget.checkpoint();
        return true;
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
        phase_start: ?u64 = null,
        phase_ns: [@typeInfo(Phase).@"enum".field_names.len]u64 = @splat(0),

        // Critical-path time spent backing off is neither storage
        // service time nor proof validation. Preserve the last phase
        // for re-admission and error classification across a sleep.
        capture_wait_ns: u64 = 0,
        alignment_wait_ns: u64 = 0,

        pub fn stopPhase(self: *Turn) void {
            if (self.phase_start) |start| self.phase_ns[@backingInt(self.phase)] +|= time.monotonicNs() -| start;
            self.phase_start = null;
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
            // Storage can become unavailable between admission and capture.
            // The fence failed before a reader was returned. Re-admit the
            // owner, never rediscover a pinned reader on this signal.
            if (err == error.StorageReadTemporarilyUnavailable)
                return self.phase == .admit or self.phase == .fence;
            if (self.phase != .route and self.phase != .admit) return false;
            return switch (err) {
                // A restarted voter may be registered before its local
                // storage owner has remounted. Only the admission barrier
                // may rediscover it under the original statement budget.
                error.UnknownGroup => self.phase == .admit,
                error.GroupLeaderUnavailable, error.LeaderUnavailable, error.NotLeader => true,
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
};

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

test "retained read client search cohort rediscovers missing leaders only before capture" {
    var turn: CaptureQueue.Turn = .{};
    for (std.enums.values(CaptureQueue.Turn.Phase)) |phase| {
        turn.enter(phase, 7);
        try std.testing.expectEqual(phase == .route or phase == .admit, turn.canRediscoverOwner(error.GroupLeaderUnavailable));
        try std.testing.expectEqual(phase == .admit or phase == .fence, turn.canRediscoverOwner(error.StorageReadTemporarilyUnavailable));
        try std.testing.expectEqual(@as(u8, if (phase == .admit or phase == .fence) 1 else 3), captureFailurePriority(&turn, error.StorageReadTemporarilyUnavailable));
        try std.testing.expectEqual(phase == .admit, turn.canRediscoverOwner(error.UnknownGroup));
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
// before capture, but losing a leader later may invalidate a capability.
// A retryable sibling must never mask a terminal rejection.
fn captureFailurePriority(turn: *const CaptureQueue.Turn, err: anyerror) u8 {
    if (turn.canRediscoverOwner(err)) return 1;
    return switch (err) {
        error.Cancelled, error.Canceled, error.Timeout, error.DeadlineExceeded => 4,
        error.TopologyChanged => 2,
        error.ReadUnavailable, error.Backpressured, error.IndexRebuilding, error.CatalogGenerationChanged => 1,
        else => 3,
    };
}

/// Each lane claims one participant at a time. A slow owner can occupy its
/// own lane but cannot stop the others from capturing later ranges. Release
/// each fence before claiming more work. Physical interval validation and
/// reader ownership transfer still happen only after the join.
fn captureIndependentWindows(comptime Pin: type, comptime replacing: bool, participants: []const Participant(Pin), readers: []Reader(Pin), pinned: *usize, opts: Options, pool: *ParallelCapture) !void {
    try opts.check();
    std.debug.assert(pinned.* == 0 and participants.len == readers.len);
    const width = @min(pool.width, participants.len);
    if (width == 0) return;
    const Work = struct {
        parts: []const Participant(Pin),
        destinations: []Reader(Pin),
        ready: []bool,
        next: std.atomic.Value(usize),

        fn claim(self: *@This()) ?usize {
            const i = self.next.fetchAdd(1, .monotonic);
            return if (i < self.parts.len) i else null;
        }
    };
    const Lane = struct {
        turn: CaptureQueue.Turn = .{},
        failure: ?anyerror = null,
        failed_index: usize = 0,
        finished: u64 = 0,
        longest_ns: u64 = 0,
        longest_group: u64 = 0,
        queue_ns: u64 = 0,
        cpu_ns: ?u64 = null,
        lock_ns: u64 = 0,
        backoff_ns: u64 = 0,

        fn run(lane: *@This(), work: *Work, first: usize, config: Options, a: std.mem.Allocator, submitted: ?u64) void {
            var local = config;
            local.capture_turn = &lane.turn;
            var index = first;
            var queued = submitted;
            while (true) {
                const part = work.parts[index];
                const profile = queued != null;
                const start = if (profile) time.monotonicNs() else 0;
                const trace = @import("antfly_local_sources").api_query_contract.operation_trace;
                const cpu = if (profile) time.threadCpuNs() else null;
                const locks = if (profile) trace.lockWaitTotal() else 0;
                const backoff = lane.turn.capture_wait_ns;
                if (profile) lane.turn.phase_start = start;
                lane.turn.enter(.admit, part.group_id);
                lane.capture(part, &work.destinations[index], local, a) catch |err| {
                    lane.failure = err;
                    lane.failed_index = index;
                    // Already assigned work must join, including the other
                    // initial lanes. No unclaimed range needs a new lease.
                    work.next.store(work.parts.len, .monotonic);
                };
                if (profile) {
                    lane.turn.stopPhase();
                    lane.finished = time.monotonicNs();
                    const elapsed = lane.finished -| queued.?;
                    if (elapsed >= lane.longest_ns) {
                        lane.longest_ns = elapsed;
                        lane.longest_group = part.group_id;
                        lane.queue_ns = start -| queued.?;
                        lane.lock_ns = trace.lockWaitTotal() -% locks;
                        lane.cpu_ns = if (cpu) |before| if (time.threadCpuNs()) |after| after -| before else null else null;
                        lane.backoff_ns = lane.turn.capture_wait_ns -| backoff;
                    }
                    queued = lane.finished;
                }
                if (lane.failure != null) return;
                work.ready[index] = true;
                index = work.claim() orelse return;
            }
        }

        fn capture(_: *@This(), part: Participant(Pin), dest: *Reader(Pin), config: Options, a: std.mem.Allocator) !void {
            try config.check();
            dest.* = try captureWindow(Pin, a, part, config, config.required_lineage == null, !replacing or !part.recapturable);
        }
    };
    const profile = if (opts.capture_turn) |turn| turn.phase_start != null else false;
    if (opts.capture_turn) |turn| turn.stopPhase();
    defer if (profile) {
        opts.capture_turn.?.phase_start = time.monotonicNs();
    };
    const a = pool.memory.allocator();
    var inline_ready: [64]bool = undefined;
    const ready = if (participants.len <= inline_ready.len) inline_ready[0..participants.len] else try a.alloc(bool, participants.len);
    defer if (participants.len > inline_ready.len) a.free(ready);
    @memset(ready, false);
    var work = Work{ .parts = participants, .destinations = readers, .ready = ready, .next = .init(width) };
    var lanes: [4]Lane = @splat(.{});
    var group: std.Io.Group = .init;
    for (lanes[0..width], 0..) |*lane, i| {
        const submitted = if (profile) time.monotonicNs() else null;
        group.async(pool.io, Lane.run, .{ lane, &work, i, opts, a, submitted });
    }
    var failure: ?anyerror = null;
    group.await(pool.io) catch |err| {
        failure = err;
    };
    // Compact successful pins only on failure, in route order. A canceled
    // lane may leave holes even when another lane reached the last range.
    for (ready, 0..) |ok, i| {
        if (!ok) continue;
        if (pinned.* != i) readers[pinned.*] = readers[i];
        pinned.* += 1;
    }
    var priority: u8 = if (failure == null) 0 else std.math.maxInt(u8);
    var failed_index = participants.len;
    var last = &lanes[0];
    for (lanes[0..width]) |*lane| {
        if (lane.finished > last.finished) last = lane;
        if (opts.capture_turn) |turn| {
            turn.window_retries +|= lane.turn.window_retries;
            for (&turn.capture_failures, lane.turn.capture_failures) |*sum, n| sum.* +|= n;
        }
        if (lane.failure) |cause| {
            const next = captureFailurePriority(&lane.turn, cause);
            // Equal-priority failures preserve route order, including
            // admission failures that can safely rediscover the owner.
            if (priority > next or (priority == next and failed_index <= lane.failed_index)) continue;
            failed_index = lane.failed_index;
            priority = next;
            failure = cause;
            if (opts.capture_turn) |turn| turn.enter(lane.turn.phase, lane.turn.group);
        }
    }
    if (profile) {
        // Sum phases only on the last lane. Attribute its longest capture
        // to one shard, including only that shard's waits and CPU.
        const turn = opts.capture_turn.?;
        if (last.longest_ns > turn.slowest_wave_ns) {
            turn.slowest_wave_shard = last.longest_group;
            turn.slowest_wave_ns = last.longest_ns;
            turn.slowest_wave_queue_ns = last.queue_ns;
            turn.slowest_wave_cpu_ns = last.cpu_ns;
            turn.slowest_wave_lock_ns = last.lock_ns;
            turn.slowest_wave_backoff_ns = last.backoff_ns;
        }
        for (&turn.phase_ns, last.turn.phase_ns) |*ns, value| ns.* +|= value;
        turn.capture_wait_ns +|= last.turn.capture_wait_ns;
        turn.alignment_wait_ns +|= last.turn.alignment_wait_ns;
    }
    if (failure) |err| return err;
    if (pinned.* != participants.len) return error.Cancelled;
    for (readers) |*entry| {
        if (entry.proof.schema_version != readers[0].proof.schema_version) return error.CatalogGenerationChanged;
    }
}

pub const Options = struct {
    parallel: ?*ParallelCapture = null,
    /// Extra primary relations require an overlapping current cut. Their
    /// timestamps are not comparable to this table's logical clock.
    companion: ?Companion = null,
    capture_turn: ?*CaptureQueue.Turn = null,
    /// Only the storage coordinator enables replay alignment. A null
    /// history is valid, including on the first query after failover.
    replay_budget: ?RoutingBudget = null,
    /// Validated by the route owner and ordered exactly like participants.
    minimums: []const u64 = &.{},
    floor_time: ?u128 = null,
    floor_domain: ?[16]u8 = null,
    /// Supplied by the pinned table definition, independently of owner
    /// replies. A replacement set cannot elect its own history.
    required_lineage: ?[16]u8 = null,
    recovery: ?Recovery = null,
    frontier: ?*Frontier = null,
    metadata_group_id: u64 = 0,
    metadata_incarnation: ?[32]u8 = null,
    table_id: u64,
    topology_epoch: u64,
    schema_version: ?u32 = null,
    deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,

    fn sleep(self: Options, budget: RoutingBudget, duration: u64, comptime kind: enum { capture, alignment }) !void {
        const turn = self.capture_turn orelse return budget.sleepNs(duration);
        if (turn.phase_start == null) return budget.sleepNs(duration);
        turn.stopPhase();
        const start = time.monotonicNs();
        defer {
            const end = time.monotonicNs();
            const counter = if (kind == .capture) &turn.capture_wait_ns else &turn.alignment_wait_ns;
            counter.* +|= end -| start;
            turn.phase_start = end;
        }
        try budget.sleepNs(duration);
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
};

pub fn Reader(comptime Pin: type) type {
    return struct {
        proof: Proof,
        value: Pin,
        remote: bool = false,
        placement_in_doubt: bool = false,
        // Copied only from the original owner under the overlapping fences.
        // A later pin can report a newer freshness target, never a newer cut.
        fenced: ?struct { revision: u64, identity: u64 } = null,
    };
}

pub fn Participant(comptime Pin: type) type {
    return struct {
        group_id: u64,
        start_key: []const u8 = "",
        end_key: ?[]const u8 = null,
        ctx: *anyopaque,
        admit: *const fn (*anyopaque) anyerror!void,
        // Only local owners that check routing on capture and prove the
        // frozen prefix again at validation can retry without re-admission.
        recapturable: bool = false,
        // Return null only when the peer has not negotiated owner-local
        // capture. An ambiguous pin must unwind this preparation.
        pin_published: ?*const fn (*anyopaque) anyerror!?Reader(Pin) = null,
        validate_interval: ?*const fn (*Pin, u64) anyerror!void = null,
        capture: *const fn (*anyopaque, std.mem.Allocator) anyerror!?Fence,
        pin: *const fn (*anyopaque, std.mem.Allocator, Fence) anyerror!Reader(Pin),
    };
}

pub fn Cohort(comptime Pin: type) type {
    return struct {
        alloc: std.mem.Allocator,
        readers: []Reader(Pin),
        parallel: ?*ParallelCapture = null,
        revision_domain: ?[16]u8 = null,
        telemetry_statement_id: u128 = 0,
        admission: ?@import("antfly_local_sources").api_query_contract.operation_trace.Admission = null,
        catalog_timeline: bool = false,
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
            const readers = self.readers;
            self.readers = &.{};
            releaseReaders(Pin, readers);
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
    remaining: usize = 0,
    deadline_ns: ?u64 = null,

    pub fn next(self: *@This()) u32 {
        return self.at(time.monotonicNs());
    }

    fn at(self: *@This(), now: u64) u32 {
        if (self.deadline_ns == null) self.deadline_ns = now +| 512 * std.time.ns_per_ms;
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
}

fn releaseReaders(comptime Pin: type, readers: []Reader(Pin)) void {
    // Remote close may wait on transport. Retire local versions first,
    // including a partially pinned cohort on cancellation or proof failure.
    // Only the independent location flag survives deinit of the pin.
    var budget = Cleanup{};
    for (readers) |*entry| budget.remaining += @intFromBool(entry.remote);
    inline for (.{ false, true }) |remote| {
        var i = readers.len;
        while (i > 0) {
            i -= 1;
            if (readers[i].remote != remote) continue;
            if (remote and @hasDecl(Pin, "setCleanupTimeout")) readers[i].value.setCleanupTimeout(budget.next());
            readers[i].value.deinit();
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
// logical catalog domain and from the volatile replay witness.
fn sequenceDomain(opts: Options, readers: anytype) ?[16]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    // A physical replay floor is meaningful only in the history that
    // issued it. Preserve the wire domain of every legacy table.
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
fn commonInstant(alloc: std.mem.Allocator, readers: anytype, opts: Options) !?visibility_clock.Time {
    if (readers.len == 0) return null;
    const components = try alloc.alloc(visibility_clock.Component, readers.len);
    defer alloc.free(components);
    const spans = try alloc.alloc(visibility_clock.Interval, readers.len);
    defer alloc.free(spans);
    const cursors = try alloc.alloc(usize, readers.len);
    defer alloc.free(cursors);
    var present: usize = 0;
    for (readers) |entry| {
        try opts.check();
        const proof = entry.proof;
        const window = proof.visibility_window orelse continue;
        const i = present;
        present += 1;
        const domain = proof.sequence_domain orelse return error.CatalogGenerationChanged;
        // An empty history still contributes its lineage and close proof.
        // Validate later owners even if this component rules out a cut.
        const span = window.interval(domain) catch return error.CatalogGenerationChanged;
        if (proof.publication == null or proof.range_digest == null) return error.CatalogGenerationChanged;
        const usable = span != null and proof.target_revision - proof.read_revision <= max_statement_lag;
        if (span) |value| spans[i] = value;
        components[i] = .{
            .lineage = window.lineage,
            .closed = if (span) |value| @fromBackingInt(@backingInt(value.upper) - 1) else visibility_clock.Time.tick(0),
            .close_position = window.close_position,
            .applied_position = window.applied_position,
            .unresolved_min = null,
            .history = if (usable) spans[i..][0..1] else &.{},
        };
    }
    // Validate every supplied component even during installation. A bad
    // lineage or close proof takes precedence over transient unavailability.
    const selected = visibility_clock.select(components[0..present], @fromBackingInt(opts.floor_time orelse 0), cursors[0..present]) catch return error.CatalogGenerationChanged;
    if (present != readers.len) {
        // A legacy route may overlap the initial installation. Never serve
        // a subset or fall back to a physical witness. Once the catalog
        // binds the lineage, a missing window is a broken proof.
        if (opts.required_lineage != null) return error.CatalogGenerationChanged;
        return error.GenerationTransitionActive;
    }
    return selected;
}

fn acquireChecked(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), opts: Options) !Cohort(Pin) {
    if (opts.floor_time != null and (opts.required_lineage == null or opts.minimums.len != 0)) return error.InvalidQueryRequest;
    if (opts.minimums.len != 0 and opts.minimums.len != participants.len) return error.InvalidQueryRequest;
    // All pins, including overlap fallback and replacement readers, can
    // later participate in the same fanout. Keep their allocator stable.
    const pin_alloc = if (opts.parallel) |pool| pool.memory.allocator() else alloc;
    const readers = try alloc.alloc(Reader(Pin), participants.len);
    errdefer alloc.free(readers);
    var pinned: usize = 0;
    errdefer releaseReaders(Pin, readers[0..pinned]);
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
    if (parallel == null and (!independent or intervals)) {
        for (participants) |part| {
            try opts.check();
            if (opts.capture_turn) |turn| turn.enter(.admit, part.group_id);
            try part.admit(part.ctx);
        }
    }
    if (independent) {
        if (parallel) |pool| {
            try captureIndependentWindows(Pin, false, participants, readers, &pinned, opts, pool);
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
                try opts.sleep(opts.replay_budget.?, std.time.ns_per_ms, .capture);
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
    const versioned = for (readers) |entry| {
        if (entry.proof.visibility_window != null) break true;
    } else false;
    var selected = if (versioned) try commonInstant(alloc, readers, opts) else null;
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
        if (selected == null and opts.required_lineage != null and opts.companion == null and opts.replay_budget != null)
            selected = try alignWindows(Pin, alloc, participants, readers, opts);
        try opts.check();
        if (opts.floor_time) |floor| {
            const instant = selected orelse return error.StatementFloorPending;
            if (@backingInt(instant) < floor) return error.StatementFloorPending;
        }
        return .{ .alloc = alloc, .readers = readers, .revision_domain = domain, .catalog_timeline = opts.required_lineage != null, .read_time = selected orelse return error.IndexRebuilding };
    }

    // Only legacy owners use physical fence alignment and witnesses.
    for (readers) |*entry| {
        entry.fenced = .{
            .revision = entry.proof.target_revision,
            .identity = try entry.proof.fencedIdentity(),
        };
    }
    if (opts.frontier == null and opts.replay_budget == null) {
        for (readers) |entry| {
            if (entry.proof.read_revision < entry.proof.target_revision) return error.IndexRebuilding;
        }
    }
    var needs_target = false;
    for (opts.minimums, 0..) |floor, i| {
        const proof = readers[i].proof;
        if (proof.target_revision < floor) return error.StatementFloorPending;
        if (proof.read_revision < floor) needs_target = true;
    }
    const below_floor = needs_target;
    if (opts.frontier) |frontier| {
        // A complete one-owner partition has no cross-group decision
        // to prove. Its native published reader already binds all rows
        // and indexes. Explicit freshness still wins over a lagging cut.
        const first = readers[0].proof;
        const single = readers.len == 1 and first.publication != null and first.range_digest != null and
            first.target_revision - first.read_revision <= max_statement_lag;
        if (!single) frontier.verify(readers, opts) catch |err| {
            if (err != error.IndexRebuilding) return err;
            needs_target = true;
        };
    } else if (opts.replay_budget != null) {
        needs_target = true;
    }
    // No storage fence or history mutex survives the metadata lookup.
    // Even a certified vector cannot relax an explicit read floor.
    if (needs_target and !below_floor) {
        if (opts.recovery) |recovery| needs_target = !try recovery.covers(alloc, readers, opts);
    }
    if (needs_target) try alignAtFence(Pin, alloc, participants, readers, opts);
    try opts.check();
    return .{ .alloc = alloc, .readers = readers, .revision_domain = domain };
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
    return repin(Pin, alloc, part, opts, defer_proof);
}

// Admission and proof acquisition spend one bounded attempt budget.
// Transient owner pressure can be local to one range. A changed route,
// denial, or ambiguous remote operation still unwinds the entire cohort.
fn captureWindow(comptime Pin: type, alloc: std.mem.Allocator, part: Participant(Pin), opts: Options, defer_proof: bool, initial_admission: bool) !Reader(Pin) {
    const budget = opts.replay_budget orelse return captureAttempt(Pin, alloc, part, opts, defer_proof, initial_admission);
    var delay: u64 = std.time.ns_per_ms;
    var admit = initial_admission;
    var local_turn: CaptureQueue.Turn = .{};
    const turn = opts.capture_turn orelse &local_turn;
    var config = opts;
    config.capture_turn = turn;
    for (0..12) |attempt| {
        try opts.check();
        try budget.checkpoint();
        if (attempt != 0) turn.window_retries +|= 1;
        return captureAttempt(Pin, alloc, part, config, defer_proof, admit) catch |err| {
            turn.capture_failures[@backingInt(turn.phase)] +|= 1;
            if (turn.phase == .admit and opts.required_lineage == null) return err;
            const remount = err == error.StorageReadTemporarilyUnavailable and
                (turn.phase == .admit or turn.phase == .fence);
            if (attempt == 11 or (!remount and err != error.ReadUnavailable and err != error.Backpressured)) return err;
            if (budget.deadline_ns) |end| if (end -| budget.nowNs() <= delay) return err;
            if (opts.deadline_ns) |end| if (end -| time.monotonicNs() <= delay) return err;
            // Only a local owner that rechecks its route on capture may
            // reuse admission, and only before a pin or remount.
            admit = remount or !part.recapturable or turn.phase != .fence;
            try opts.sleep(budget, delay, .capture);
            delay = @min(8 * std.time.ns_per_ms, delay * 2);
            continue;
        };
    }
    unreachable;
}

fn replaceReader(comptime Pin: type, alloc: std.mem.Allocator, part: Participant(Pin), entry: *Reader(Pin), opts: Options, defer_proof: bool) !void {
    var replacement = try captureWindow(Pin, alloc, part, opts, defer_proof, !defer_proof and !part.recapturable);
    errdefer replacement.value.deinit();
    try validateReplacement(Pin, entry.proof, &replacement);
    entry.value.deinit();
    entry.* = replacement;
}

fn validateReplacement(comptime Pin: type, prior: Proof, replacement: *Reader(Pin)) !void {
    const next = replacement.proof;
    if (!std.meta.eql(next.sequence_domain, prior.sequence_domain) or
        !std.meta.eql(next.range_digest, prior.range_digest) or
        !std.meta.eql(next.publication, prior.publication) or
        next.schema_version != prior.schema_version or next.target_revision < prior.target_revision)
        return error.CatalogGenerationChanged;
    if (next.read_revision < prior.read_revision) return error.IndexRebuilding;
}

/// Capture only the sparse set of incompatible windows. Join all tasks
/// and validate the entire wave before transferring any of its pins.
/// An error leaves every old reader owned by the outer cohort unwind.
fn replaceWindows(comptime Pin: type, parts: []const Participant(Pin), readers: []Reader(Pin), indexes: []const usize, opts: Options, pool: *ParallelCapture) !void {
    var selected: [4]Participant(Pin) = undefined;
    var incoming: [4]Reader(Pin) = undefined;
    var pinned: usize = 0;
    errdefer releaseReaders(Pin, incoming[0..pinned]);
    for (indexes, 0..) |index, i| selected[i] = parts[index];
    try captureIndependentWindows(Pin, true, selected[0..indexes.len], incoming[0..indexes.len], &pinned, opts, pool);
    try opts.check();
    for (indexes, 0..) |index, i| try validateReplacement(Pin, readers[index].proof, &incoming[i]);
    for (indexes, 0..) |index, i| std.mem.swap(Reader(Pin), &readers[index], &incoming[i]);
    releaseReaders(Pin, incoming[0..pinned]);
}

// Only inspect already validated windows. This summary determines which
// owners to revisit and how long to wait. Only commonInstant can admit a cut.
const Alignment = struct {
    lower: u128,
    upper: u128 = std.math.maxInt(u128),
    max_upper: u128 = 0,
    group: u64 = 0,
    lag: u64 = 0,
    empty: usize = 0,
    replay: usize = 0,

    fn inspect(readers: anytype, floor: u128) Alignment {
        var result: Alignment = .{ .lower = floor };
        for (readers) |entry| {
            const proof = entry.proof;
            const window = proof.visibility_window.?;
            const lag = proof.target_revision - proof.read_revision;
            const upper = std.mem.readInt(u128, &window.upper, .big);
            result.max_upper = @max(result.max_upper, upper);
            if (upper == 0) {
                result.empty += 1;
                if (result.empty > 1) continue;
            } else if (lag > max_statement_lag) {
                result.replay += 1;
                if (result.empty != 0 or lag <= result.lag) continue;
            } else {
                result.lower = @max(result.lower, std.mem.readInt(u128, &window.since, .big));
                if (result.empty != 0 or result.replay != 0 or upper >= result.upper) continue;
            }
            result.group = proof.group_id;
            result.upper = upper;
            result.lag = lag;
        }
        return result;
    }

    // Only a tighter bottleneck earns shorter waits. A moving primary
    // target, unrelated apply callbacks and owner rotation do not count.
    fn improved(now: Alignment, best: Alignment) bool {
        if (now.empty != best.empty) return now.empty < best.empty;
        if (now.empty != 0) return false;
        if (now.replay != best.replay) return now.replay < best.replay;
        if (now.replay != 0) return now.lag < best.lag;
        return now.upper > best.upper and now.lower <= best.lower;
    }
};

const AlignmentPace = struct {
    best: ?Alignment = null,
    delay: u64 = std.time.ns_per_ms,

    fn next(self: *AlignmentPace, round: Alignment) u64 {
        if (self.best) |best| {
            if (!round.improved(best)) {
                self.delay = @min(self.delay * 2, 25 * std.time.ns_per_ms);
                return self.delay;
            }
            self.delay = @max(self.delay / 2, std.time.ns_per_ms);
        }
        self.best = round;
        return self.delay;
    }
};

/// A busy range can advance on every new acquisition while an idle
/// range closes just behind it. Keep the busy reader. Only durable
/// logical intervals permit this, never a physical fence or witness.
/// No fence spans a wait. At most one bounded capture wave is held in
/// addition to the retained readers, regardless of the number of shards.
fn alignWindows(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), readers: []Reader(Pin), opts: Options) !?visibility_clock.Time {
    const budget = opts.replay_budget.?;
    var pace: AlignmentPace = .{};
    for (0..128) |_| {
        try opts.check();
        budget.checkpoint() catch |err| return if (err == error.CatalogRoutingSnapshotTimeout) error.IndexRebuilding else err;
        const floor = opts.floor_time orelse 0;
        const round = Alignment.inspect(readers, floor);
        // No shard has reached the requested floor. Release all pins.
        if (opts.floor_time != null and round.max_upper <= floor) return error.StatementFloorPending;
        if (opts.capture_turn) |turn| {
            turn.alignment_rounds +|= 1;
            turn.waiting_group = round.group;
            turn.waiting_lower = round.lower;
            turn.waiting_upper = round.upper;
            turn.waiting_lag = round.lag;
        }
        var wait = pace.next(round);
        if (budget.deadline_ns) |end| wait = @min(wait, end -| budget.nowNs());
        if (opts.deadline_ns) |end| wait = @min(wait, end -| time.monotonicNs());
        if (wait != 0) try opts.sleep(budget, wait, .alignment);
        try opts.check();
        const parallel = opts.parallel;
        var indexes: [4]usize = undefined;
        var count: usize = 0;
        for (participants, readers, 0..) |part, *entry, index| {
            const prior = entry.proof;
            const upper = std.mem.readInt(u128, &prior.visibility_window.?.upper, .big);
            const lag = prior.target_revision - prior.read_revision;
            if (lag <= max_statement_lag and upper > round.lower) continue;
            try opts.check();
            try budget.checkpoint();
            if (opts.capture_turn) |turn| {
                turn.enter(.replay, part.group_id);
                turn.alignment_repins +|= 1;
                turn.window_retries +|= 1;
                if (upper == 0) {
                    turn.alignment_empty +|= 1;
                } else if (lag > max_statement_lag) {
                    turn.alignment_replay_lag +|= 1;
                } else if (upper <= floor) {
                    turn.alignment_floor +|= 1;
                } else {
                    turn.alignment_disjoint +|= 1;
                }
            }
            if (parallel) |pool| {
                indexes[count] = index;
                count += 1;
                if (count == pool.width) {
                    try replaceWindows(Pin, participants, readers, indexes[0..count], opts, pool);
                    count = 0;
                }
            } else {
                try replaceReader(Pin, alloc, part, entry, opts, false);
            }
        }
        if (count != 0) try replaceWindows(Pin, participants, readers, indexes[0..count], opts, parallel.?);
        if (opts.capture_turn) |turn| turn.enter(.visibility, 0);
        if (try commonInstant(alloc, readers, opts)) |instant| return instant;
    }
    return null;
}

/// The validated, overlapping fences establish one exact primary vector.
/// A later pin can join that cut only at the *original* target, even if
/// newer writes committed in the meantime. Never combine arbitrary local
/// watermarks. The previous cohort remains owned until each swap succeeds.
fn alignAtFence(comptime Pin: type, alloc: std.mem.Allocator, participants: []const Participant(Pin), readers: []Reader(Pin), opts: Options) !void {
    const budget = opts.replay_budget orelse return error.IndexRebuilding;
    var pending: usize = 0;
    for (readers) |entry| {
        if (!entry.placement_in_doubt and entry.proof.read_revision == entry.proof.target_revision) continue;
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
        if (wait > 0) try opts.sleep(budget, wait, .alignment);
        delay = @min(delay * 2, 25 * std.time.ns_per_ms);
        for (participants, readers) |part, *entry| {
            const original = entry.fenced orelse return error.CatalogGenerationChanged;
            const target = original.revision;
            if (!entry.placement_in_doubt and entry.proof.read_revision == target) continue;
            try opts.check();
            budget.checkpoint() catch |err| return if (err == error.CatalogRoutingSnapshotTimeout) error.IndexRebuilding else err;
            // Prefer a native pair retained by the original owner. Replay
            // may already have replaced its latest published generation.
            if (!entry.placement_in_doubt and try consumeReservation(Pin, entry, target)) {
                pending -= 1;
                continue;
            }
            if (opts.capture_turn) |turn| turn.enter(.replay, part.group_id);
            try part.admit(part.ctx);
            var replacement = try repin(Pin, alloc, part, opts, false);
            var transferred = false;
            defer if (!transferred) replacement.value.deinit();
            const next = replacement.proof;
            // A migration during legacy replay invalidates the whole cut.
            if (next.visibility_window != null) return error.CatalogGenerationChanged;
            const prior = entry.proof;
            if (next.publication == null or next.range_digest == null or
                !std.meta.eql(next.sequence_domain, prior.sequence_domain) or
                !std.mem.eql(u8, &next.publication.?, &prior.publication.?) or
                !std.mem.eql(u8, &next.range_digest.?, &prior.range_digest.?) or
                next.schema_version != prior.schema_version or next.target_revision < target)
                return error.IndexRebuilding;
            if (next.read_revision > target) {
                // Publication can race the poll above. Once a later view is
                // visible, only the original reservation can supply this cut.
                if (entry.placement_in_doubt or !try consumeReservation(Pin, entry, target)) return error.IndexRebuilding;
                pending -= 1;
                continue;
            }
            if (next.read_revision != target) continue;
            if (next.identity_generation != original.identity)
                return error.IndexRebuilding;
            replacement.fenced = original;
            entry.value.deinit();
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
    errdefer if (pinned) |*entry| entry.value.deinit();
    if (opts.capture_turn) |turn| turn.enter(.fence, part.group_id);
    if (!defer_proof and opts.required_lineage != null and opts.companion == null) {
        if (part.pin_published) |capture| {
            if (try capture(part.ctx)) |entry| {
                pinned = entry;
                try pinned.?.proof.check(opts, part.group_id);
                try opts.check();
                return pinned.?;
            }
        }
    }
    const fence = (try part.capture(part.ctx, alloc)) orelse return error.Backpressured;
    var held = true;
    defer if (held) fence.release_fn(fence.ptr);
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
            fence.release_fn(fence.ptr);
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
    drop_placement: bool = false,
    successor: ?*CaptureQueue.Turn = null,
    frontier: ?*Frontier = null,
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

        pub fn retainedPlacement(self: *@This()) !?Placement {
            try std.testing.expectEqual(0, self.state.held);
            if (self.state.drop_placement) return error.ConnectionResetByPeer;
            return .{ .node = 1, .store = 2, .replica = 3, .version = 4, .root = 5 };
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
        delayed: usize = 0,

        fn get(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
        fn admit(ptr: *anyopaque) !void {
            const state = get(ptr).state;
            try std.testing.expectEqual(0, state.held);
            state.admitted += 1;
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
                if (!state.interval_check) try std.testing.expectEqual(state.validated, state.pinned);
            }
            if (state.unavailable_fence and state.validated == 1) {
                state.unavailable_fence = false;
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
                state.displaced += 1;
                return error.Backpressured;
            }
            const revision = owner.initial orelse owner.id * 123;
            var proof: Proof = .{ .table_id = 7, .group_id = owner.id, .topology_epoch = 8, .schema_version = 9, .read_revision = revision, .target_revision = revision, .identity_generation = owner.id };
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
        opts.frontier = state.frontier;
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
    for (0..3) |scenario| {
        const busy_pin = scenario == 0;
        const remount = scenario == 2;
        const T = visibility_clock.Time;
        var state = Fixture{ .independent = true, .busy_pin = busy_pin, .remount = remount, .unavailable_fence = !busy_pin, .windows = .{
            visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(8), .upper = T.tick(10) }, 5, 6),
            visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(3), .upper = T.tick(9) }, 42, 42),
        } };
        var first = Fixture.Owner{ .state = &state, .id = 10 };
        var second = Fixture.Owner{ .state = &state, .id = 4 };
        var parts = [_]Participant(Fixture.Pin){ first.participant("", "m"), second.participant("m", null) };
        parts[1].recapturable = true;
        var opts = Fixture.options;
        opts.required_lineage = @splat(1);
        opts.replay_budget = .init(null);
        var turn: CaptureQueue.Turn = .{};
        opts.capture_turn = &turn;
        {
            var cohort = try acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
            defer cohort.deinit();
            try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(cohort.read_time.?));
            try std.testing.expectEqual(2, state.pinned);
            try std.testing.expectEqual(0, state.held);
        }
        try std.testing.expectEqual(1, turn.window_retries);
        try std.testing.expectEqual(0, turn.alignment_repins);
        try std.testing.expectEqual(1, turn.capture_failures[@backingInt(if (busy_pin) CaptureQueue.Turn.Phase.pin else CaptureQueue.Turn.Phase.fence)]);
        try std.testing.expectEqual(@as(usize, if (busy_pin or remount) 3 else 2), state.admitted);
        try std.testing.expectEqual(2, state.validated);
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
    for ([_]?*ParallelCapture{ null, pool }) |parallel| {
        for (1..8) |trial| {
            var states: [4]Fixture = undefined;
            var owners: [4]Fixture.Owner = undefined;
            var parts: [4]Participant(Fixture.Pin) = undefined;
            for (ids, 0..) |id, i| {
                const win = visibility_clock.Window.init(@splat(1), @splat(@intCast(id)), .{ .since = visibility_clock.Time.tick(3), .upper = visibility_clock.Time.tick(9) }, 7, 7);
                states[i] = .{ .independent = true, .width = 1, .windows = .{ win, win } };
                owners[i] = .{ .state = &states[i], .id = id };
                parts[i] = owners[i].participant("", null);
            }
            parts[3].admit = Test.delayed;
            owners[3].initial = if (trial == 7) 1 else trial;
            owners[3].delayed = if (trial == 7) 20 else 1;
            var turn: CaptureQueue.Turn = .{};
            var opts = Fixture.options;
            opts.required_lineage = @splat(1);
            opts.replay_budget = .init(null);
            opts.parallel = parallel;
            opts.capture_turn = &turn;
            const result = acquireRouted(Fixture.Pin, a, &parts, &ids, opts);
            if (trial <= 3) {
                var cohort = try result;
                defer cohort.deinit();
                try std.testing.expect(cohort.read_time != null);
                try std.testing.expectEqual(1, turn.capture_failures[@backingInt(CaptureQueue.Turn.Phase.admit)]);
                for (&states) |*state| {
                    try std.testing.expectEqual(1, state.admitted);
                    try std.testing.expectEqual(1, state.total_pins);
                }
            } else {
                try std.testing.expectError(switch (trial) {
                    4 => error.PermissionDenied,
                    5 => error.TopologyChanged,
                    6 => error.Cancelled,
                    else => error.Backpressured,
                }, result);
                try std.testing.expectEqual(if (trial == 7) @as(usize, 8) else 0, owners[3].delayed);
                try std.testing.expectEqual(0, states[3].total_pins);
                try std.testing.expectEqual(if (trial == 7) @as(usize, 11) else 0, turn.window_retries);
            }
            for (&states) |*state| try std.testing.expectEqual(0, state.pinned + state.held);
        }
    }
}

test "retained read client search cohort aligns sparse logical windows in bounded waves" {
    const T = visibility_clock.Time;
    const a = std.testing.allocator;
    const pool = try ParallelCapture.create(a, std.testing.io, 2);
    defer pool.destroy();
    for (0..4) |trial| {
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
                .windows = .{ first, first },
                .next_idle = visibility_clock.Window.init(@splat(1), domain, .{ .since = T.tick(3), .upper = T.tick(9) }, 7, 7),
                .alignment = if (trial == 1 and i == 2) .replace else .recover,
                .fault = if (trial == 2 and i == 4) .fail_pin else .none,
            };
            owner.* = .{ .state = state, .id = id };
            part.* = owner.participant("", null);
            part.recapturable = i != 2;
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
        const result = acquireRouted(Fixture.Pin, a, &parts, &groups, opts);
        turn.stopPhase();
        if (trial == 0 or trial == 3) {
            var cohort = try result;
            defer cohort.deinit();
            try std.testing.expectEqual(@backingInt(T.tick(9)) - 1, @backingInt(cohort.read_time.?));
            try std.testing.expectEqual(3, turn.alignment_repins);
            try std.testing.expectEqual(1, turn.alignment_rounds);
            try std.testing.expectEqual(1, turn.waiting_group);
            try std.testing.expectEqual(0, turn.alignment_empty + turn.alignment_replay_lag);
            try std.testing.expectEqual(@as(usize, if (trial == 3) 3 else 0), turn.alignment_floor);
            try std.testing.expectEqual(@as(usize, if (trial == 3) 0 else 3), turn.alignment_disjoint);
            try std.testing.expect(turn.alignment_wait_ns > 0);
            try std.testing.expectEqual(0, turn.capture_wait_ns);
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
    var frontier = Frontier.init(a);
    defer frontier.deinit();
    var state = Fixture{ .fault = .stale, .frontier = &frontier, .windows = .{
        visibility_clock.Window.init(@splat(1), @splat(10), .{ .since = T.tick(2), .upper = T.tick(8) }, 5, 6),
        visibility_clock.Window.init(@splat(1), @splat(4), .{ .since = T.tick(5), .upper = T.tick(10) }, 40, 41),
    } };
    try state.run(a);
    try std.testing.expectEqual(0, frontier.observations.count());
    // A replacement coordinator has neither a ring nor a replay budget.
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
    opts.frontier = &frontier;
    state = .{ .independent = true };
    try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .independent = true, .windows = original };
    for (&state.windows.?) |*window| window.lineage = @splat(9);
    try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, frontier.observations.count());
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
    opts.required_lineage = null;
    opts.frontier = null;
    prior.deinit();
    opts.minimums = &.{ 1230, 493 };
    state = .{ .windows = original, .fault = .stale };
    try std.testing.expectError(error.StatementFloorPending, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    try std.testing.expectEqual(0, state.held);
    state = .{ .windows = original, .fault = .stale };
    state.windows.?[1].lineage = @splat(9);
    try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
    // Even unanimous replacement owners must not accept a token issued
    // under the previous history with identical physical revisions.
    state = .{ .windows = original };
    for (&state.windows.?) |*window| window.lineage = @splat(9);
    try std.testing.expectError(error.InvalidQueryRequest, acquire(Fixture.Pin, a, &parts, opts));
    try std.testing.expectEqual(0, state.pinned);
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
        try std.testing.expectError(error.GenerationTransitionActive, state.run(a));
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
        state = .{ .windows = original, .omit_window = i };
        try std.testing.expectError(error.GenerationTransitionActive, state.run(a));
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(0, state.held);
        state = .{ .windows = original, .omit_window = i, .independent = true };
        var bound = Fixture.options;
        bound.required_lineage = original.?[0].lineage;
        try std.testing.expectError(error.CatalogGenerationChanged, acquire(Fixture.Pin, a, &parts, bound));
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
    state = .{ .fault = .stale, .frontier = &frontier, .windows = original };
    state.windows.?[1].incarnation = @splat(3);
    try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
    state = .{ .fault = .stale, .frontier = &frontier, .windows = state.windows };
    state.windows.?[1].incarnation = @splat(4);
    state.windows.?[1].lineage = @splat(9);
    try std.testing.expectError(error.CatalogGenerationChanged, state.run(a));
    state = .{ .fault = .stale, .frontier = &frontier, .windows = state.windows };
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
    // A cold coordinator has no witness ring to validate the token domain.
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
    var frontier = Frontier.init(a);
    defer frontier.deinit();
    var state = Fixture{ .fault = .lost, .frontier = &frontier };
    try std.testing.expectError(error.ReadUnavailable, state.run(a));
    try std.testing.expect(frontier.observations.count() == 0);
    state = .{ .fault = .stale, .frontier = &frontier };
    try std.testing.expectError(error.IndexRebuilding, state.run(a));
    state = .{ .frontier = &frontier };
    try state.run(a);
    const expected = frontier.observations.count();
    // Change the current participant while its peer lags. Even identical
    // local sequences cannot prove that a replacement coexisted with it.
    for ([_]@FieldType(Fixture, "changed"){ .missing, .replaced, .identity, .bounds }) |change| {
        state = .{ .fault = .stale, .frontier = &frontier, .changed = change };
        try std.testing.expectError(error.IndexRebuilding, state.run(a));
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
        try std.testing.expectEqual(expected, frontier.observations.count());
    }
    state = .{ .fault = .stale, .frontier = &frontier };
    try state.run(a);
    try std.testing.expectEqual(expected, frontier.observations.count());
}

test "retained read client search cohort never infers a primary identity across lag" {
    var frontier = Frontier.init(std.testing.allocator);
    defer frontier.deinit();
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
    try std.testing.expectError(error.CatalogGenerationChanged, frontier.verify(&rows, opts));
    try std.testing.expectEqual(0, frontier.observations.count());
    p.read_revision = 11;
    p.target_revision = 12;
    p.target_identity_generation = 8;
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
    p.read_revision = 12;
    try std.testing.expectError(error.CatalogGenerationChanged, p.check(opts, 1));
    p.identity_generation = 8;
    p.target_identity_generation = null;
    try p.check(opts, 1);
    try frontier.verify(&rows, opts);
}

test "retained read client search cohort refuses foreign cluster and absent schema aliases" {
    var frontier = Frontier.init(std.testing.allocator);
    defer frontier.deinit();
    var opts = Options{ .metadata_group_id = 1, .metadata_incarnation = @as([32]u8, @splat('a')), .table_id = 7, .topology_epoch = 8 };
    const Entry = struct { proof: Proof };
    var rows = [_]Entry{.{ .proof = .{
        .table_id = 7,
        .group_id = 1,
        .topology_epoch = 8,
        .read_revision = 10,
        .target_revision = 10,
        .identity_generation = 7,
        .publication = @splat(1),
        .range_digest = @splat(2),
    } }};
    try frontier.verify(&rows, opts);
    rows[0].proof.target_revision = 11;
    rows[0].proof.target_identity_generation = 8;
    const domain = revisionDomain(1, opts.metadata_incarnation, 7, 8);
    try std.testing.expect(!std.meta.eql(domain, revisionDomain(1, opts.metadata_incarnation, 7, 9)));
    opts.metadata_incarnation = @as([32]u8, @splat('b'));
    try std.testing.expect(!std.meta.eql(domain, revisionDomain(1, opts.metadata_incarnation, 7, 8)));
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
    opts.metadata_incarnation = null;
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
    opts.metadata_incarnation = @as([32]u8, @splat('0'));
    try std.testing.expectError(error.CatalogGenerationChanged, frontier.verify(&rows, opts));
    opts.metadata_incarnation = @as([32]u8, @splat('a'));
    rows[0].proof.schema_version = std.math.maxInt(u32);
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
    rows[0].proof.schema_version = null;
    rows[0].proof.sequence_domain = @as([16]u8, @splat(0));
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
    rows[0].proof.sequence_domain = null;
    try frontier.verify(&rows, opts);
}

test "retained read client search cohort remembers fenced primaries through replay without mixing owners" {
    var frontier = Frontier.init(std.testing.allocator);
    defer frontier.deinit();
    const opts = Options{ .table_id = 7, .topology_epoch = 8 };
    const Entry = struct { proof: Proof };
    var rows: [2]Entry = undefined;
    for (&rows, 1..) |*row, n| row.* = .{ .proof = .{
        .table_id = 7,
        .group_id = n,
        .topology_epoch = 8,
        .read_revision = 1,
        .target_revision = 2,
        .identity_generation = 3,
        .target_identity_generation = 4,
        .publication = @splat(@intCast(n)),
        .range_digest = @splat(@intCast(n)),
    } };
    // No evidence for [1,1]. The validated primary fences prove [2,2]
    // even though neither index has caught up.
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
    for (&rows) |*row| {
        row.proof.read_revision = 2;
        row.proof.identity_generation = 4;
    }
    for (3..64) |step| {
        for (&rows) |*row| row.proof.target_revision = step;
        try frontier.verify(&rows, opts);
    }
    rows[0].proof.read_revision = 3;
    rows[1].proof.read_revision = 1;
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
    rows[1].proof.read_revision = 3;
    try frontier.verify(&rows, opts);
    // Wrap the retention horizon and reject a stale collision.
    const capacity = 2 * max_statement_lag + 1;
    for (64..capacity + 70) |step| {
        rows[0].proof.target_revision = step;
        rows[0].proof.read_revision = step;
        rows[1].proof.read_revision = 63;
        try frontier.verify(&rows, opts);
    }
    try std.testing.expect(frontier.observations.count() <= capacity);
    rows[0].proof.read_revision -= max_statement_lag + 1;
    try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
}

test "retained read client search cohort never splices lagging owners from two atomic batches" {
    var frontier = Frontier.init(std.testing.allocator);
    defer frontier.deinit();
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
    try frontier.verify(&rows, opts);
    for (&rows) |*row| row.proof.target_revision += 1;
    try frontier.verify(&rows, opts);
    for (&rows) |*row| row.proof.target_revision += 1;
    for (0..16) |mask| {
        for (&rows, 0..) |*row, i| {
            row.proof.read_revision = 10 * (i + 1) + ((mask >> @intCast(i)) & 1);
        }
        if (mask == 0 or mask == 15) {
            try frontier.verify(&rows, opts);
        } else {
            try std.testing.expectError(error.IndexRebuilding, frontier.verify(&rows, opts));
        }
    }
    // A fresh coordinator knows neither earlier vector. Learning the
    // current target cannot certify a different set of lagging readers.
    var cold = Frontier.init(std.testing.allocator);
    defer cold.deinit();
    try std.testing.expectError(error.IndexRebuilding, cold.verify(&rows, opts));
    for (&rows) |*row| row.proof.read_revision = row.proof.target_revision;
    try cold.verify(&rows, opts);
}

// Test-only encoder for recovery of records produced by legacy servers.
// Production reads have no metadata publication capability.
const LegacyRecordFixture = struct {
    pub const Range = durable.Base.Range;

    generation: u64,
    definition: [32]u8,
    predecessor: ?[32]u8,
    ranges: []const Range,

    // The original overlapping fence identifies the cut even after replay alignment.
    // A declined participant discards the entire candidate. Only return
    // bytes to the owner after successful statement admission.
    fn capture(self: LegacyRecordFixture, alloc: std.mem.Allocator, readers: anytype, opts: Options) !?[]u8 {
        if (comptime !@hasDecl(@TypeOf(readers[0].value), "retainedPlacement")) return null;
        const incarnation = opts.metadata_incarnation orelse return null;
        const budget = opts.replay_budget orelse return null;
        if (self.ranges.len != readers.len or readers.len > 4096) return null;
        // Suppress duplicate and stale publications before allocating the
        // proposal or requesting any owner placement attestations. Apply
        // still validates the complete predecessor and every placement.
        if (self.predecessor != null) {
            var advanced = false;
            for (self.ranges, readers) |route, *entry| {
                try opts.check();
                try budget.checkpoint();
                const previous = route.previous orelse return null;
                const domain = entry.proof.sequence_domain orelse return null;
                const original = entry.fenced orelse return null;
                if (route.group != entry.proof.group_id or !std.mem.eql(u8, &previous.domain, &domain)) return null;
                if (original.revision < previous.revision) return null;
                if (original.revision == previous.revision and original.identity != previous.identity) return null;
                advanced = advanced or original.revision > previous.revision;
            }
            if (!advanced) return null;
        }
        const vector = try alloc.alloc(durable.Participant, readers.len);
        defer alloc.free(vector);
        for (readers, self.ranges, vector) |*entry, route, *item| {
            try opts.check();
            try budget.checkpoint();
            const proof = entry.proof;
            const original = entry.fenced orelse return null;
            if (proof.group_id != route.group or proof.publication == null or
                !std.meta.eql(proof.range_digest, @as(?[32]u8, route.bounds))) return null;
            item.* = .{
                .group = route.group,
                .shard = route.shard,
                .range = route.range,
                .bounds = route.bounds,
                .domain = proof.sequence_domain orelse return null,
                .revision = original.revision,
                .identity = original.identity,
                .placement = (try entry.value.retainedPlacement()) orelse return null,
            };
        }
        try opts.check();
        try budget.checkpoint();
        const head = durable.Head{
            .incarnation = incarnation,
            .metadata_group = opts.metadata_group_id,
            .table = opts.table_id,
            .generation = self.generation,
            .definition = self.definition,
            .schema_version = readers[0].proof.schema_version,
            .predecessor = self.predecessor,
            .participants = vector,
        };
        try head.validate(alloc);
        return try std.json.Stringify.valueAlloc(alloc, head, .{});
    }
};

test "retained read client search cohort transfers an issued asymmetric frontier without coordinator state" {
    const a = std.testing.allocator;
    const Lookup = struct {
        state: *Fixture,
        bytes: []const u8,
        calls: usize = 0,

        fn load(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, table: u64, _: RoutingBudget) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(0, self.state.held);
            try std.testing.expectEqual(3, self.state.validated);
            try std.testing.expectEqual(1, group);
            try std.testing.expectEqual(7, table);
            self.calls += 1;
            return try alloc.dupe(u8, self.bytes);
        }
    };
    const ids = [_]u64{ 10, 4, 8 };
    const cut = [_]u64{ 103, 206, 305 };
    const lag = [_]u64{ 2, 1, 4 };
    const keys = [_][]const u8{ "", "g", "m" };
    var state = Fixture{ .width = 3, .alignment = .recover };
    var owners: [3]Fixture.Owner = undefined;
    var parts: [3]Participant(Fixture.Pin) = undefined;
    var route: [3]LegacyRecordFixture.Range = undefined;
    for (ids, 0..) |id, i| {
        owners[i] = .{ .state = &state, .id = id, .initial = cut[i], .lag = 0 };
        parts[i] = owners[i].participant(keys[i], if (i + 1 == keys.len) null else keys[i + 1]);
        route[i] = .{ .group = id, .shard = id, .range = id, .bounds = @splat(@intCast(id)) };
    }
    var opts = Fixture.options;
    opts.metadata_group_id = 1;
    opts.metadata_incarnation = @as([32]u8, @splat('a'));
    opts.replay_budget = .init(null);
    const bytes = capture: {
        // Construct a legacy record explicitly. Routed acquisition and
        // reader teardown have no callback for writing such records.
        const legacy = LegacyRecordFixture{ .generation = 3, .definition = @splat(1), .predecessor = null, .ranges = &route };
        var cohort = try acquireRouted(Fixture.Pin, a, &parts, &ids, opts);
        defer cohort.deinit();
        break :capture (try legacy.capture(a, cohort.readers, opts)) orelse return error.MissingStatementFrontier;
    };
    defer a.free(bytes);
    try std.testing.expectEqual(0, state.pinned);

    // A quiet cut must not append another metadata command. A newer
    // owner cannot compensate for another owner's rewind or reset.
    for (&route, cut) |*range, revision|
        range.previous = .{ .domain = @splat(@intCast(range.group)), .revision = revision, .identity = revision + 1000 };
    for (0..5) |trial| {
        state = .{ .width = 3, .alignment = .recover };
        const issuer = LegacyRecordFixture{ .generation = 3, .definition = @splat(1), .predecessor = durable.digest(bytes), .ranges = &route };
        const saved = route[2];
        defer route[2] = saved;
        owners[0].initial = cut[0] + @as(u64, @intFromBool(trial != 0));
        switch (trial) {
            1 => route[2].previous.?.revision += 1,
            2 => route[2].previous.?.domain = @splat(99),
            3 => route[2].previous.?.identity += 1,
            else => {},
        }
        var cohort = try acquireRouted(Fixture.Pin, a, &parts, &ids, opts);
        defer cohort.deinit();
        const candidate = try issuer.capture(a, cohort.readers, opts);
        defer if (candidate) |data| a.free(data);
        try std.testing.expectEqual(trial == 4, candidate != null);
    }
    try std.testing.expectEqual(0, state.pinned);

    // Only the storage record survives. A second capture would lose
    // leadership, so an accepted read must use exactly the certified cut.
    var lookup = Lookup{ .state = &state, .bytes = bytes };
    opts.recovery = .{ .ptr = &lookup, .lookup = Lookup.load };
    for (&owners, lag) |*owner, delta| owner.lag = delta;
    for (0..4) |trial| {
        state = .{ .width = 3, .alignment = .lost };
        for (&owners, 0..) |*owner, i| owner.initial = cut[i] + @as(u64, @intFromBool(i == trial));
        if (trial < 3) {
            // One component is already at a later batch. It cannot be
            // spliced into the earlier publication even if others match.
            try std.testing.expectError(error.ReadUnavailable, acquireRouted(Fixture.Pin, a, &parts, &ids, opts));
        } else {
            var recovered = try acquireRouted(Fixture.Pin, a, &parts, &ids, opts);
            defer recovered.deinit();
            try std.testing.expectEqual(3, state.validated);
            for (ids, cut) |id, revision| try std.testing.expectEqual(revision, (try recovered.reader(id)).revision);
        }
        try std.testing.expectEqual(0, state.held);
        try std.testing.expectEqual(0, state.pinned);
    }
    try std.testing.expectEqual(4, lookup.calls);
}

test "retained read client search cohort cold recovery checks the exact vector after releasing fences" {
    const Lookup = struct {
        state: *Fixture,
        head: durable.Head,
        unavailable: bool = false,
        calls: usize = 0,

        fn load(ptr: *anyopaque, a: std.mem.Allocator, group: u64, table: u64, _: RoutingBudget) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(0, self.state.held);
            try std.testing.expectEqual(2, self.state.validated);
            try std.testing.expectEqual(self.head.metadata_group, group);
            try std.testing.expectEqual(self.head.table, table);
            self.calls += 1;
            if (self.unavailable) return error.CatalogRoutingUnavailable;
            return try std.json.Stringify.valueAlloc(a, self.head, .{});
        }
    };
    var state = Fixture{ .alignment = .recover };
    var left = Fixture.Owner{ .state = &state, .id = 10, .lag = 2 };
    var right = Fixture.Owner{ .state = &state, .id = 4, .lag = 1 };
    const parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
    const placement: durable.Placement = .{ .node = 1, .store = 2, .replica = 3, .version = 4, .root = 5 };
    var vector = [_]durable.Participant{
        .{ .placement = placement, .group = 10, .shard = 10, .range = 10, .bounds = @splat(10), .domain = @splat(10), .revision = 1230, .identity = 2230 },
        .{ .placement = placement, .group = 4, .shard = 4, .range = 4, .bounds = @splat(4), .domain = @splat(4), .revision = 492, .identity = 1492 },
    };
    var lookup = Lookup{ .state = &state, .head = .{ .metadata_group = 1, .table = 7, .schema_version = 9, .definition = @splat(1), .generation = 3, .incarnation = @splat('a'), .participants = &vector } };
    var opts = Fixture.options;
    opts.metadata_group_id = 1;
    opts.metadata_incarnation = lookup.head.incarnation;
    opts.replay_budget = .init(null);
    var route = [_]LegacyRecordFixture.Range{
        .{ .group = 10, .shard = 10, .range = 10, .bounds = @splat(10) },
        .{ .group = 4, .shard = 4, .range = 4, .bounds = @splat(4) },
    };
    for (&route, vector) |*range, row|
        range.previous = .{ .domain = row.domain, .revision = row.revision, .identity = row.identity };
    const issuer = LegacyRecordFixture{ .generation = 3, .definition = @splat(1), .predecessor = @splat(17), .ranges = &route };
    for (0..8) |trial| {
        route[1].bounds = @splat(if (trial == 6) 99 else 4);
        // The request policy controls recovery. A cacheless routing
        // session can still use storage evidence for a published read.
        opts.recovery = if (trial == 4) null else .{ .ptr = &lookup, .lookup = Lookup.load };
        vector[1].placement.root = if (trial == 6) 9 else 5;
        lookup.unavailable = trial == 5;
        // A new coordinator has no observation history. Strict queries
        // deliberately omit the published frontier, including on restart.
        var cold = Frontier.init(std.testing.allocator);
        defer cold.deinit();
        opts.frontier = if (trial == 4 or trial == 7) null else &cold;
        state = .{ .alignment = .recover };
        vector[0].domain = @splat(if (trial == 1) 99 else 10);
        vector[1].revision = if (trial == 2) 493 else 492;
        opts.minimums = if (trial == 3) &.{ 1232, 493 } else &.{};
        var cohort = try acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
        defer cohort.deinit();
        opts.floor_domain = cohort.revision_domain;
        try std.testing.expectEqual(@as(u64, 1232), cohort.readers[0].fenced.?.revision);
        try std.testing.expectEqual(@as(u64, 2232), cohort.readers[0].fenced.?.identity);
        try std.testing.expectEqual(@as(u64, 493), cohort.readers[1].fenced.?.revision);
        const candidate = try issuer.capture(std.testing.allocator, cohort.readers, opts);
        defer if (candidate) |data| std.testing.allocator.free(data);
        if (trial == 6) {
            try std.testing.expect(candidate == null);
        } else {
            var captured = try durable.decode(std.testing.allocator, candidate.?);
            defer captured.deinit();
            try std.testing.expectEqual(@as(u64, 1232), captured.value.participants[0].revision);
            try std.testing.expectEqual(@as(u64, 2232), captured.value.participants[0].identity);
            try std.testing.expectEqual(@as(u64, 493), captured.value.participants[1].revision);
            try std.testing.expectEqual(@as(u64, 1493), captured.value.participants[1].identity);
            try std.testing.expectEqual(placement, captured.value.participants[1].placement);
            try std.testing.expectEqual(@as([32]u8, @splat(17)), captured.value.predecessor.?);
        }
        const recovered = trial == 0 or trial == 7;
        if (!recovered) try std.testing.expectEqual(@as(u64, 1233), cohort.readers[0].proof.target_revision);
        try std.testing.expectEqual(@as(u64, if (recovered) 1230 else 1232), cohort.readers[0].proof.read_revision);
        try std.testing.expectEqual(@as(u64, if (recovered) 492 else 493), cohort.readers[1].proof.read_revision);
    }
    try std.testing.expectEqual(6, lookup.calls);
    state = .{ .alignment = .recover, .drop_placement = true };
    var aligned = try acquire(Fixture.Pin, std.testing.allocator, &parts, opts);
    try std.testing.expectEqual(@as(u64, 1232), aligned.readers[0].proof.read_revision);
    try std.testing.expectEqual(@as(u64, 493), aligned.readers[1].proof.read_revision);
    try std.testing.expectEqual(7, lookup.calls);
    aligned.deinit();
    try std.testing.expectEqual(0, state.pinned);
}

test "retained read client search cohort applies freshness floors before choosing historical readers" {
    const a = std.testing.allocator;
    var frontier = Frontier.init(a);
    defer frontier.deinit();
    var opts = Fixture.options;
    opts.frontier = &frontier;
    opts.replay_budget = .init(null);
    var state = Fixture{ .alignment = .recover };
    var left = Fixture.Owner{ .state = &state, .id = 10, .lag = 0 };
    var right = Fixture.Owner{ .state = &state, .id = 4, .lag = 0 };
    const parts = [_]Participant(Fixture.Pin){ left.participant("", "m"), right.participant("m", null) };
    // Certify the old vector. Only one range requires a newer revision.
    var initial = try acquire(Fixture.Pin, a, &parts, opts);
    opts.floor_domain = initial.revision_domain;
    try std.testing.expect(opts.floor_domain != null);
    initial.deinit();
    left.lag = 1;
    right.lag = 1;
    state = .{ .alignment = .recover };
    opts.minimums = &.{ 1230, 492 };
    var covered = try acquire(Fixture.Pin, a, &parts, opts);
    try std.testing.expectEqual(2, state.validated);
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
    var frontier = Frontier.init(a);
    defer frontier.deinit();
    var opts = Fixture.options;
    opts.frontier = &frontier;
    opts.replay_budget = .init(null);
    var state = Fixture{ .width = 1, .alignment = .recover };
    var owner = Fixture.Owner{ .state = &state, .id = 1, .initial = 103, .lag = 2 };
    const parts = [_]Participant(Fixture.Pin){owner.participant("", null)};
    var page = try acquire(Fixture.Pin, a, &parts, opts);
    defer page.deinit();
    try std.testing.expectEqual(103, page.readers[0].proof.read_revision);
    try std.testing.expectEqual(105, page.readers[0].proof.target_revision);
    try std.testing.expectEqual(1, state.admitted);
    try std.testing.expectEqual(0, frontier.observations.count());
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
            fn pin(ptr: *anyopaque) !?Reader(Fixture.Pin) {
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
            const result = captureIndependentWindows(Fixture.Pin, false, &parts, &readers, &pinned, opts, pool);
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
        }
        for (&states) |*state| try std.testing.expectEqual(0, state.held + state.pinned);
    }
}
