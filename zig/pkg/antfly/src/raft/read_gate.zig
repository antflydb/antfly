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
const raft_engine = @import("raft_engine");
const db_types = @import("antfly_local_sources").storage_db_types;
const read_state_observer_mod = @import("antfly_read_state_observer");

/// Tracks quorum ReadIndex requests until the matching ReadState has crossed
/// this replica's state-machine apply boundary. Registration is request
/// bounded, cancellation removes ownership immediately, and context identity
/// is canonical rather than delegated to caller string conventions.
pub const AppliedReadTracker = struct {
    pub const context_prefix = "antfly-read-safe-v2:";

    pub const Token = struct {
        group_id: u64,
        request_id: u64,
    };

    pub const Registration = struct {
        token: Token,
        request_ctx: []const u8,
    };

    const Waiter = struct {
        target_index: ?u64 = null,
        complete: bool = false,
        // A zero reference count is an ordinary, single-consumer gate.
        shared_refs: usize = 0,
        submissions: u64 = 0,
        next_attempt_ns: u64 = 0,
        retry_ns: u64 = 0,
        first_submit_ns: u64 = 0,
        ready_ns: ?u64 = null,
    };

    // Visibility changes when the read tracker publishes the applied position.
    // Subscribe and publish under one lock, including a recovered cursor that
    // advances without a new write outcome. Each mounted group borrows at
    // most one signal, allocated only while readers are actually parked.
    pub const max_progress_waiters: usize = 256;

    const ProgressSignal = struct {
        io: std.Io,
        observers: usize = 0,
        epoch: std.atomic.Value(u32) = .init(0),

        fn wake(self: *@This()) void {
            _ = self.epoch.fetchAdd(1, .release);
            std.Io.futexWake(self.io, u32, &self.epoch.raw, std.math.maxInt(u32));
        }
    };

    pub const ProgressWatch = struct {
        tracker: *AppliedReadTracker,
        group: u64,
        signal: *ProgressSignal,
        observed: u32,
        position: u64,

        pub fn arm(tracker: *AppliedReadTracker, io: std.Io, group: u64, expected: ?u64) ?ProgressWatch {
            if (!tracker.mutex.tryLock()) return null;
            defer tracker.mutex.unlock();
            if (!tracker.accepting or tracker.progress_waiters >= max_progress_waiters) return null;
            const slot = tracker.applied_indexes.getPtr(group) orelse return null;
            const position = slot.progress.completed;
            if (position == 0 or (expected != null and expected.? != position)) return null;
            const signal = slot.signal orelse blk: {
                const created = tracker.allocator.create(ProgressSignal) catch return null;
                created.* = .{ .io = io };
                slot.signal = created;
                break :blk created;
            };
            tracker.progress_waiters += 1;
            signal.observers += 1;
            return .{
                .tracker = tracker,
                .group = group,
                .signal = signal,
                .observed = signal.epoch.load(.acquire),
                .position = position,
            };
        }

        pub fn notified(self: ProgressWatch) bool {
            return self.signal.epoch.load(.acquire) != self.observed;
        }

        // The watch pins its signal across retirement. A replacement cannot
        // reuse that address until every reader of the old mount has left.
        pub fn release(self: ProgressWatch) ReadSafetyBarrier.ProgressWake {
            const tracker = self.tracker;
            lock(&tracker.mutex);
            defer tracker.mutex.unlock();
            tracker.progress_waiters -= 1;
            self.signal.observers -= 1;
            const last = self.signal.observers == 0;
            defer if (last) tracker.allocator.destroy(self.signal);
            const slot = tracker.applied_indexes.getPtr(self.group) orelse return .replaced;
            if (slot.signal != self.signal) return .replaced;
            if (last) slot.signal = null;
            if (slot.progress.completed <= self.position) return .unchanged;
            return .{ .applied = slot.progress.completed };
        }

        pub fn deinit(self: ProgressWatch) void {
            _ = self.release();
        }

        pub fn now(io: std.Io) u64 {
            return @intCast(@max(0, std.Io.Clock.now(.awake, io).nanoseconds));
        }

        pub fn wait(self: ProgressWatch, end: u64) !bool {
            while (!self.notified()) {
                const remaining = end -| now(self.signal.io);
                if (remaining == 0) return false;
                try std.Io.futexWaitTimeout(self.signal.io, u32, &self.signal.epoch.raw, self.observed, .{
                    .duration = .{ .clock = .awake, .raw = .fromNanoseconds(@intCast(remaining)) },
                });
            }
            return true;
        }
    };

    const Applied = struct {
        signal: ?*ProgressSignal = null,
        progress: ReadSafetyBarrier.Progress = .{},
        leader: ?*raft_engine.core.raft.Raft.LeadershipObservation = null,
        mount: u64 = 0,
        // A published reader can lag the leader's first entry. Recovery
        // must have observed application through an entry in this term.
        current_term_applied: bool = false,

        fn resetObservers(self: *@This()) void {
            if (self.signal) |signal| signal.wake();
            self.signal = null;
        }

        fn detach(self: *@This()) void {
            if (self.leader) |leader| leader.release();
            self.leader = null;
            self.current_term_applied = false;
        }
    };

    pub const ReadCounts = struct {
        registrations: u64 = 0,
        joins: u64 = 0,
        submissions: u64 = 0,
        retries: u64 = 0,
        runtime_waits: u64 = 0,
        runtime_wait_ns: u64 = 0,
        coalesced_waits: u64 = 0,
        completed: u64 = 0,
        submit_to_ready_ns: u64 = 0,
        observed: u64 = 0,
        ready_to_observe_ns: u64 = 0,
    };

    progress_waiters: usize = 0,
    counts: ReadCounts = .{},
    allocator: std.mem.Allocator,
    incarnation: u128,
    mutex: std.atomic.Mutex = .unlocked,
    accepting: bool = true,
    next_request_id: u64 = 1,
    applied_indexes: std.AutoHashMapUnmanaged(u64, Applied) = .empty,
    waiters: std.AutoHashMapUnmanaged(Token, Waiter) = .empty,

    /// The owner supplies a fresh identity on every restart. VOPR obtains it
    /// from its controlled I/O stream, never from hidden host randomness.
    pub fn init(allocator: std.mem.Allocator, incarnation: u128) AppliedReadTracker {
        return .{ .allocator = allocator, .incarnation = incarnation };
    }

    pub fn deinit(self: *AppliedReadTracker) void {
        self.detachLeaders();
        self.applied_indexes.deinit(self.allocator);
        self.waiters.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn register(self: *AppliedReadTracker, group_id: u64, buffer: []u8) !Registration {
        return self.registerRead(group_id, buffer, false);
    }

    /// Metadata has a single group per tracker. A caller may join the newest
    /// registration only until the first submission has been claimed. No
    /// completed or in-flight quorum proof can admit a later caller.
    pub fn registerPending(self: *AppliedReadTracker, group_id: u64, buffer: []u8) !Registration {
        return self.registerRead(group_id, buffer, true);
    }

    fn registerRead(self: *AppliedReadTracker, group_id: u64, buffer: []u8, comptime shared: bool) !Registration {
        const token = try self.reserve(group_id, shared);
        errdefer self.cancel(token);
        // Each submitter owns its own bytes. Canceling the first caller
        // cannot invalidate the context of a surviving caller.
        const ctx = std.fmt.bufPrint(buffer, context_prefix ++ "{x:0>32}:{x}", .{ self.incarnation, token.request_id }) catch
            return error.ReadIndexContextTooLong;
        return .{ .token = token, .request_ctx = ctx };
    }

    fn reserve(self: *AppliedReadTracker, group_id: u64, comptime shared: bool) !Token {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (!self.accepting) return error.Canceled;
        if (shared) {
            const prior: Token = .{ .group_id = group_id, .request_id = self.next_request_id -% 1 };
            if (self.waiters.getPtr(prior)) |waiter| {
                if (waiter.shared_refs != 0 and waiter.retry_ns == 0 and waiter.target_index == null) {
                    waiter.shared_refs = try std.math.add(usize, waiter.shared_refs, 1);
                    self.counts.registrations +|= 1;
                    self.counts.joins +|= 1;
                    return prior;
                }
            }
        }
        if (self.next_request_id == 0) return error.AppliedReadIdentityExhausted;
        const token: Token = .{ .group_id = group_id, .request_id = self.next_request_id };
        self.next_request_id +%= 1;
        const result = try self.waiters.getOrPut(self.allocator, token);
        if (result.found_existing) return error.DuplicateAppliedReadToken;
        result.value_ptr.* = .{ .shared_refs = @intFromBool(shared) };
        if (shared) self.counts.registrations +|= 1;
        return token;
    }

    pub fn cancel(self: *AppliedReadTracker, token: Token) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const waiter = self.waiters.getPtr(token) orelse return;
        if (waiter.shared_refs > 1) {
            waiter.shared_refs -= 1;
            return;
        }
        _ = self.waiters.remove(token);
    }

    pub fn noteReadWait(self: *AppliedReadTracker, ns: u64, coalesced: bool) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.counts.runtime_waits +|= 1;
        self.counts.runtime_wait_ns +|= ns;
        if (coalesced) self.counts.coalesced_waits +|= 1;
    }

    pub fn readCounts(self: *AppliedReadTracker) ReadCounts {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return self.counts;
    }

    pub const Pending = struct { index: ?u64, due: bool, submissions: u64 };

    /// Non-consuming. Each waiter releases its reference on every exit.
    pub fn pending(self: *AppliedReadTracker, token: Token, now_ns: u64) error{Canceled}!Pending {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const waiter = self.waiters.getPtr(token) orelse return error.Canceled;
        std.debug.assert(waiter.shared_refs != 0);
        // A joined cohort has one submission clock and one first observer,
        // regardless of retries, followers or cancellation of the submitter.
        if (waiter.ready_ns) |ready| {
            self.counts.observed +|= 1;
            self.counts.ready_to_observe_ns +|= now_ns -| ready;
            waiter.ready_ns = null;
        }
        return .{
            .index = if (waiter.complete) waiter.target_index else null,
            .due = waiter.target_index == null and now_ns >= waiter.next_attempt_ns,
            .submissions = waiter.submissions,
        };
    }

    /// Called with runtime ownership immediately before requestReadIndex.
    /// Close registration before releasing this lock. The runtime may
    /// deliver a ReadState synchronously. Never lock it from the tracker.
    pub fn claimPending(self: *AppliedReadTracker, token: Token, now_ns: u64, initial_ns: u64, cap_ns: u64) error{Canceled}!bool {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const waiter = self.waiters.getPtr(token) orelse return error.Canceled;
        std.debug.assert(waiter.shared_refs != 0 and initial_ns > 0 and cap_ns >= initial_ns);
        if (waiter.target_index != null or now_ns < waiter.next_attempt_ns) return false;
        if (waiter.submissions == 0) waiter.first_submit_ns = now_ns;
        if (waiter.retry_ns != 0) self.counts.retries +|= 1;
        self.counts.submissions +|= 1;
        waiter.submissions +|= 1;
        waiter.retry_ns = if (waiter.retry_ns == 0) initial_ns else @min(waiter.retry_ns *| 2, cap_ns);
        waiter.next_attempt_ns = now_ns +| waiter.retry_ns;
        return true;
    }

    pub fn takeCompleted(self: *AppliedReadTracker, token: Token) bool {
        return self.takeCompletedIndex(token) != null;
    }

    pub fn takeCompletedIndex(self: *AppliedReadTracker, token: Token) ?u64 {
        return self.takeActiveCompletedIndex(token) catch null;
    }

    /// Stop and admission serialize with reply delivery. Keep the sequence
    /// across a restart so delayed replies cannot satisfy new callers.
    pub fn setAccepting(self: *AppliedReadTracker, accepting: bool) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.accepting = accepting;
        if (!accepting) {
            self.detachLeaders();
            self.waiters.clearRetainingCapacity();
        }
    }

    pub fn takeActiveCompletedIndex(self: *AppliedReadTracker, token: Token) error{Canceled}!?u64 {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const waiter = self.waiters.get(token) orelse return error.Canceled;
        if (!waiter.complete) return null;
        _ = self.waiters.remove(token);
        return waiter.target_index;
    }

    /// Retransmit only until one quorum proof arrives. Local apply can lag
    /// independently; that must not keep issuing fresh ReadIndex requests.
    pub fn needsReadIndex(self: *AppliedReadTracker, token: Token) bool {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const waiter = self.waiters.get(token) orelse return false;
        return waiter.target_index == null;
    }

    /// One slot per mounted group, shared with ReadIndex completion.
    /// A missed scheduling hint must never reject a durable write.
    pub fn noteDelivered(self: *AppliedReadTracker, group_id: u64, index: u64) void {
        if (index == 0) return;
        lock(&self.mutex);
        defer self.mutex.unlock();
        const entry = self.applied_indexes.getOrPut(self.allocator, group_id) catch return;
        if (!entry.found_existing) entry.value_ptr.* = .{};
        entry.value_ptr.progress.delivered = @max(index, entry.value_ptr.progress.delivered);
    }

    pub fn progress(self: *AppliedReadTracker, group_id: u64) ReadSafetyBarrier.Progress {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return (self.applied_indexes.get(group_id) orelse Applied{}).progress;
    }

    fn detachLeaders(self: *AppliedReadTracker) void {
        var it = self.applied_indexes.valueIterator();
        while (it.next()) |entry| {
            entry.resetObservers();
            entry.detach();
        }
    }

    /// Install under the driver mutex after checking the durable cursor.
    /// Retire with this mount's existing apply slot, never with a query.
    pub fn bindLeader(self: *AppliedReadTracker, group: u64, mount: u64, node: *raft_engine.core.raft.Raft, applied_term: ?u64) !void {
        const leader = try node.observeLeadership(self.allocator);
        errdefer leader.release();
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (!self.accepting) return error.Canceled;
        const entry = self.applied_indexes.getPtr(group) orelse return error.ReadUnavailable;
        if (entry.mount != 0 and entry.mount != mount) entry.resetObservers();
        entry.detach();
        entry.mount = mount;
        entry.leader = leader;
        entry.current_term_applied = applied_term != null and applied_term.? == leader.term;
    }

    /// Never touch driver-owned state here. Only noteApplied advances the
    /// cursor. Check revocation after sampling it so an overlapping step-down
    /// cannot pair a previous leader with a later completion.
    pub fn publishedPrefix(self: *AppliedReadTracker, group: u64) ?ReadSafetyBarrier.FrozenProof {
        return self.observedPrefix(group, false);
    }

    /// A recovery cursor may advance only within a certified leader term.
    /// This is not a quorum read or an admission proof for a proposal.
    pub fn recoveryPrefix(self: *AppliedReadTracker, group: u64) ?ReadSafetyBarrier.FrozenProof {
        return self.observedPrefix(group, true);
    }

    fn observedPrefix(self: *AppliedReadTracker, group: u64, require_current_term: bool) ?ReadSafetyBarrier.FrozenProof {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (!self.accepting) return null;
        const entry = self.applied_indexes.get(group) orelse return null;
        if (require_current_term and !entry.current_term_applied) return null;
        const leader = entry.leader orelse return null;
        if (entry.progress.completed == 0 or !leader.current()) return null;
        return .{ .incarnation = self.incarnation, .term = leader.term, .applied_index = entry.progress.completed, .local_mount = entry.mount };
    }

    pub fn noteApplied(self: *AppliedReadTracker, group_id: u64, applied_index: u64) !void {
        _ = try self.noteAppliedAt(group_id, applied_index, null);
    }

    fn completeLocked(self: *AppliedReadTracker, waiter: *Waiter, now_ns: ?u64) bool {
        if (waiter.complete) return false;
        waiter.complete = true;
        if (waiter.shared_refs == 0) return false;
        if (now_ns) |ready| {
            if (waiter.submissions != 0) {
                waiter.ready_ns = ready;
                self.counts.completed +|= 1;
                self.counts.submit_to_ready_ns +|= ready -| waiter.first_submit_ns;
            }
        }
        return true;
    }

    /// Return a wake hint only for a newly completed shared cohort. The
    /// caller signals after dropping the tracker lock. Delivery still
    /// requires polling the original registration, including its incarnation.
    pub fn noteAppliedAt(self: *AppliedReadTracker, group_id: u64, applied_index: u64, now_ns: ?u64) !bool {
        if (applied_index == 0) return false;
        lock(&self.mutex);
        defer self.mutex.unlock();
        const entry = try self.applied_indexes.getOrPut(self.allocator, group_id);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        if (applied_index <= entry.value_ptr.progress.completed) return false;
        var wake = false;
        entry.value_ptr.progress.completed = applied_index;
        entry.value_ptr.progress.delivered = @max(applied_index, entry.value_ptr.progress.delivered);
        if (entry.value_ptr.signal) |signal| signal.wake();
        const visible_index = applied_index;
        var waiters = self.waiters.iterator();
        while (waiters.next()) |waiter| {
            if (waiter.key_ptr.group_id != group_id) continue;
            const target_index = waiter.value_ptr.target_index orelse continue;
            if (visible_index >= target_index and self.completeLocked(waiter.value_ptr, now_ns)) wake = true;
        }
        return wake;
    }

    pub fn appliedIndex(self: *AppliedReadTracker, group_id: u64) u64 {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return (self.applied_indexes.get(group_id) orelse Applied{}).progress.completed;
    }

    /// Consume the quorum proof independently of apply completion. Frozen
    /// statement validation must reject a proof beyond its captured applied
    /// index, not wait for the apply lock that the statement itself owns.
    pub fn takeObservedIndex(self: *AppliedReadTracker, token: Token) ?u64 {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const waiter = self.waiters.get(token) orelse return null;
        const index = waiter.target_index orelse return null;
        _ = self.waiters.remove(token);
        return index;
    }

    pub fn observeReadStates(
        self: *AppliedReadTracker,
        group_id: u64,
        read_states: []const raft_engine.core.ReadState,
    ) void {
        _ = self.observeReadStatesAt(group_id, read_states, null);
    }

    pub fn observeReadStatesAt(
        self: *AppliedReadTracker,
        group_id: u64,
        read_states: []const raft_engine.core.ReadState,
        now_ns: ?u64,
    ) bool {
        if (read_states.len == 0) return false;
        var wake = false;
        lock(&self.mutex);
        defer self.mutex.unlock();
        const applied_index = (self.applied_indexes.get(group_id) orelse Applied{}).progress.completed;
        for (read_states) |read_state| {
            if (!std.mem.startsWith(u8, read_state.request_ctx, context_prefix)) continue;
            const suffix = read_state.request_ctx[context_prefix.len..];
            if (suffix.len < 34 or suffix[32] != ':') continue;
            const incarnation = std.fmt.parseUnsigned(u128, suffix[0..32], 16) catch continue;
            if (incarnation != self.incarnation) continue;
            const encoded_id = suffix[33..];
            if (encoded_id.len == 0) continue;
            const request_id = std.fmt.parseUnsigned(u64, encoded_id, 16) catch continue;
            const waiter = self.waiters.getPtr(.{
                .group_id = group_id,
                .request_id = request_id,
            }) orelse continue;
            // A retransmission may return a later proof for this same logical
            // read. Keep the first valid proof and never move its apply target
            // or turn a completed waiter back into pending work.
            if (waiter.target_index != null) continue;
            waiter.target_index = read_state.index;
            if (applied_index >= read_state.index and self.completeLocked(waiter, now_ns)) wake = true;
        }
        return wake;
    }

    pub fn retireGroup(self: *AppliedReadTracker, group_id: u64) void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (self.applied_indexes.getPtr(group_id)) |entry| {
            entry.resetObservers();
            entry.detach();
        }
        _ = self.applied_indexes.remove(group_id);
        var waiters = self.waiters.iterator();
        while (waiters.next()) |waiter| {
            if (waiter.key_ptr.group_id == group_id) self.waiters.removeByPtr(waiter.key_ptr);
        }
    }

    pub fn pendingCount(self: *AppliedReadTracker) usize {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return self.waiters.count();
    }

    pub fn observer(self: *AppliedReadTracker) read_state_observer_mod.ReadStateObserver {
        return .{
            .ptr = self,
            .vtable = &.{ .on_read_states = onReadStates },
        };
    }

    fn onReadStates(
        ptr: *anyopaque,
        group_id: raft_engine.core.types.GroupId,
        read_states: []const raft_engine.core.ReadState,
    ) !void {
        const self: *AppliedReadTracker = @ptrCast(@alignCast(ptr));
        self.observeReadStates(group_id, read_states);
    }

    fn lock(mutex: *std.atomic.Mutex) void {
        while (!mutex.tryLock()) std.atomic.spinLoopHint();
    }
};

const read_contract = @import("antfly_local_sources").storage_read_consistency;
pub const EnrichmentReadKind = read_contract.EnrichmentReadKind;
pub const ReadConsistency = read_contract.ReadConsistency;
pub const ReadIndexRequester = read_contract.ReadIndexRequester;
pub const ReadSafetyBarrier = read_contract.ReadSafetyBarrier;
pub const ReadSafetyCallback = read_contract.ReadSafetyCallback;
pub const CallbackReadSafetyBarrier = read_contract.CallbackReadSafetyBarrier;
pub const alreadyReadSafeBarrier = read_contract.alreadyReadSafeBarrier;
pub const unavailableReadSafetyBarrier = read_contract.unavailableReadSafetyBarrier;
pub const EnrichmentReadIndexRequester = read_contract.EnrichmentReadIndexRequester;
pub const EnrichmentReadGate = read_contract.EnrichmentReadGate;
test "frozen read quorum proof is observable without falsely completing apply" {
    var tracker = AppliedReadTracker.init(std.testing.allocator, 7);
    defer tracker.deinit();
    var first_buffer: [160]u8 = undefined;
    var second_buffer: [160]u8 = undefined;
    const frozen = try tracker.register(2, &first_buffer);
    const ordinary = try tracker.register(2, &second_buffer);
    try tracker.noteApplied(2, 10);
    tracker.observeReadStates(2, &.{
        .{ .index = 11, .request_ctx = @constCast(frozen.request_ctx) },
        .{ .index = 11, .request_ctx = @constCast(ordinary.request_ctx) },
    });
    try std.testing.expect(!tracker.takeCompleted(ordinary.token));
    try std.testing.expectEqual(@as(?u64, 11), tracker.takeObservedIndex(frozen.token));
    try std.testing.expectEqual(@as(?u64, null), tracker.takeObservedIndex(frozen.token));
    try tracker.noteApplied(2, 11);
    try std.testing.expect(tracker.takeCompleted(ordinary.token));
    const proof = ReadSafetyBarrier.FrozenProof{ .incarnation = 7, .term = 3, .applied_index = 10 };
    try proof.validate(7, 3, true, 10);
    try std.testing.expectError(error.ReadUnavailable, proof.validate(7, 3, true, 11));
    try std.testing.expectError(error.NotLeader, proof.validate(7, 4, true, 10));
    try std.testing.expectError(error.NotLeader, proof.validate(8, 3, true, 10));
    try std.testing.expectError(error.NotLeader, proof.validate(7, 3, false, 10));
}

test "enrichment read gate supports explicit consistency modes" {
    const Recorder = struct {
        group_id: u64 = 0,
        request_ctx: [64]u8 = undefined,
        request_ctx_len: usize = 0,
        request_count: usize = 0,

        fn requester(self: *@This()) ReadSafetyBarrier {
            return .{
                .ptr = self,
                .vtable = &.{
                    .wait_read_safe = waitReadSafe,
                },
            };
        }

        fn waitReadSafe(ptr: *anyopaque, group_id: u64, request_ctx: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.group_id = group_id;
            @memcpy(self.request_ctx[0..request_ctx.len], request_ctx);
            self.request_ctx_len = request_ctx.len;
            self.request_count += 1;
        }
    };

    var recorder = Recorder{};
    const gate = EnrichmentReadGate.init(recorder.requester());
    try gate.prepare(77, .search, .read_index);

    try std.testing.expectEqual(@as(u64, 77), recorder.group_id);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.request_ctx[0..recorder.request_ctx_len]);

    try gate.prepare(77, .lookup, .leader_lease);
    try std.testing.expectEqualStrings("enrichment:lookup:leader_lease", recorder.request_ctx[0..recorder.request_ctx_len]);

    const requests_before_stale = recorder.request_count;
    try gate.prepare(77, .scan, .stale);
    try std.testing.expectEqual(requests_before_stale, recorder.request_count);

    try gate.prepareSearch(77, .{}, .read_index);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.request_ctx[0..recorder.request_ctx_len]);

    try gate.prepareLookup(77, "doc:a", .{}, .leader_lease);
    try std.testing.expectEqualStrings("enrichment:lookup:leader_lease", recorder.request_ctx[0..recorder.request_ctx_len]);

    try gate.prepareScan(77, "doc:a", "doc:z", .{}, .read_index);
    try std.testing.expectEqualStrings("enrichment:scan:read_index", recorder.request_ctx[0..recorder.request_ctx_len]);
}

test "callback read safety barrier forwards calls" {
    const Recorder = struct {
        group_id: u64 = 0,
        request_ctx: [64]u8 = undefined,
        request_ctx_len: usize = 0,

        fn callback(ctx: ?*anyopaque, group_id: u64, request_ctx: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.group_id = group_id;
            @memcpy(self.request_ctx[0..request_ctx.len], request_ctx);
            self.request_ctx_len = request_ctx.len;
        }
    };

    var recorder = Recorder{};
    const callback_barrier = CallbackReadSafetyBarrier.init(&recorder, Recorder.callback);
    try callback_barrier.barrier().waitReadSafe(91, "enrichment:lookup");

    try std.testing.expectEqual(@as(u64, 91), recorder.group_id);
    try std.testing.expectEqualStrings("enrichment:lookup", recorder.request_ctx[0..recorder.request_ctx_len]);
}

test "unavailable read safety barrier fails closed" {
    try std.testing.expectError(
        error.ReadSafetyBarrierUnavailable,
        unavailableReadSafetyBarrier().waitReadSafe(91, "read-before-runtime-wiring"),
    );
}

test "enrichment ReadIndex requester is initiation only" {
    const Recorder = struct {
        calls: usize = 0,
        context: [64]u8 = undefined,
        context_len: usize = 0,

        fn requester(self: *@This()) ReadIndexRequester {
            return .{ .ptr = self, .vtable = &.{ .request_read_index = requestReadIndex } };
        }

        fn requestReadIndex(ptr: *anyopaque, _: u64, context: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            @memcpy(self.context[0..context.len], context);
            self.context_len = context.len;
        }
    };

    var recorder = Recorder{};
    const requests = EnrichmentReadIndexRequester.init(recorder.requester());
    try requests.requestSearch(7, .read_index);
    try std.testing.expectEqual(@as(usize, 1), recorder.calls);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.context[0..recorder.context_len]);
    try requests.requestLookup(7, .stale);
    try std.testing.expectEqual(@as(usize, 1), recorder.calls);
}

test "applied read tracker completes only after matching ReadState and applied index" {
    var tracker = AppliedReadTracker.init(std.testing.allocator, 1);
    defer tracker.deinit();

    var first_context: [96]u8 = undefined;
    const first = try tracker.register(7001, &first_context);
    try std.testing.expect(std.mem.startsWith(u8, first.request_ctx, AppliedReadTracker.context_prefix));
    try std.testing.expectEqual(@as(usize, 1), tracker.pendingCount());

    try tracker.noteApplied(7001, 7);
    tracker.observeReadStates(7002, &.{.{
        .index = 7,
        .request_ctx = @constCast(first.request_ctx),
    }});
    try std.testing.expect(!tracker.takeCompleted(first.token));
    tracker.observeReadStates(7001, &.{.{
        .index = 7,
        .request_ctx = @constCast("unrelated-read-context"),
    }});
    try std.testing.expect(!tracker.takeCompleted(first.token));
    var removed_context_buffer: [96]u8 = undefined;
    const removed_context = try std.fmt.bufPrint(
        &removed_context_buffer,
        "lookup:read_index:vopr-read-v1:{x}",
        .{first.token.request_id},
    );
    tracker.observeReadStates(7001, &.{.{
        .index = 7,
        .request_ctx = @constCast(removed_context),
    }});
    try std.testing.expect(!tracker.takeCompleted(first.token));
    try tracker.observer().onReadStates(7001, &.{.{
        .index = 7,
        .request_ctx = @constCast(first.request_ctx),
    }});
    try std.testing.expect(tracker.takeCompleted(first.token));
    try std.testing.expect(!tracker.takeCompleted(first.token));

    var second_context: [96]u8 = undefined;
    const second = try tracker.register(7001, &second_context);
    tracker.observeReadStates(7001, &.{.{
        .index = 9,
        .request_ctx = @constCast(second.request_ctx),
    }});
    try std.testing.expect(!tracker.takeCompleted(second.token));
    try tracker.noteApplied(7001, 8);
    try std.testing.expect(!tracker.takeCompleted(second.token));
    try tracker.noteApplied(7001, 9);
    try std.testing.expect(tracker.takeCompleted(second.token));
}

test "applied read tracker retransmissions retain the first quorum proof" {
    var tracker = AppliedReadTracker.init(std.testing.allocator, 7);
    defer tracker.deinit();
    var context: [96]u8 = undefined;
    const read = try tracker.register(7001, &context);
    try std.testing.expect(tracker.needsReadIndex(read.token));
    tracker.observeReadStates(7001, &.{.{ .index = 9, .request_ctx = @constCast(read.request_ctx) }});
    try std.testing.expect(!tracker.needsReadIndex(read.token));
    try std.testing.expect(!tracker.takeCompleted(read.token));
    tracker.observeReadStates(7001, &.{.{ .index = 20, .request_ctx = @constCast(read.request_ctx) }});
    try tracker.noteApplied(7001, 9);
    tracker.observeReadStates(7001, &.{.{ .index = 30, .request_ctx = @constCast(read.request_ctx) }});
    try std.testing.expect(tracker.takeCompleted(read.token));
    try std.testing.expect(!tracker.needsReadIndex(read.token));
    const retired = try tracker.register(7001, &context);
    tracker.retireGroup(7001);
    try std.testing.expect(!tracker.needsReadIndex(retired.token));
}

test "applied read tracker rejects a delayed response from before restart" {
    var old = AppliedReadTracker.init(std.testing.allocator, 17);
    var old_buffer: [96]u8 = undefined;
    const old_request = try old.register(7, &old_buffer);
    old.deinit();

    var restarted = AppliedReadTracker.init(std.testing.allocator, 18);
    defer restarted.deinit();
    var new_buffer: [96]u8 = undefined;
    const new_request = try restarted.register(7, &new_buffer);
    try std.testing.expectEqual(old_request.token, new_request.token);
    try restarted.noteApplied(7, 10);
    restarted.observeReadStates(7, &.{.{ .index = 10, .request_ctx = @constCast(old_request.request_ctx) }});
    try std.testing.expect(!restarted.takeCompleted(new_request.token));
    restarted.observeReadStates(7, &.{.{ .index = 10, .request_ctx = @constCast(new_request.request_ctx) }});
    try std.testing.expect(restarted.takeCompleted(new_request.token));
}

test "applied read tracker cancellation retirement and context errors release ownership" {
    var tracker = AppliedReadTracker.init(std.testing.allocator, 1);
    defer tracker.deinit();

    var canceled_context: [96]u8 = undefined;
    const canceled = try tracker.register(91, &canceled_context);
    tracker.cancel(canceled.token);
    try std.testing.expectEqual(@as(usize, 0), tracker.pendingCount());

    var retired_context: [96]u8 = undefined;
    _ = try tracker.register(92, &retired_context);
    tracker.retireGroup(92);
    try std.testing.expectEqual(@as(usize, 0), tracker.pendingCount());

    var too_short: [1]u8 = undefined;
    try std.testing.expectError(
        error.ReadIndexContextTooLong,
        tracker.register(93, &too_short),
    );
    try std.testing.expectEqual(@as(usize, 0), tracker.pendingCount());
}

test "applied read tracker never reuses identities after counter exhaustion" {
    var tracker = AppliedReadTracker.init(std.testing.allocator, 1);
    defer tracker.deinit();
    tracker.next_request_id = std.math.maxInt(u64);
    var buffer: [96]u8 = undefined;
    const last = try tracker.register(1, &buffer);
    tracker.cancel(last.token);
    try std.testing.expectError(error.AppliedReadIdentityExhausted, tracker.register(1, &buffer));
    try std.testing.expectError(error.AppliedReadIdentityExhausted, tracker.register(1, &buffer));
    try std.testing.expectEqual(@as(usize, 0), tracker.pendingCount());
}

test "enrichment read gate rejects exhausted budgets before quorum admission" {
    const Recorder = struct {
        calls: usize = 0,
        fn wait(ptr: *anyopaque, _: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
        }
    };
    var recorder: Recorder = .{};
    const gate = EnrichmentReadGate.init(.{ .ptr = &recorder, .vtable = &.{ .wait_read_safe = Recorder.wait } });
    try std.testing.expectError(error.Timeout, gate.prepareLookup(7, "key", .{ .execution_deadline_ns = 0 }, .read_index));
    try std.testing.expectError(error.Timeout, gate.prepareSearch(7, .{ .execution_deadline_ns = 0 }, .read_index));
    try std.testing.expectError(error.Timeout, gate.prepareScan(7, "a", "z", .{ .execution_deadline_ns = 0 }, .read_index));
    var canceled = std.atomic.Value(bool).init(true);
    const token = db_types.CancellationToken.fromAtomic(&canceled);
    try std.testing.expectError(error.Canceled, gate.prepareLookup(7, "key", .{ .cancellation = token }, .read_index));
    try std.testing.expectError(error.Canceled, gate.prepareSearch(7, .{ .cancellation = token }, .read_index));
    try std.testing.expectError(error.Canceled, gate.prepareScan(7, "a", "z", .{ .cancellation = token }, .read_index));
    try std.testing.expectEqual(@as(usize, 0), recorder.calls);
    // Stale reads still do not acquire quorum authority.
    try gate.prepareLookup(7, "key", .{}, .stale);
    try std.testing.expectEqual(@as(usize, 0), recorder.calls);
}

test "enrichment read gate forwards relative budgets and cancellation to quorum owner" {
    const Recorder = struct {
        calls: usize = 0,
        signal: *std.atomic.Value(bool),
        fn legacy(_: *anyopaque, _: u64, _: []const u8) !void {
            return error.LegacyBarrierUsed;
        }
        fn controlled(ptr: *anyopaque, group: u64, _: []const u8, controls: ReadSafetyBarrier.Controls) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 7), group);
            try std.testing.expectEqual(@as(?u32, 1251), controls.timeout_ms);
            self.calls += 1;
            // Changing the borrowed source must be visible to the owner.
            self.signal.store(true, .release);
            try std.testing.expect(controls.cancellation.isCancelled());
        }
    };
    const Clock = struct {
        fn now(_: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            return .{ .nanoseconds = 9_000_000_000_000_000_000 };
        }
    };
    var io = std.testing.io;
    var vtable = io.vtable.*;
    vtable.now = Clock.now;
    io.vtable = &vtable;
    var canceled = std.atomic.Value(bool).init(false);
    var recorder = Recorder{ .signal = &canceled };
    const gate = EnrichmentReadGate.init(.{ .ptr = &recorder, .vtable = &.{ .wait_read_safe = Recorder.legacy, .wait_read_safe_controlled = Recorder.controlled } });
    try std.testing.expectError(error.Canceled, gate.prepareLookup(7, "key", .{
        .execution_deadline_ns = 9_000_000_001_250_000_001,
        .execution_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io),
        .cancellation = db_types.CancellationToken.fromAtomic(&canceled),
    }, .read_index));
    try std.testing.expectEqual(@as(usize, 1), recorder.calls);
}
