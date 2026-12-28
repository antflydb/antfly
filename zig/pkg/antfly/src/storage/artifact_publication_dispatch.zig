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

//! Bounded, non-reentrant handoff of immutable producer proposals. Admission
//! is pending, never publication success. Durable producer work/receipts own
//! recovery; this queue borrows no DB, cache lease, or worker pointer.
const std = @import("std");
pub const Namespace = [24]u8;
const abi = @import("kernel_owner_abi");
pub const Receipt = abi.ArtifactDispatchReceipt;
pub const WorkToken = abi.ArtifactWorkToken;
pub const Cancellation = @import("antfly_cancellation").CancellationToken;

pub const Port = struct {
    ptr: *anyopaque,
    enqueue_fn: *const fn (*anyopaque, u64, Namespace, []const u8) anyerror!void,
    enqueue_tracked_fn: ?*const fn (*anyopaque, u64, Namespace, []const u8, *Receipt) anyerror!void = null,
    /// Borrowed for synchronous discovery only. Never retain the owner
    /// signal in an enqueued proposal or its receipt.
    acquire_work_fn: ?*const fn (*anyopaque, u64, Cancellation) anyerror!?WorkToken = null,
    enqueue_owned_fn: ?*const fn (*anyopaque, u64, Namespace, []const u8, WorkToken, *Receipt) anyerror!void = null,
    applied_fn: ?*const fn (*anyopaque, u64, *Receipt.Applied) void = null,

    pub fn acquireWork(self: Port, group: u64, cancellation: Cancellation) !?WorkToken {
        const capture = self.acquire_work_fn orelse return error.ArtifactPublicationPending;
        try cancellation.check();
        const token = try capture(self.ptr, group, cancellation);
        // Discovery can finish concurrently with owner teardown.
        try cancellation.check();
        return token;
    }

    pub fn enqueue(self: Port, group_id: u64, namespace: Namespace, command: []const u8) !void {
        try self.enqueue_fn(self.ptr, group_id, namespace, command);
    }
};
pub const Queue = struct {
    const capacity = 8;
    pub const Class = enum { producer, control };
    const Attempt = struct {
        alloc: std.mem.Allocator,
        refs: std.atomic.Value(usize) = .init(1),
        state: std.atomic.Value(u8) = .init(@backingInt(Receipt.State.active)),
        index: u64 = 0,
        term: u64 = 0,

        fn receipt(self: *Attempt) Receipt {
            _ = self.refs.fetchAdd(1, .monotonic);
            return .{ .ctx = self, .observe_fn = observeState, .release_fn = releaseReceipt };
        }
        fn observeState(raw: ?*anyopaque, out: *Receipt.Observation) callconv(.c) void {
            const self: *Attempt = @ptrCast(@alignCast(raw.?));
            const state: Receipt.State = @fromBackingInt(@intCast(self.state.load(.acquire)));
            out.* = if (state == .active) .{} else .{ .state = state, .index = self.index, .term = self.term };
        }
        fn releaseReceipt(raw: ?*anyopaque) callconv(.c) void {
            const self: *Attempt = @ptrCast(@alignCast(raw.?));
            if (self.refs.fetchSub(1, .acq_rel) == 1) self.alloc.destroy(self);
        }
    };
    const Slot = struct {
        work: ?WorkToken = null,
        attempt: ?*Attempt = null,
        occupied: bool = false,
        group_id: u64 = 0,
        digest: [32]u8 = @splat(0),
        class: Class = .producer,
        namespace: Namespace = @splat(0),
        inventory_page: bool = false,
        reserved: bool = false,
        document_control: bool = false,
        generation: ?[32]u8 = null,
        starting: bool = false,
        successor: ?*anyopaque = null,
    };
    mutex: std.Io.Mutex = .init,
    slots: [capacity]Slot = @splat(.{}),
    bytes: usize = 0,
    producer_bytes: usize = 0,
    jobs: usize = 0,
    max_bytes: usize = @import("antfly_local_sources").storage_db_artifact_publication_transport_codec.max_encoded_bytes + 16 * 1024 * 1024,
    /// Baseline/activation controls must progress while large authored outputs
    /// occupy the producer lane. These reservations are admission headroom,
    /// not additional memory beyond max_bytes.
    control_slots: usize = 2,
    control_bytes: usize = 16 * 1024 * 1024,
    pub const Job = struct { alloc: std.mem.Allocator, group_id: u64, namespace: Namespace, command: []u8, slot: usize };

    /// Null means the proposal (or an earlier inventory page for this owner) is
    /// already queued. It never certifies a committed result.
    pub fn reserve(self: *Queue, io: std.Io, alloc: std.mem.Allocator, group_id: u64, namespace: Namespace, command: []const u8) !?*Job {
        return self.reserveClass(io, alloc, group_id, namespace, command, .producer);
    }

    pub fn reserveClass(self: *Queue, io: std.Io, alloc: std.mem.Allocator, group_id: u64, namespace: Namespace, command: []const u8, class: Class) !?*Job {
        return self.reserveTracked(io, alloc, group_id, namespace, command, class, null);
    }

    pub fn reserveTracked(self: *Queue, io: std.Io, alloc: std.mem.Allocator, group_id: u64, namespace: Namespace, command: []const u8, class: Class, out: ?*Receipt) !?*Job {
        return self.reserveForWork(io, alloc, group_id, namespace, command, class, null, out);
    }

    /// Receipts describe a specific attempt. Identical output under a new
    /// assignment must pass its own fence, even if the old job is still queued.
    pub fn reserveForWork(self: *Queue, io: std.Io, alloc: std.mem.Allocator, group_id: u64, namespace: Namespace, command: []const u8, class: Class, work: ?WorkToken, out: ?*Receipt) !?*Job {
        if (group_id == 0 or std.mem.allEqual(u8, &namespace, 0) or command.len == 0) return error.InvalidBatchRequest;
        const reserved = class == .control and self.control_slots != 0 and command.len <= self.control_bytes / self.control_slots;
        const codec = @import("antfly_local_sources").storage_db_artifact_publication_transport_codec;
        const inventory_page = class == .control and codec.inventoryPageHint(command);
        const document_control = reserved and codec.documentControlAdmissionHint(command);
        const generation = if (class == .producer) codec.generationAdmissionHint(command) else null;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update(&namespace);
        hash.update(command);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        var observed: Receipt = .{};
        errdefer observed.release();
        self.mutex.lockUncancelable(io);
        const slot = blk: {
            defer self.mutex.unlock(io);
            var free: ?usize = null;
            var producer_jobs: usize = 0;
            var has_document = document_control;
            var has_owner_control = reserved and !document_control;
            for (self.slots, 0..) |entry, i| {
                if (entry.occupied and entry.group_id == group_id and std.meta.eql(entry.work, work)) {
                    if (std.mem.eql(u8, &entry.digest, &digest)) {
                        if (out) |receipt| receipt.* = try self.observe(alloc, i);
                        return null;
                    }
                    // The untracked sweep reads the applied cursor again on
                    // every pass. A tracked caller needs the exact digest.
                    if (out == null and inventory_page and entry.inventory_page and std.mem.eql(u8, &entry.namespace, &namespace)) return null;
                    // A duplicate can observe a reservation while the first
                    // caller is still copying its page. Never let a subsequent
                    // page overtake a task that cannot yet own a successor.
                    if (entry.starting and std.meta.eql(generation, entry.generation) and std.mem.eql(u8, &entry.namespace, &namespace))
                        return error.ResourceLimitExceeded;
                }
                if (!entry.occupied) {
                    if (free == null) free = i;
                } else if (!entry.reserved) {
                    producer_jobs += 1;
                } else if (entry.document_control) {
                    has_document = true;
                } else {
                    has_owner_control = true;
                }
            }
            const index = free orelse return error.ResourceLimitExceeded;
            // A sweep can fill every small-control slot with completions
            // while later documents still need generated results or a shard
            // baseline. Count the incoming job too, so either can use the
            // last slot when the other is present. The existing cap on
            // producer jobs still admits document work under producer load.
            if (has_document and self.control_slots >= 2) {
                const need_producer = reserved and producer_jobs == 0;
                const keep_free = @as(usize, @intFromBool(need_producer)) + @as(usize, @intFromBool(!has_owner_control));
                if (capacity - self.jobs <= keep_free) return error.ResourceLimitExceeded;
            }
            if (command.len > self.max_bytes -| self.bytes) return error.ResourceLimitExceeded;
            if (!reserved) {
                if (producer_jobs >= capacity -| self.control_slots) return error.ResourceLimitExceeded;
                // A deliberately smaller test/deployment cap may disable
                // byte headroom explicitly; never silently overcommit it.
                if (command.len > (self.max_bytes -| self.control_bytes) -| self.producer_bytes) return error.ResourceLimitExceeded;
            }
            // Large control identities borrow shared capacity; the reservation
            // remains available to ordinary small control messages.
            self.slots[index] = .{
                .occupied = true,
                .group_id = group_id,
                .work = work,
                .digest = digest,
                .class = class,
                .namespace = namespace,
                .inventory_page = inventory_page,
                .reserved = reserved,
                .document_control = document_control,
                .generation = generation,
                .starting = generation != null,
            };
            if (out != null) observed = self.observe(alloc, index) catch |err| {
                self.slots[index] = .{};
                return err;
            };
            self.bytes += command.len;
            if (!reserved) self.producer_bytes += command.len;
            self.jobs += 1;
            break :blk index;
        };
        errdefer if (self.releaseSlot(io, slot, command.len, .{ .state = .abandoned }) != null) unreachable;
        const job = try alloc.create(Job);
        errdefer alloc.destroy(job);
        job.* = .{ .alloc = alloc, .group_id = group_id, .namespace = namespace, .command = try alloc.dupe(u8, command), .slot = slot };
        if (out) |receipt| receipt.* = observed;
        return job;
    }
    // Called under the queue mutex. Even a duplicate of an originally
    // untracked admission can observe the same live owner's outcome.
    fn observe(self: *Queue, alloc: std.mem.Allocator, index: usize) !Receipt {
        const entry = &self.slots[index];
        if (entry.attempt == null) {
            const attempt = try alloc.create(Attempt);
            attempt.* = .{ .alloc = alloc };
            entry.attempt = attempt;
        }
        return entry.attempt.?.receipt();
    }

    /// Link a fully owned task to the tail of its generation, if any.
    /// Slots bound the chain as well as its bytes. No execution worker
    /// waits for another and unrelated generations can run in parallel.
    /// The slot, not the running task, survives upload handoff.
    pub fn followGeneration(self: *Queue, io: std.Io, job: *Job, task: *anyopaque) bool {
        // Only the reservation owner can release this slot before linkage.
        const generation = self.slots[job.slot].generation orelse return false;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const slot = &self.slots[job.slot];
        std.debug.assert(slot.occupied and slot.starting);
        slot.starting = false;
        for (&self.slots) |*other| {
            if (other == slot or other.successor != null or other.group_id != slot.group_id) continue;
            const candidate = other.generation orelse continue;
            if (!std.mem.eql(u8, &candidate, &generation) or !std.meta.eql(other.work, slot.work) or
                !std.mem.eql(u8, &other.namespace, &slot.namespace)) continue;
            std.debug.assert(!other.starting);
            other.successor = task;
            return true;
        }
        return false;
    }

    fn releaseSlot(self: *Queue, io: std.Io, slot: usize, bytes: usize, outcome: Receipt.Observation) ?*anyopaque {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        std.debug.assert(self.slots[slot].occupied);
        if (!self.slots[slot].reserved) self.producer_bytes -= bytes;
        if (self.slots[slot].attempt) |attempt| {
            attempt.index = outcome.index;
            attempt.term = outcome.term;
            attempt.state.store(@backingInt(outcome.state), .release);
            Attempt.releaseReceipt(attempt);
        }
        const next = self.slots[slot].successor;
        self.slots[slot] = .{};
        self.bytes -= bytes;
        self.jobs -= 1;
        return next;
    }
    pub fn release(self: *Queue, io: std.Io, job: *Job) void {
        self.finish(io, job, .{ .state = .abandoned });
    }

    pub fn finish(self: *Queue, io: std.Io, job: *Job, outcome: Receipt.Observation) void {
        if (self.finishAndTakeNext(io, job, outcome) != null) unreachable;
    }

    /// Publish the exact attempt outcome before handing off its successor.
    /// The caller also drains successors on cancellation or submission failure.
    pub fn finishAndTakeNext(self: *Queue, io: std.Io, job: *Job, outcome: Receipt.Observation) ?*anyopaque {
        const slot = job.slot;
        const len = job.command.len;
        const alloc = job.alloc;
        alloc.free(job.command);
        alloc.destroy(job);
        return self.releaseSlot(io, slot, len, outcome);
    }
    pub fn deinit(self: *Queue) void {
        std.debug.assert(self.jobs == 0 and self.bytes == 0 and self.producer_bytes == 0);
    }
};

test "ordered artifact inventory publication queue owns bounded bytes and exact attempt dedup" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var queue: Queue = .{ .max_bytes = 8, .control_bytes = 0 };
    defer queue.deinit();
    var bytes: [4]u8 = "test".*;
    const first = (try queue.reserve(io, alloc, 2, @splat(1), &bytes)).?;
    try std.testing.expect((try queue.reserve(io, alloc, 2, @splat(1), &bytes)) == null);
    bytes[0] = 'b';
    try std.testing.expectEqualStrings("test", first.command);
    const second = (try queue.reserve(io, alloc, 2, @splat(1), &bytes)).?;
    try std.testing.expectError(error.ResourceLimitExceeded, queue.reserve(io, alloc, 3, @splat(1), &bytes));
    queue.release(io, first);
    queue.release(io, second);
    try std.testing.expectEqual(@as(usize, 0), queue.bytes);
}

test "ordered artifact inventory publication queue reports definite abandonment to deduplicated observers" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var queue: Queue = .{};
    defer queue.deinit();
    for ([_]Receipt.Observation{
        .{ .state = .abandoned },
        .{ .state = .ordered, .index = 19, .term = 3 },
        .{ .state = .upload, .index = 23, .term = 4 },
    }) |outcome| {
        var first: Receipt = .{};
        defer first.release();
        const job = (try queue.reserveTracked(io, a, 9, @splat(1), "command", .producer, &first)).?;
        var duplicate: Receipt = .{};
        defer duplicate.release();
        try std.testing.expect((try queue.reserveTracked(io, a, 9, @splat(1), "command", .producer, &duplicate)) == null);
        try std.testing.expectEqual(first.ctx, duplicate.ctx);
        try std.testing.expect(!first.abandoned());
        queue.finish(io, job, outcome);
        try std.testing.expectEqual(outcome, first.observe().?);
        try std.testing.expectEqual(outcome, duplicate.observe().?);
    }
}

test "publication queue keeps same-command receipts separate across assignment decisions" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var queue: Queue = .{};
    defer queue.deinit();
    const before: WorkToken = @splat(1);
    var after = before;
    after[after.len - 1] ^= 1;
    var old: Receipt = .{};
    defer old.release();
    var fresh: Receipt = .{};
    defer fresh.release();
    var retry: Receipt = .{};
    defer retry.release();
    const stale_job = (try queue.reserveForWork(io, a, 9, @splat(1), "same", .producer, before, &old)).?;
    const fresh_job = (try queue.reserveForWork(io, a, 9, @splat(1), "same", .producer, after, &fresh)).?;
    try std.testing.expect((try queue.reserveForWork(io, a, 9, @splat(1), "same", .producer, after, &retry)) == null);
    try std.testing.expectEqual(fresh.ctx, retry.ctx);
    try std.testing.expect(old.ctx != fresh.ctx);
    const unowned = (try queue.reserve(io, a, 9, @splat(1), "same")).?;
    defer queue.release(io, unowned);
    try std.testing.expectEqual(@as(usize, 3), queue.jobs);
    queue.finish(io, fresh_job, .{ .state = .ordered, .term = 4, .index = 57 });
    try std.testing.expectEqual(.active, old.observe().?.state);
    queue.release(io, stale_job);
    try std.testing.expect(old.abandoned());
    try std.testing.expectEqual(.ordered, retry.observe().?.state);
    try std.testing.expectEqual(@as(u64, 57), fresh.observe().?.index);
}

test "ordered artifact inventory publication queue reserves control slots under producer saturation" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var queue: Queue = .{};
    defer queue.deinit();
    var jobs: [8]*Queue.Job = undefined;
    var count: usize = 0;
    defer for (jobs[0..count]) |job| queue.release(io, job);
    for (0..6) |i| {
        jobs[count] = (try queue.reserve(io, alloc, i + 1, @splat(1), "producer")).?;
        count += 1;
    }
    try std.testing.expectError(error.ResourceLimitExceeded, queue.reserve(io, alloc, 7, @splat(1), "producer"));
    // A duplicate must remain a no-op even when its lane is saturated.
    try std.testing.expect((try queue.reserve(io, alloc, 1, @splat(1), "producer")) == null);
    for (0..2) |i| {
        jobs[count] = (try queue.reserveClass(io, alloc, i + 7, @splat(1), "baseline", .control)).?;
        count += 1;
    }
    try std.testing.expectError(error.ResourceLimitExceeded, queue.reserveClass(io, alloc, 9, @splat(1), "baseline", .control));
}

test "ordered artifact inventory publication queue byte headroom survives release and allocation failures" {
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const io = std.testing.io;
            var queue: Queue = .{ .max_bytes = 100, .control_bytes = 20 };
            defer queue.deinit();
            const first = (try queue.reserve(io, alloc, 1, @splat(1), &@as([80]u8, @splat(1)))).?;
            defer queue.release(io, first);
            try std.testing.expectError(error.ResourceLimitExceeded, queue.reserve(io, alloc, 2, @splat(1), "x"));
            {
                const control = (try queue.reserveClass(io, alloc, 2, @splat(1), &@as([10]u8, @splat(2)), .control)).?;
                defer queue.release(io, control);
                const second = (try queue.reserveClass(io, alloc, 3, @splat(1), &@as([10]u8, @splat(3)), .control)).?;
                defer queue.release(io, second);
                try std.testing.expectEqual(@as(usize, 100), queue.bytes);
            }
            try std.testing.expectEqual(@as(usize, 80), queue.producer_bytes);
            try std.testing.expectEqual(@as(usize, 80), queue.bytes);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "privacy large control identities borrow shared queue capacity without exceeding its cap" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var queue: Queue = .{ .max_bytes = 100, .control_bytes = 20 };
    defer queue.deinit();
    const large = (try queue.reserveClass(io, a, 1, @splat(1), &@as([60]u8, @splat(1)), .control)).?;
    defer queue.release(io, large);
    try std.testing.expectError(error.ResourceLimitExceeded, queue.reserve(io, a, 2, @splat(2), &@as([41]u8, @splat(2))));
    const small = (try queue.reserveClass(io, a, 3, @splat(3), &@as([20]u8, @splat(3)), .control)).?;
    defer queue.release(io, small);
    try std.testing.expectEqual(@as(usize, 80), queue.bytes);
}

test "ordered artifact inventory publication queue coalesces untracked validation pages until apply" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const codec = @import("antfly_local_sources").storage_db_artifact_publication_transport_codec;
    const publication = @import("antfly_local_sources").storage_db_artifact_publication;
    var command: publication.Command = .{
        .mode = .validate_inputs,
        .namespace = @splat(1),
        .authority_epoch = 2,
        .catalog_digest = @splat(3),
        .producer_name = "",
        .producer_generation = 0,
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
        .validation = .{ .mutation_epoch = 9, .expected_cursor = "a", .next_cursor = "b", .at_end = false, .repair_documents = &.{} },
    };
    command.publication_digest = command.digest();
    const first = try codec.encodeAlloc(a, command);
    defer a.free(first);
    // Two time-bounded sweeps can choose different ends for the same page.
    command.validation.?.next_cursor = "c";
    command.publication_digest = command.digest();
    const second = try codec.encodeAlloc(a, command);
    defer a.free(second);
    try std.testing.expect(!std.mem.eql(u8, first, second));
    var queue: Queue = .{};
    defer queue.deinit();
    const job = (try queue.reserveClass(io, a, 1, command.namespace, first, .control)).?;
    try std.testing.expect((try queue.reserveClass(io, a, 1, command.namespace, second, .control)) == null);
    try std.testing.expectEqual(@as(usize, 1), queue.jobs);
    const other = (try queue.reserveClass(io, a, 2, command.namespace, second, .control)).?;
    defer queue.release(io, other);
    var receipt: Receipt = .{};
    defer receipt.release();
    const tracked = (try queue.reserveTracked(io, a, 1, command.namespace, second, .control, &receipt)).?;
    queue.finish(io, tracked, .{ .state = .ordered, .term = 4, .index = 5 });
    try std.testing.expectEqual(@as(u64, 5), receipt.observe().?.index);
    queue.release(io, job);
    const retry = (try queue.reserveClass(io, a, 1, command.namespace, second, .control)).?;
    defer queue.release(io, retry);
}

test "privacy publication queue coalesces changing baseline watermarks until apply" {
    const a = std.testing.allocator;
    const codec = @import("antfly_local_sources").storage_db_artifact_publication_transport_codec;
    const publication = @import("antfly_local_sources").storage_db_artifact_publication;
    var command: publication.Command = .{ .mode = .baseline, .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = @splat(2), .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0), .baseline = .{ .observed_term = 1, .observed_index = 1, .expected_cursor = "", .next_cursor = "b", .upper_bound = "c", .row_keys = &.{}, .at_end = false } };
    command.publication_digest = command.digest();
    const first = try codec.encodeAlloc(a, command);
    defer a.free(first);
    command.baseline.?.observed_index = 2;
    command.publication_digest = command.digest();
    const second = try codec.encodeAlloc(a, command);
    defer a.free(second);
    var queue: Queue = .{};
    const job = (try queue.reserveClass(std.testing.io, a, 1, command.namespace, first, .control)).?;
    try std.testing.expect((try queue.reserveClass(std.testing.io, a, 1, command.namespace, second, .control)) == null);
    try std.testing.expectEqual(@as(usize, 1), queue.jobs);
    queue.release(std.testing.io, job);
    const retry = (try queue.reserveClass(std.testing.io, a, 1, command.namespace, second, .control)).?;
    defer queue.release(std.testing.io, retry);
}

test "privacy publication queue preserves producer and owner progress during a document sweep" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const codec = @import("antfly_local_sources").storage_db_artifact_publication_transport_codec;
    const publication = @import("antfly_local_sources").storage_db_artifact_publication;
    const namespace: Namespace = @splat(1);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    var controls: [7][]const u8 = undefined;
    for (&controls, [_][]const u8{ "a", "b", "c", "d", "e", "a", "f" }, 0..) |*bytes, key, i| {
        var command: publication.Command = .{
            .mode = .complete_streams,
            .namespace = namespace,
            .authority_epoch = 2,
            .catalog_digest = @splat(3),
            .producer_name = "",
            .producer_generation = 0,
            .sources = &.{},
            .mutations = &.{},
            .publication_digest = @splat(0),
            .completion = .{ .document_key = key, .visits = 3, .bytes = 4096, .before = @splat(4), .after = @splat(5) },
        };
        // Reconciliation and completion on the same document are distinct.
        if (i == 5) {
            command.mode = .reconcile_units;
            command.producer_kind = .enrichment;
            command.producer_name = "child";
            command.producer_artifact_name = "child";
            command.producer_generation = 2;
            command.completion = null;
            command.census = .{ .document_key = key, .chunk_name = "child", .before = @splat(4), .after = @splat(5) };
        }
        command.publication_digest = command.digest();
        bytes.* = try codec.encodeAlloc(alloc, command);
    }
    var validation: publication.Command = .{
        .mode = .validate_inputs,
        .namespace = namespace,
        .authority_epoch = 2,
        .catalog_digest = @splat(3),
        .producer_name = "",
        .producer_generation = 0,
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
        .validation = .{ .mutation_epoch = 9, .expected_cursor = "", .next_cursor = "a", .at_end = false, .repair_documents = &.{} },
    };
    validation.publication_digest = validation.digest();
    const owner = try codec.encodeAlloc(alloc, validation);
    validation.validation.?.next_cursor = "b";
    validation.publication_digest = validation.digest();
    const newer = try codec.encodeAlloc(alloc, validation);

    for ([_]bool{ true, false }) |producer_first| {
        var queue: Queue = .{};
        defer queue.deinit();
        var jobs: [8]?*Queue.Job = @splat(null);
        defer for (jobs) |entry| if (entry) |job| queue.release(io, job);
        for (controls[0..6], 0..) |bytes, i| jobs[i] = (try queue.reserveClass(io, a, 1, namespace, bytes, .control)).?;
        try std.testing.expectError(error.ResourceLimitExceeded, queue.reserveClass(io, a, 1, namespace, controls[6], .control));
        try std.testing.expectError(error.ResourceLimitExceeded, queue.reserveClass(io, a, 2, namespace, controls[0], .control));
        if (producer_first) {
            jobs[6] = (try queue.reserve(io, a, 1, namespace, "producer")).?;
            try std.testing.expectError(error.ResourceLimitExceeded, queue.reserve(io, a, 2, namespace, "producer"));
            jobs[7] = (try queue.reserveClass(io, a, 1, namespace, owner, .control)).?;
        } else {
            jobs[6] = (try queue.reserveClass(io, a, 1, namespace, owner, .control)).?;
            try std.testing.expectError(error.ResourceLimitExceeded, queue.reserveClass(io, a, 1, namespace, newer, .control));
            jobs[7] = (try queue.reserve(io, a, 1, namespace, "producer")).?;
        }
        try std.testing.expectEqual(@as(usize, 8), queue.jobs);
        var duplicate: Receipt = .{};
        defer duplicate.release();
        try std.testing.expect((try queue.reserveTracked(io, a, 1, namespace, controls[0], .control, &duplicate)) == null);
        try std.testing.expectEqual(.active, duplicate.observe().?.state);
        queue.finish(io, jobs[0].?, .{ .state = .ordered, .term = 3, .index = 7 });
        jobs[0] = null;
        try std.testing.expectEqual(@as(u64, 7), duplicate.observe().?.index);
        jobs[0] = (try queue.reserveClass(io, a, 1, namespace, controls[6], .control)).?;
    }

    // Six producers cannot consume either control reservation. One document
    // and one owner control must still make progress, in either arrival order.
    for ([_]bool{ true, false }) |document_first| {
        var queue: Queue = .{};
        defer queue.deinit();
        var jobs: [8]?*Queue.Job = @splat(null);
        defer for (jobs) |entry| if (entry) |job| queue.release(io, job);
        for (0..6) |i| jobs[i] = (try queue.reserve(io, a, i + 1, namespace, "producer")).?;
        jobs[6] = (try queue.reserveClass(io, a, 1, namespace, if (document_first) controls[0] else owner, .control)).?;
        jobs[7] = (try queue.reserveClass(io, a, 1, namespace, if (document_first) owner else controls[0], .control)).?;
        try std.testing.expectEqual(@as(usize, 8), queue.jobs);
    }
}

test "privacy large controls preserve small control slots under saturation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var queue: Queue = .{ .max_bytes = 100, .control_bytes = 2 };
    defer queue.deinit();
    var jobs: [8]*Queue.Job = undefined;
    var count: usize = 0;
    defer for (jobs[0..count]) |job| queue.release(io, job);
    for (0..6) |i| {
        jobs[count] = (try queue.reserveClass(io, a, i + 1, @splat(1), "large", .control)).?;
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 30), queue.producer_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, queue.reserveClass(io, a, 7, @splat(1), "large", .control));
    for (0..2) |i| {
        jobs[count] = (try queue.reserveClass(io, a, i + 7, @splat(1), "s", .control)).?;
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 32), queue.bytes);
    try std.testing.expectEqual(@as(usize, 30), queue.producer_bytes);
}

test "privacy artifact work rejects a token returned during owner teardown" {
    const Capture = struct {
        fn acquire(ptr: *anyopaque, _: u64, cancellation: Cancellation) !?WorkToken {
            const paused: *std.atomic.Value(bool) = @ptrCast(@alignCast(ptr));
            try std.testing.expect(!paused.load(.acquire));
            paused.store(true, .release);
            try std.testing.expect(cancellation.isCancelled());
            return @as(WorkToken, @splat(42));
        }
    };
    var paused = std.atomic.Value(bool).init(false);
    const port: Port = .{ .ptr = &paused, .enqueue_fn = undefined, .acquire_work_fn = Capture.acquire };
    try std.testing.expectError(error.Canceled, port.acquireWork(7, .fromAtomic(&paused)));
    try std.testing.expectError(error.Canceled, port.acquireWork(7, .fromAtomic(&paused)));
}
