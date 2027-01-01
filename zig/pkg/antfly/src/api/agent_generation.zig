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

//! One delivery record per agent request. All model rounds, retries and
//! fallback providers share it, including concurrent research workers.
const std = @import("std");
const httpx = @import("httpx");
const local = @import("antfly_local_sources");
const generating = local.generating_mod;
const RequestContext = local.inference_managed_embedder.RequestContext;
const RequestAdmission = local.common_request_admission.RequestAdmission;
const Queue = local.storage_resource_manager.DenseWorkAdmission.Queue;
const limits = @import("antfly_runtime_fs").threaded_io_limits;

pool: *Pool,
submitted: std.atomic.Value(bool) = .init(false),

/// Owned by one API server. Admit the default foreground query budget in
/// two waves. Waiters sleep on the caller, never on the transport executor.
pub const Pool = struct {
    pub const concurrency = 16;
    pub const max_waiters = 16;
    // Reserve the full HTTP/1 request/connect/socket task graph, plus a
    // spare worker per call for the handoff between completed tasks.
    const network_workers = concurrency * (limits.request_forward_workers_per_request + 1);
    alloc: std.mem.Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    network: ?std.Io.Threaded = null,
    researchers: ?std.Io.Threaded = null,
    closing: std.atomic.Value(bool) = .init(false),
    outstanding: RequestAdmission = .init(concurrency + max_waiters),
    active: Queue = .{ .capacity = concurrency },

    fn executor(self: *Pool, lane: *?std.Io.Threaded, workers: usize) *std.Io.Threaded {
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (lane.* == null) lane.* = std.Io.Threaded.init(self.alloc, .{
            .async_limit = .nothing,
            .concurrent_limit = .limited(workers),
        });
        return &lane.*.?;
    }

    /// Researchers synchronously await generation. They cannot share workers
    /// with either the transport they depend on or unrelated API requests.
    pub fn researchIo(self: *Pool) std.Io {
        return self.executor(&self.researchers, concurrency).io();
    }

    fn networkIo(self: *Pool) std.Io {
        return local.common_threaded_connect_io.io(self.executor(&self.network, network_workers));
    }

    pub fn full(self: *const Pool) bool {
        const stats = self.outstanding.stats();
        return stats.in_flight >= stats.capacity;
    }

    pub fn deinit(self: *Pool) void {
        self.active.assertIdle();
        std.debug.assert(self.outstanding.stats().in_flight == 0);
        if (self.researchers) |*lane| lane.deinit();
        if (self.network) |*lane| lane.deinit();
    }

    const Wait = struct {
        pool: *Pool,
        context: RequestContext,

        fn check(self: *const Wait) !void {
            if (self.pool.closing.load(.acquire)) return error.Cancelled;
            try self.context.io.checkCancel();
            try self.context.check();
        }

        fn cancelled(raw: *const anyopaque) bool {
            const self: *const Wait = @ptrCast(@alignCast(raw));
            self.check() catch return true;
            return false;
        }
    };

    const Lease = struct {
        ticket: RequestAdmission.Lease,
        slot: Queue.Lease,

        pub fn release(self: *Lease) void {
            self.slot.release();
            self.ticket.release();
        }
    };

    pub fn acquire(self: *Pool, context: RequestContext) !Lease {
        const wait = Wait{ .pool = self, .context = context };
        try wait.check();
        var ticket = self.outstanding.tryAcquireLease() orelse return error.ConcurrencyUnavailable;
        errdefer ticket.release();
        var slot = self.active.acquire(context.io, .{ .ptr = &wait, .is_cancelled = Wait.cancelled }) catch |err| {
            // The queue has a boolean cancellation hook. Preserve a deadline
            // expiry as a timeout so the handler can distinguish it from overload.
            try wait.check();
            return err;
        };
        errdefer slot.release();
        try wait.check();
        return .{ .ticket = ticket, .slot = slot };
    }
};

const Observer = struct {
    submitted: *std.atomic.Value(bool),
    parent: @FieldType(RequestContext, "submission"),

    fn beforeSend(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.submitted.store(true, .release);
        if (self.parent) |parent| parent.notify(parent.ptr);
    }
};

pub fn executeChain(
    self: *@This(),
    alloc: std.mem.Allocator,
    io: std.Io,
    chain: []const generating.ChainLink,
    options: generating.BackendFactory.Options,
    messages: []const generating.ChatMessage,
) !generating.GenerateResult {
    var effective = options;
    var context = options.request_context orelse options.execution.requestContext(io);
    var lease = self.pool.acquire(context) catch |err| return self.admissionError(err);
    defer lease.release();
    var client = httpx.Client.initWithConfig(alloc, self.pool.networkIo(), .{ .keep_alive = false });
    defer client.deinit();
    var observer = Observer{ .submitted = &self.submitted, .parent = context.submission };
    context.submission = .{ .ptr = &observer, .notify = Observer.beforeSend };
    effective.request_context = context;

    return generating.executeChainWithOptions(alloc, &client, chain, effective, messages) catch |err| return self.admissionError(err);
}

fn admissionError(self: *const @This(), err: anyerror) anyerror {
    // Never clear delivery evidence when the chain moves to another provider.
    if (err == error.ConcurrencyUnavailable and !self.submitted.load(.acquire))
        return error.GeneratorOutboundOverloaded;
    return err;
}

test "httpx agent generation queue returns permits on timeout cancellation and shutdown" {
    const time = @import("antfly_platform").time;
    const io = std.testing.io;
    var pool: Pool = .{ .alloc = std.testing.allocator, .active = .{ .capacity = 1 }, .outstanding = .init(2) };
    defer pool.deinit();
    const context: RequestContext = .{ .io = io, .deadline_ns = null };
    var blocker = try pool.acquire(context);
    defer blocker.release();
    try std.testing.expectError(error.Timeout, pool.acquire(.{
        .io = io,
        .deadline_ns = time.monotonicNs() + 20 * std.time.ns_per_ms,
    }));
    try std.testing.expectEqual(1, pool.outstanding.stats().in_flight);
    const Task = struct {
        fn run(gate: *Pool, ctx: RequestContext) anyerror!void {
            var lease = try gate.acquire(ctx);
            defer lease.release();
            return error.UnexpectedAdmission;
        }
    };
    for ([_]bool{ false, true }) |closing| {
        var cancelled = std.atomic.Value(bool).init(false);
        var ctx = context;
        ctx.cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&cancelled);
        const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
        ctx.deadline_ns = deadline;
        var waiter = try io.concurrent(Task.run, .{ &pool, ctx });
        defer waiter.cancel(io) catch {};
        while (pool.outstanding.stats().in_flight != 2) {
            if (time.monotonicNs() >= deadline) return error.WaiterDidNotStart;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        try std.testing.expectError(error.ConcurrencyUnavailable, pool.acquire(context));
        if (closing) pool.closing.store(true, .release) else cancelled.store(true, .release);
        try std.testing.expectError(error.Cancelled, waiter.await(io));
        try std.testing.expectEqual(1, pool.outstanding.stats().in_flight);
    }
    try std.testing.expectError(error.Cancelled, pool.acquire(context));
    try std.testing.expect(pool.network == null);
}
