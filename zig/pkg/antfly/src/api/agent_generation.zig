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

//! One delivery record per agent request or durable checkpoint. All rounds,
//! retries and fallback providers share it, including parallel researchers.
const std = @import("std");
const httpx = @import("httpx");
const local = @import("antfly_local_sources");
const generating = local.generating_mod;
const RequestContext = local.inference_managed_embedder.RequestContext;
const RequestAdmission = local.common_request_admission.RequestAdmission;
const Queue = local.storage_resource_manager.DenseWorkAdmission.Queue;
const limits = @import("antfly_runtime_fs").threaded_io_limits;
const platform = @import("antfly_platform");
const QueryAdmission = platform.resource_policy.QueryAdmission;

pool: *Pool,
// Borrowed together from the node at request or job admission. Personal
// credentials, explicit URLs and linked providers stay on their own routes.
inference_api_url: ?[]const u8,
inference_api_key: ?[]const u8,
submitted: std.atomic.Value(bool) = .init(false),

pub fn init(pool: *Pool, api_url: ?[]const u8, api_key: ?[]const u8) @This() {
    return .{ .pool = pool, .inference_api_url = api_url, .inference_api_key = api_key };
}

/// Owned by one API server. Waiters sleep on the caller, never on the
/// transport executor. Queue capacity does not allocate more workers.
pub const Pool = struct {
    const workers_per_call = limits.request_forward_workers_per_request + 1;
    alloc: std.mem.Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    network: ?std.Io.Threaded = null,
    researchers: ?std.Io.Threaded = null,
    closing: std.atomic.Value(bool) = .init(false),
    outstanding: RequestAdmission,
    active: Queue,

    pub fn init(alloc: std.mem.Allocator, policy: QueryAdmission) Pool {
        const cpu_count = if (policy.max_concurrent_generations == 0) platform.process_memory.cpuCapacity().parallelism() else 1;
        return initForCapacity(alloc, policy, cpu_count);
    }

    fn initForCapacity(alloc: std.mem.Allocator, policy: QueryAdmission, cpus: usize) Pool {
        // Model calls spend most of their time waiting on the provider.
        // Leave room for HTTP/1 connect tasks and completion handoffs.
        const concurrency: u32 = if (policy.max_concurrent_generations != 0)
            policy.max_concurrent_generations
        else
            @intCast(@min(@max(cpus, 1) *| 4, limits.service / workers_per_call));
        const queued = policy.max_queued_generations orelse @max(concurrency, policy.max_concurrent_requests -| concurrency);
        return .{
            .alloc = alloc,
            .active = .{ .capacity = concurrency },
            .outstanding = .init(@as(usize, concurrency) +| queued),
        };
    }

    fn executor(self: *Pool, lane: *?std.Io.Threaded, workers: usize) *std.Io.Threaded {
        platform.sync.lockYielding(&self.mutex);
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
        return self.executor(&self.researchers, self.active.capacity).io();
    }

    fn networkIo(self: *Pool) std.Io {
        const workers = @min(limits.service, self.active.capacity *| workers_per_call);
        return local.common_threaded_connect_io.io(self.executor(&self.network, workers));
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
        authorization: generating.ChainControl,
        failure: *?anyerror,

        fn check(self: *const Wait) !void {
            try self.authorization.check();
            if (self.pool.closing.load(.acquire)) return error.Cancelled;
            try self.context.io.checkCancel();
            try self.context.check();
        }

        fn cancelled(raw: *const anyopaque) bool {
            const self: *const Wait = @ptrCast(@alignCast(raw));
            // The caller polls outside the queue lock. Remember the exact
            // failure across the queue's boolean cancellation interface.
            self.check() catch |err| {
                self.failure.* = err;
                return true;
            };
            return false;
        }

        // Avoid waking every queued handler every 5 ms for multi-second
        // generation calls. Grants and native cancellation wake immediately.
        fn pollDelay(raw: *const anyopaque) std.Io.Duration {
            const self: *const Wait = @ptrCast(@alignCast(raw));
            const interval = 50 * std.time.ns_per_ms;
            const deadline = self.context.deadline_ns orelse return .fromNanoseconds(interval);
            return .fromNanoseconds(@min(interval, deadline -| platform.time.monotonicNs()));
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

    pub fn acquire(self: *Pool, context: RequestContext, authorization: generating.ChainControl) !Lease {
        var failure: ?anyerror = null;
        const wait = Wait{ .pool = self, .context = context, .authorization = authorization, .failure = &failure };
        try wait.check();
        var ticket = self.outstanding.tryAcquireLease() orelse {
            try wait.check();
            return error.ConcurrencyUnavailable;
        };
        errdefer ticket.release();
        var slot = self.active.acquire(context.io, .{
            .ptr = &wait,
            .is_cancelled = Wait.cancelled,
            .poll_delay = Wait.pollDelay,
        }) catch |err| {
            if (failure) |cause| return cause;
            // Native cancellation may have raced a change of authority.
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

/// A passage module bypasses the text chain, but it shares the generation
/// queue and the checkpoint's delivery record. The synchronous caller owns
/// the control and keeps this lease alive through the last transport attempt.
pub const ModuleCall = struct {
    pool: *Pool,
    lease: Pool.Lease,
    guard: local.common_provider_limits.GuardedAttempt,
    delivery: Observer,

    pub fn release(self: *ModuleCall) void {
        self.lease.release();
    }

    pub fn networkIo(self: *ModuleCall) std.Io {
        return self.pool.networkIo();
    }

    pub fn attemptObserver(self: *ModuleCall) httpx.AttemptObserver {
        var observer = self.guard.observer();
        observer.delivery = .{ .context = &self.delivery, .before_send = Observer.beforeSend };
        return observer;
    }

    fn revalidate(ptr: *anyopaque) !void {
        const control: *const generating.ChainControl = @ptrCast(@alignCast(ptr));
        try control.check();
    }
};

pub fn beginModule(self: *@This(), context: RequestContext, authorization: *const generating.ChainControl) !ModuleCall {
    const lease = self.pool.acquire(context, authorization.*) catch |err| return self.admissionError(err);
    return .{
        .pool = self.pool,
        .lease = lease,
        .guard = .{ .guard = .{ .ptr = @constCast(authorization), .check = ModuleCall.revalidate }, .quota = null },
        .delivery = .{ .submitted = &self.submitted, .parent = context.submission },
    };
}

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
    var lease = self.pool.acquire(context, options.authorization) catch |err| return self.admissionError(err);
    defer lease.release();
    var client = httpx.Client.initWithConfig(alloc, self.pool.networkIo(), .{ .keep_alive = false });
    defer client.deinit();
    var observer = Observer{ .submitted = &self.submitted, .parent = context.submission };
    context.submission = .{ .ptr = &observer, .notify = Observer.beforeSend };
    effective.request_context = context;
    effective.execution.default_endpoint = self.inference_api_url;
    effective.inference_api_key = self.inference_api_key;
    effective.execution.deadline_ns = context.deadline_ns;
    effective.execution.cancellation = context.cancellation orelse .none;

    return generating.executeChainWithOptions(alloc, &client, chain, effective, messages) catch |err| return self.admissionError(err);
}

fn admissionError(self: *const @This(), err: anyerror) anyerror {
    // Never clear delivery evidence when the chain moves to another provider.
    if (err == error.ConcurrencyUnavailable and !self.submitted.load(.acquire))
        return error.GeneratorOutboundOverloaded;
    return err;
}

test "httpx agent generation sizes active and queued work independently" {
    const a = std.testing.allocator;
    var automatic = Pool.initForCapacity(a, .{ .max_concurrent_requests = 512 }, 4);
    defer automatic.deinit();
    try std.testing.expectEqual(16, automatic.active.capacity);
    try std.testing.expectEqual(512, automatic.outstanding.capacity);
    var larger = Pool.initForCapacity(a, .{ .max_concurrent_requests = 0 }, 8);
    defer larger.deinit();
    try std.testing.expectEqual(32, larger.active.capacity);
    try std.testing.expectEqual(64, larger.outstanding.capacity);
    var immediate = Pool.init(a, .{ .max_concurrent_generations = 1, .max_queued_generations = 0 });
    defer immediate.deinit();
    const context: RequestContext = .{ .io = std.testing.io, .deadline_ns = null };
    var only = try immediate.acquire(context, .{});
    defer only.release();
    try std.testing.expectError(error.ConcurrencyUnavailable, immediate.acquire(context, .{}));
}

test "httpx agent generation queue releases revoked sources before dispatch" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Phase = enum { full, waiting, handoff };
    const Probe = struct {
        phase: Phase,
        pool: *Pool,
        blocker: *Pool.Lease,
        checked: bool = false,
        revoked: bool = false,

        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            // The live credential check can block. It must never run under
            // the admission lock, including when cancellation races a grant.
            const queue = &self.pool.active;
            if (!queue.mutex.tryLock()) return error.QueueLockHeld;
            const waiting = queue.waits != 0;
            queue.mutex.unlock();
            if (self.revoked) return error.RecheckedAfterDenial;
            if (self.phase == .full) {
                if (!self.checked) {
                    self.checked = true;
                    return;
                }
            } else if (!waiting) return;
            if (self.phase == .handoff) self.blocker.release();
            self.revoked = true;
            return error.Forbidden;
        }
    };
    for ([_]Phase{ .full, .waiting, .handoff }) |phase| {
        var pool = Pool.init(a, .{ .max_concurrent_generations = 1, .max_queued_generations = if (phase == .full) 0 else 1 });
        defer pool.deinit();
        const context: RequestContext = .{ .io = io, .deadline_ns = platform.time.monotonicNs() + std.time.ns_per_s };
        var blocker = try pool.acquire(context, .{});
        defer blocker.release();
        var probe = Probe{ .phase = phase, .pool = &pool, .blocker = &blocker };
        var delivery = init(&pool, null, null);
        try std.testing.expectError(error.Forbidden, delivery.executeChain(a, io, &.{}, .{
            .request_context = context,
            .authorization = .{ .context = &probe, .check_fn = Probe.check },
        }, &.{}));
        try std.testing.expect(probe.revoked);
        try std.testing.expect(!delivery.submitted.load(.acquire));
        try std.testing.expect(pool.network == null);
        if (phase != .handoff) try std.testing.expectEqual(1, pool.outstanding.stats().in_flight);
        blocker.release();
        try std.testing.expectEqual(0, pool.outstanding.stats().in_flight);
        pool.active.assertIdle();
    }
}

test "httpx agent generation queue returns permits on timeout cancellation and shutdown" {
    const time = @import("antfly_platform").time;
    const io = std.testing.io;
    var pool = Pool.init(std.testing.allocator, .{ .max_concurrent_generations = 1, .max_queued_generations = 1 });
    defer pool.deinit();
    const context: RequestContext = .{ .io = io, .deadline_ns = null };
    var blocker = try pool.acquire(context, .{});
    defer blocker.release();
    try std.testing.expectError(error.Timeout, pool.acquire(.{
        .io = io,
        .deadline_ns = time.monotonicNs() + 20 * std.time.ns_per_ms,
    }, .{}));
    try std.testing.expectEqual(1, pool.outstanding.stats().in_flight);
    const Task = struct {
        fn run(gate: *Pool, ctx: RequestContext) anyerror!void {
            var lease = try gate.acquire(ctx, .{});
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
        try std.testing.expectError(error.ConcurrencyUnavailable, pool.acquire(context, .{}));
        if (closing) pool.closing.store(true, .release) else cancelled.store(true, .release);
        try std.testing.expectError(error.Cancelled, waiter.await(io));
        try std.testing.expectEqual(1, pool.outstanding.stats().in_flight);
    }
    try std.testing.expectError(error.Cancelled, pool.acquire(context, .{}));
    try std.testing.expect(pool.network == null);
}
