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

//! Bounded Io scheduling for synchronous kernel entry points. The legacy
//! Sync API keeps a process-lifetime owner on Linux; other platforms retain
//! their sequential fallback. Io-aware callers use their own scheduling owner.

const std = @import("std");
const builtin = @import("builtin");

/// Kernel batches run at most this many jobs. Apple hosts size their pool
/// from the performance cores (`cachedCpuCount`), which can exceed eight.
pub const max_workers: usize = if (builtin.os.tag.isDarwin()) 16 else 8;
pub const supports_sync_parallelism = !builtin.single_threaded and builtin.os.tag == .linux;
/// The spinning kernel pool (`dispatchKernelJobs`) runs on Linux and on
/// macOS: it needs only threads, atomics and futexes. Without it a macOS
/// kernel batch went through the caller's Io group, whose parked workers
/// woke too late for one-row projections (Gemma 4 E2B decode on an M4 Max
/// kept about 1.2 cores busy), or ran serially without an Io.
pub const supports_spin_pool = !builtin.single_threaded and (builtin.os.tag == .linux or builtin.os.tag.isDarwin());
pub const Job = struct {
    fn_ptr: *const fn (*anyopaque) void,
    ctx: *anyopaque,
};

const SyncPool = struct {
    io_impl: if (supports_sync_parallelism) std.Io.Threaded else void,
    submit_mutex: std.Io.Mutex = .init,
    capacity: usize,

    fn init(capacity: usize) SyncPool {
        if (comptime supports_sync_parallelism) {
            const bounded = @min(capacity, max_workers - 1);
            return .{
                .capacity = bounded,
                .io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{
                    .async_limit = .limited(bounded),
                    .concurrent_limit = .limited(bounded),
                }),
            };
        } else {
            return .{ .capacity = 0, .io_impl = {} };
        }
    }

    pub fn deinit(self: *SyncPool) void {
        if (comptime supports_sync_parallelism) self.io_impl.deinit();
    }

    fn dispatch(self: *SyncPool, jobs: []const Job) void {
        if (comptime !supports_sync_parallelism) {
            for (jobs) |job| job.fn_ptr(job.ctx);
            return;
        } else if (jobs.len <= 1 or jobs.len - 1 > self.capacity) {
            for (jobs) |job| job.fn_ptr(job.ctx);
            return;
        }
        if (comptime supports_sync_parallelism) {
            const io = self.io_impl.io();
            // Sync kernels promise completed output and have no cancellation
            // result. Keep all jobs and caller-owned buffers alive through drain.
            const protection = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(protection);
            self.submit_mutex.lockUncancelable(io);
            defer self.submit_mutex.unlock(io);
            dispatchJobsIo(io, jobs) catch unreachable;
        }
    }
};

// The Sync compatibility API has no lifecycle parameter. As with the old
// kernel pool, this owner lives until process exit and retains at most seven
// background workers. Local SyncPool owners in tests exercise explicit drain.
var pool_storage: SyncPool = undefined;
var pool_initialized: std.atomic.Value(bool) = .init(false);
var pool_init_mutex: std.Io.Mutex = .init;

pub inline fn cachedCpuCount() usize {
    // Single-threaded and browser builds run every kernel batch on the
    // caller; there is no CPU count to ask for (wasm32-freestanding has
    // none) and no worker to give a share.
    if (comptime builtin.single_threaded or builtin.cpu.arch.isWasm() or builtin.os.tag == .freestanding) return 1;
    const Once = struct {
        var value: std.atomic.Value(usize) = .{ .raw = 0 };
    };
    const cached = Once.value.load(.acquire);
    if (cached != 0) return cached;
    var detected = @import("cpu_budget.zig").effective(std.Thread.getCpuCount() catch 1);
    // Hybrid Apple hosts: kernel jobs split work evenly, so the efficiency
    // cores would finish last; size the pool from the performance cores,
    // as llama.cpp does (ten threads on a 10P+4E M4 Max, where the pool
    // used to stop at eight).
    if (comptime builtin.os.tag.isDarwin() and builtin.link_libc) {
        var performance: c_int = 0;
        var len: usize = @sizeOf(c_int);
        if (std.c.sysctlbyname("hw.perflevel0.physicalcpu", &performance, &len, null, 0) == 0 and performance > 0)
            detected = @min(detected, @as(usize, @intCast(performance)));
    }
    Once.value.store(@max(detected, 1), .release);
    return @max(detected, 1);
}

/// Return the bounded background capacity for the Sync compatibility path.
/// Individual async launches may still fall back inline on resource pressure.
pub fn ensurePool(worker_count: usize) usize {
    if (comptime !supports_sync_parallelism) return 0;
    if (worker_count == 0) return 0;
    if (!pool_initialized.load(.acquire)) {
        const io = std.Io.Threaded.global_single_threaded.io();
        pool_init_mutex.lockUncancelable(io);
        defer pool_init_mutex.unlock(io);
        if (!pool_initialized.load(.monotonic)) {
            pool_storage = SyncPool.init(cachedCpuCount() -| 1);
            pool_initialized.store(true, .release);
        }
    }
    return @min(worker_count, pool_storage.capacity);
}

// --- Spinning GEMM workers ---
//
// Waking a parked thread costs 30-160 us on virtualized hosts, as much as a
// whole bandwidth-bound single-row GEMM. Decode issues those back to back, so
// these workers spin for a bounded window after each job before parking; a
// burst of kernels then pays about 1-4 us per hand-off. Idle workers burn at
// most one window per burst. `ANTFLY_INFERENCE_SPIN_US` sets the window
// (default 100); 0 disables the pool and restores Io/Sync dispatch.
// One caller owns the pool at a time. A concurrent or nested caller finds it
// busy and uses its own dispatch path, so callers never queue behind it.

pub const default_spin_ns: u64 = 100_000;

const SpinPool = struct {
    workers: usize = 0,
    spin_ns: u64 = default_spin_ns,
    /// The current round's jobs. A batch that fits gives helper `i` job
    /// `i` and the caller the last one, with no shared counter (ten cores
    /// contending on one cost Qwen3 0.6B short decode 4%, 256 against 267
    /// tok/s on an M4 Max). A larger batch is
    /// claimed through `next` until exhausted, so it still runs here
    /// (several jobs per thread) instead of falling back to a parked Io
    /// group.
    batch: []const Job = &.{},
    next: std.atomic.Value(usize) align(std.atomic.cache_line) = .init(0),
    // Publish the participating worker count with the generation it belongs to.
    // A worker skipped by one round can observe its publication after the
    // next round starts. It must never read that next round's batch early.
    generation: std.atomic.Value(u32) align(std.atomic.cache_line) = .init(0),
    remaining: std.atomic.Value(u32) = .init(0),
    sleepers: std.atomic.Value(u32) = .init(0),
    caller_parked: std.atomic.Value(u32) = .init(0),
    owner: std.atomic.Value(bool) = .init(false),

    const worker_count_bits = std.math.log2_int_ceil(u32, max_workers);
    const worker_count_mask = (@as(u32, 1) << worker_count_bits) - 1;

    fn io() std.Io {
        return std.Io.Threaded.global_single_threaded.io();
    }

    fn nowNs() u64 {
        if (builtin.link_libc) {
            var ts: std.c.timespec = undefined;
            _ = std.c.clock_gettime(.MONOTONIC, &ts);
            return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
        }
        return @intCast(std.Io.Timestamp.now(io(), .awake).toNanoseconds());
    }

    fn runClaimed(self: *SpinPool, batch: []const Job) void {
        while (true) {
            const index = self.next.fetchAdd(1, .monotonic);
            if (index >= batch.len) return;
            batch[index].fn_ptr(batch[index].ctx);
        }
    }

    /// Workers start from the generation current at spawn: one that starts
    /// after the first dispatch must still run that round.
    fn workerLoop(self: *SpinPool, index: usize, start_generation: u32) void {
        var seen = start_generation;
        while (true) {
            seen = self.awaitGeneration(seen);
            const helpers = seen & worker_count_mask;
            if (index >= helpers) continue;
            const batch = self.batch;
            if (batch.len == helpers + 1) batch[index].fn_ptr(batch[index].ctx) else self.runClaimed(batch);
            if (self.remaining.fetchSub(1, .seq_cst) == 1 and self.caller_parked.load(.seq_cst) != 0)
                io().futexWake(u32, &self.remaining.raw, 1);
        }
    }

    /// Spin for the window, then park until the generation moves past `seen`.
    fn awaitGeneration(self: *SpinPool, seen: u32) u32 {
        const start = nowNs();
        var spins: usize = 0;
        while (true) {
            const current = self.generation.load(.acquire);
            if (current != seen) return current;
            spins +%= 1;
            if (spins % 64 != 0 or nowNs() - start < self.spin_ns) {
                std.atomic.spinLoopHint();
                continue;
            }
            _ = self.sleepers.fetchAdd(1, .seq_cst);
            if (self.generation.load(.seq_cst) == seen) io().futexWaitUncancelable(u32, &self.generation.raw, seen);
            _ = self.sleepers.fetchSub(1, .seq_cst);
        }
    }

    /// Run `jobs` on the caller and up to `workers` helpers. False when the
    /// pool is disabled or owned by another caller; nothing ran then.
    fn dispatch(self: *SpinPool, jobs: []const Job) bool {
        if (jobs.len < 2 or self.workers == 0) return false;
        if (self.owner.cmpxchgStrong(false, true, .acquire, .monotonic) != null) return false;
        defer self.owner.store(false, .release);
        const helpers = @min(jobs.len - 1, self.workers);
        self.batch = jobs;
        self.next.store(0, .monotonic);
        self.remaining.store(@intCast(helpers), .seq_cst);
        const previous = self.generation.load(.monotonic);
        const next = ((previous & ~worker_count_mask) +% (worker_count_mask + 1)) | @as(u32, @intCast(helpers));
        self.generation.store(next, .seq_cst);
        if (self.sleepers.load(.seq_cst) != 0) io().futexWake(u32, &self.generation.raw, std.math.maxInt(u32));
        if (jobs.len == helpers + 1) jobs[helpers].fn_ptr(jobs[helpers].ctx) else self.runClaimed(jobs);
        // Helpers usually finish with the caller. Park only after a full
        // window so a long kernel does not hold this core spinning.
        const start = nowNs();
        var spins: usize = 0;
        while (true) {
            const left = self.remaining.load(.acquire);
            if (left == 0) break;
            spins +%= 1;
            if (spins % 64 != 0 or nowNs() - start < self.spin_ns) {
                std.atomic.spinLoopHint();
                continue;
            }
            self.caller_parked.store(1, .seq_cst);
            if (self.remaining.load(.seq_cst) == left) io().futexWaitUncancelable(u32, &self.remaining.raw, left);
            self.caller_parked.store(0, .seq_cst);
        }
        self.batch = &.{};
        return true;
    }
};

var spin_storage: SpinPool = .{};
var spin_state: std.atomic.Value(u8) = .init(0); // 0 unset, 1 ready, 2 disabled
var spin_init_mutex: std.Io.Mutex = .init;

fn spinWindowNs() u64 {
    if (builtin.link_libc) {
        if (std.c.getenv("ANTFLY_INFERENCE_SPIN_US")) |raw| {
            const micros = std.fmt.parseUnsigned(u64, std.mem.span(raw), 10) catch return default_spin_ns;
            return std.math.mul(u64, micros, std.time.ns_per_us) catch default_spin_ns;
        }
    }
    return default_spin_ns;
}

/// The process-lifetime spinning pool, started on first use. Null when
/// disabled, unsupported, or a single CPU leaves no helper to run.
fn spinPool() ?*SpinPool {
    if (comptime !supports_spin_pool) return null;
    switch (spin_state.load(.acquire)) {
        1 => return &spin_storage,
        2 => return null,
        else => {},
    }
    const lock_io = std.Io.Threaded.global_single_threaded.io();
    spin_init_mutex.lockUncancelable(lock_io);
    defer spin_init_mutex.unlock(lock_io);
    if (spin_state.load(.monotonic) == 0) {
        spin_storage.spin_ns = spinWindowNs();
        const wanted = @min(cachedCpuCount() -| 1, max_workers - 1);
        if (spin_storage.spin_ns == 0 or wanted == 0) {
            spin_state.store(2, .release);
        } else {
            var started: usize = 0;
            while (started < wanted) : (started += 1) {
                // Workers live for the process.
                const worker = std.Thread.spawn(.{}, SpinPool.workerLoop, .{ &spin_storage, started, spin_storage.generation.load(.monotonic) }) catch break;
                worker.detach();
            }
            spin_storage.workers = started;
            spin_state.store(if (started == 0) 2 else 1, .release);
        }
    }
    return if (spin_state.load(.monotonic) == 1) &spin_storage else null;
}

/// Kernel dispatch for short, uncancellable leaf jobs such as GEMM tiles:
/// the spinning pool when it is free, otherwise the caller's Io or the Sync
/// pool. An Io caller still observes cancellation once the jobs complete.
pub fn dispatchKernelJobs(io: ?std.Io, jobs: []const Job) std.Io.Cancelable!void {
    if (comptime supports_spin_pool) {
        if (jobs.len > 1) if (spinPool()) |spin| if (spin.dispatch(jobs)) {
            if (io) |active| try active.checkCancel();
            return;
        };
    }
    if (io) |active| return dispatchJobsIo(active, jobs);
    dispatchJobs(jobs);
}

/// Async wrapper that std.Io.Group.async can dispatch.  The `Job.fn_ptr`
/// signature is `fn(*anyopaque) void`, but io.async needs a function it
/// can pass arguments to and that matches a Cancelable error union.
fn jobRunner(fn_ptr: *const fn (*anyopaque) void, ctx: *anyopaque) std.Io.Cancelable!void {
    fn_ptr(ctx);
}

/// Io-aware dispatch.  Submits jobs via `io.Group.async` so the work
/// schedules on the caller's runtime thread pool (typically a long-lived
/// `std.Io.Threaded`).  This composes with the runtime's cancellation
/// semantics: when one task fails or the group is cancelled, in-flight
/// work surfaces `error.Canceled` from `g.await`.  Use this when the
/// caller has an `Io` available (server requests, plumbed CLI calls);
/// use `dispatchJobs` (Sync) for tests, leaf utilities, and benchmarks.
pub fn dispatchJobsIo(io: std.Io, jobs: []const Job) std.Io.Cancelable!void {
    if (jobs.len == 0) return;
    if (jobs.len == 1) {
        jobs[0].fn_ptr(jobs[0].ctx);
        return;
    }
    var g: std.Io.Group = .init;
    errdefer g.cancel(io);
    for (jobs[0 .. jobs.len - 1]) |j| {
        g.async(io, jobRunner, .{ j.fn_ptr, j.ctx });
    }
    // Run the last job inline on the calling thread so a single-CPU
    // runtime still makes forward progress.
    jobs[jobs.len - 1].fn_ptr(jobs[jobs.len - 1].ctx);
    try g.await(io);
}

/// Run the final job on the caller and drain bounded async jobs before return.
/// Preserve the existing sequential fallback outside Linux or over capacity.
pub fn dispatchJobs(jobs: []const Job) void {
    if (comptime @import("builtin").single_threaded) {
        for (jobs) |job| job.fn_ptr(job.ctx);
        return;
    }
    if (jobs.len <= 1 or ensurePool(jobs.len - 1) < jobs.len - 1) {
        for (jobs) |job| job.fn_ptr(job.ctx);
        return;
    }
    pool_storage.dispatch(jobs);
}

const TestCtx = struct {
    counter: *std.atomic.Value(u32),
    contribution: u32,

    fn run(raw: *anyopaque) void {
        const self: *TestCtx = @ptrCast(@alignCast(raw));
        _ = self.counter.fetchAdd(self.contribution, .acq_rel);
    }
};

test "dispatchJobs runs every submitted job exactly once" {
    var counter: std.atomic.Value(u32) = .{ .raw = 0 };
    var contexts: [4]TestCtx = .{
        .{ .counter = &counter, .contribution = 1 },
        .{ .counter = &counter, .contribution = 2 },
        .{ .counter = &counter, .contribution = 4 },
        .{ .counter = &counter, .contribution = 8 },
    };
    var jobs: [4]Job = undefined;
    for (&contexts, 0..) |*ctx, i| {
        jobs[i] = .{ .fn_ptr = TestCtx.run, .ctx = @ptrCast(ctx) };
    }
    dispatchJobs(&jobs);
    try std.testing.expectEqual(@as(u32, 15), counter.load(.acquire));
}

test "dispatchJobs handles a single job inline on the calling thread" {
    var counter: std.atomic.Value(u32) = .{ .raw = 0 };
    var ctx = TestCtx{ .counter = &counter, .contribution = 7 };
    var jobs = [_]Job{
        .{ .fn_ptr = TestCtx.run, .ctx = @ptrCast(&ctx) },
    };
    dispatchJobs(&jobs);
    try std.testing.expectEqual(@as(u32, 7), counter.load(.acquire));
}

test "dispatchJobs is reentry-safe across repeated submissions" {
    // Reusing the same job slots across many dispatch calls catches
    // completion-counter / submit-mu regressions where stale state from
    // a previous call would corrupt the next one.
    var counter: std.atomic.Value(u32) = .{ .raw = 0 };
    var contexts: [3]TestCtx = .{
        .{ .counter = &counter, .contribution = 1 },
        .{ .counter = &counter, .contribution = 1 },
        .{ .counter = &counter, .contribution = 1 },
    };
    var jobs: [3]Job = undefined;
    for (&contexts, 0..) |*ctx, i| {
        jobs[i] = .{ .fn_ptr = TestCtx.run, .ctx = @ptrCast(ctx) };
    }
    for (0..16) |_| dispatchJobs(&jobs);
    try std.testing.expectEqual(@as(u32, 48), counter.load(.acquire));
}

test "Sync pool drains concurrent callers with bounded and unavailable capacity" {
    const Caller = struct {
        owner: *SyncPool,
        total: std.atomic.Value(u32) = .init(0),
        fn run(self: *@This()) void {
            var contexts: [3]TestCtx = undefined;
            var jobs: [3]Job = undefined;
            for (&contexts, &jobs) |*ctx, *job| {
                ctx.* = .{ .counter = &self.total, .contribution = 1 };
                job.* = .{ .fn_ptr = TestCtx.run, .ctx = ctx };
            }
            for (0..32) |_| self.owner.dispatch(&jobs);
        }
    };
    for ([_]usize{ 0, 2 }) |capacity| {
        var owner = SyncPool.init(capacity);
        defer owner.deinit();
        var callers: [4]Caller = undefined;
        var futures: [4]std.Io.Future(void) = undefined;
        var started: usize = 0;
        defer for (futures[0..started]) |*future| future.await(std.testing.io);
        for (&callers, &futures) |*caller, *future| {
            caller.* = .{ .owner = &owner };
            future.* = try std.testing.io.concurrent(Caller.run, .{caller});
            started += 1;
        }
        for (futures[0..started]) |*future| future.await(std.testing.io);
        started = 0;
        for (&callers) |*caller| try std.testing.expectEqual(@as(u32, 96), caller.total.load(.acquire));
    }
}

test "Sync pool completes inline while its only worker is occupied" {
    if (comptime !supports_sync_parallelism) return error.SkipZigTest;
    var owner = SyncPool.init(1);
    defer owner.deinit();
    const io = owner.io_impl.io();
    const Waiter = struct {
        fn run(active_io: std.Io, release: *std.Io.Event) void {
            release.waitUncancelable(active_io);
        }
    };
    var release: std.Io.Event = .unset;
    var occupied = try io.concurrent(Waiter.run, .{ io, &release });
    defer {
        release.set(io);
        occupied.await(io);
    }
    var total: std.atomic.Value(u32) = .init(0);
    var contexts = [_]TestCtx{
        .{ .counter = &total, .contribution = 2 },
        .{ .counter = &total, .contribution = 3 },
    };
    const jobs = [_]Job{
        .{ .fn_ptr = TestCtx.run, .ctx = &contexts[0] },
        .{ .fn_ptr = TestCtx.run, .ctx = &contexts[1] },
    };
    owner.dispatch(&jobs);
    try std.testing.expectEqual(@as(u32, 5), total.load(.acquire));
}

test "spinning pool runs every job once across bursts, parks, and busy fallbacks" {
    if (comptime !supports_spin_pool) return error.SkipZigTest;
    var counter: std.atomic.Value(u32) = .init(0);
    var contexts: [4]TestCtx = .{
        .{ .counter = &counter, .contribution = 1 },
        .{ .counter = &counter, .contribution = 2 },
        .{ .counter = &counter, .contribution = 4 },
        .{ .counter = &counter, .contribution = 8 },
    };
    var jobs: [4]Job = undefined;
    for (&contexts, &jobs) |*ctx, *job| job.* = .{ .fn_ptr = TestCtx.run, .ctx = ctx };
    var expected: u32 = 0;
    for (0..4096) |round| {
        const count = 2 + round % 3;
        try dispatchKernelJobs(null, jobs[0..count]);
        expected += (@as(u32, 1) << @intCast(count)) - 1;
        // Let the workers pass their spin window and park now and then.
        if (round % 512 == 511) try std.testing.io.sleep(.fromMilliseconds(2), .awake);
    }
    try std.testing.expectEqual(expected, counter.load(.acquire));
    try dispatchKernelJobs(std.testing.io, jobs[0..3]);
    try std.testing.expectEqual(expected + 7, counter.load(.acquire));
}

test "spinning pool runs batches larger than the pool once per job" {
    if (comptime !supports_spin_pool) return error.SkipZigTest;
    var counter: std.atomic.Value(u32) = .init(0);
    var contexts: [3 * max_workers + 1]TestCtx = undefined;
    var jobs: [contexts.len]Job = undefined;
    for (&contexts, &jobs, 0..) |*ctx, *job, i| {
        ctx.* = .{ .counter = &counter, .contribution = @intCast(i + 1) };
        job.* = .{ .fn_ptr = TestCtx.run, .ctx = ctx };
    }
    var expected: u32 = 0;
    for (0..256) |round| {
        const count = 2 + round % (jobs.len - 1);
        try dispatchKernelJobs(null, jobs[0..count]);
        expected += @intCast(count * (count + 1) / 2);
    }
    try std.testing.expectEqual(expected, counter.load(.acquire));
}

test "spinning pool falls back while another caller owns it" {
    var owner: SpinPool = .{};
    owner.workers = 1;
    owner.owner.store(true, .monotonic);
    var counter: std.atomic.Value(u32) = .init(0);
    var contexts = [_]TestCtx{ .{ .counter = &counter, .contribution = 1 }, .{ .counter = &counter, .contribution = 2 } };
    const jobs = [_]Job{ .{ .fn_ptr = TestCtx.run, .ctx = &contexts[0] }, .{ .fn_ptr = TestCtx.run, .ctx = &contexts[1] } };
    try std.testing.expect(!owner.dispatch(&jobs));
    owner.owner.store(false, .monotonic);
    owner.workers = 0;
    try std.testing.expect(!owner.dispatch(&jobs));
    try std.testing.expectEqual(@as(u32, 0), counter.load(.acquire));
}
