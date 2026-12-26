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

//! Bounded fan-out for independent object requests.

const std = @import("std");
const types = @import("types.zig");

const Allocator = std.mem.Allocator;
const CancellationToken = types.CancellationToken;

/// Below the HTTP client's default of five connections per host, so one
/// transfer cannot starve other requests that share its client.
pub const max_workers = 4;

pub const Options = struct {
    /// Must be concurrency-safe when more than one worker runs.
    alloc: Allocator,
    /// The runtime the requests run on. Null runs every item on the caller.
    io: ?std.Io,
    workers: usize = max_workers,
    count: usize,
    /// Private scratch space handed to each worker.
    buffer_bytes: usize = 0,
    cancellation: ?CancellationToken = null,
};

/// Calls `context.run(index, buffer, cancellation)` once for each index in
/// `0..count`. Items start in order but may finish out of order. The first
/// error stops new items, cancels running ones and is returned after every
/// worker has exited. The caller is itself a worker, so a runtime without spare
/// capacity completes the work sequentially.
pub fn forEach(context: anytype, options: Options) !void {
    if (options.count == 0) return;
    const Shared = State(@TypeOf(context));
    var state: Shared = .{ .context = context, .options = options };
    const buffer = try options.alloc.alloc(u8, options.buffer_bytes);
    defer options.alloc.free(buffer);
    defer std.crypto.secureZero(u8, buffer);

    const helpers = @min(options.workers, max_workers, options.count) -| 1;
    if (options.io) |io| if (helpers > 0) {
        var group: std.Io.Group = .init;
        state.sharing = true;
        for (0..helpers) |_| group.concurrent(io, Shared.help, .{&state}) catch break;
        state.work(buffer);
        group.await(io) catch {
            state.fail(error.Canceled);
            group.cancel(io);
        };
        state.sharing = false;
        if (state.failure) |err| return err;
        for (state.deferred[0..state.deferred_len]) |index| try context.run(index, buffer, options.cancellation);
    };
    state.work(buffer);
    if (state.failure) |err| return err;
}

fn State(comptime Context: type) type {
    return struct {
        context: Context,
        options: Options,
        next: std.atomic.Value(usize) = .init(0),
        stopped: std.atomic.Value(bool) = .init(false),
        /// Written only while no helper runs.
        sharing: bool = false,
        mutex: std.atomic.Mutex = .unlocked,
        failure: ?anyerror = null,
        /// Items whose request the busy runtime refused to start.
        deferred: [max_workers]usize = undefined,
        deferred_len: usize = 0,

        fn help(self: *@This()) void {
            // Fewer workers is better than failing the whole operation.
            const buffer = self.options.alloc.alloc(u8, self.options.buffer_bytes) catch return;
            defer self.options.alloc.free(buffer);
            defer std.crypto.secureZero(u8, buffer);
            self.work(buffer);
        }

        fn work(self: *@This(), buffer: []u8) void {
            while (!self.stopped.load(.acquire)) {
                const index = self.next.fetchAdd(1, .monotonic);
                if (index >= self.options.count) return;
                const cancellation: ?CancellationToken = if (self.sharing) .{ .ptr = self, .is_cancelled_fn = isCancelled } else self.options.cancellation;
                self.context.run(index, buffer, cancellation) catch |err| {
                    if (err != error.ConcurrencyUnavailable or !self.sharing) return self.fail(err);
                    // A request needs tasks of its own. Give this worker's slot
                    // back; the caller retries once the helpers are gone.
                    self.lock();
                    defer self.mutex.unlock();
                    self.deferred[self.deferred_len] = index;
                    self.deferred_len += 1;
                    return;
                };
            }
        }

        fn fail(self: *@This(), err: anyerror) void {
            self.lock();
            defer self.mutex.unlock();
            if (self.failure == null) self.failure = err;
            self.stopped.store(true, .release);
        }

        fn lock(self: *@This()) void {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        }

        fn isCancelled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            if (self.stopped.load(.acquire)) return true;
            return if (self.options.cancellation) |token| token.isCancelled() else false;
        }
    };
}

const TestContext = struct {
    io: std.Io,
    seen: [32]std.atomic.Value(u32) = @splat(.init(0)),
    active: std.atomic.Value(u32) = .init(0),
    peak: std.atomic.Value(u32) = .init(0),
    fail_at: ?usize = null,
    refusals: std.atomic.Value(u32) = .init(0),

    fn run(self: *TestContext, index: usize, buffer: []u8, cancellation: ?CancellationToken) !void {
        if (self.refusals.load(.monotonic) > 0 and self.refusals.fetchSub(1, .monotonic) > 0) return error.ConcurrencyUnavailable;
        _ = self.peak.fetchMax(self.active.fetchAdd(1, .monotonic) + 1, .monotonic);
        defer _ = self.active.fetchSub(1, .monotonic);
        if (self.fail_at == index) return error.ExpectedFailure;
        @memset(buffer, @intCast(index));
        for (0..5) |_| {
            if (cancellation) |token| try token.check();
            try self.io.sleep(.fromMilliseconds(1), .awake);
        }
        for (buffer) |byte| try std.testing.expectEqual(index, byte);
        _ = self.seen[index].fetchAdd(1, .monotonic);
    }

    fn total(self: *const TestContext) usize {
        var sum: usize = 0;
        for (&self.seen) |*value| sum += value.load(.monotonic);
        return sum;
    }
};

test "bounded fan-out runs every item once with private buffers" {
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var context: TestContext = .{ .io = io };
    try forEach(&context, .{ .alloc = std.testing.allocator, .io = io, .count = 32, .buffer_bytes = 64 });
    for (&context.seen) |*value| try std.testing.expectEqual(1, value.load(.monotonic));
    try std.testing.expect(context.peak.load(.monotonic) > 1);
    try std.testing.expect(context.peak.load(.monotonic) <= max_workers);

    context = .{ .io = io };
    try forEach(&context, .{ .alloc = std.testing.allocator, .io = null, .count = 5 });
    try std.testing.expectEqual(5, context.total());
    try std.testing.expectEqual(1, context.peak.load(.monotonic));
}

test "bounded fan-out reports the first error after every worker exits" {
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var context: TestContext = .{ .io = io, .fail_at = 6 };
    try std.testing.expectError(error.ExpectedFailure, forEach(&context, .{ .alloc = std.testing.allocator, .io = io, .count = 32 }));
    try std.testing.expectEqual(0, context.active.load(.monotonic));
    try std.testing.expect(context.total() < 12);

    var signal: std.atomic.Value(bool) = .init(true);
    context = .{ .io = io };
    try std.testing.expectError(error.Canceled, forEach(&context, .{
        .alloc = std.testing.allocator,
        .io = io,
        .count = 32,
        .cancellation = .fromAtomic(&signal),
    }));
    try std.testing.expectEqual(0, context.total());
}

test "bounded fan-out finishes on a runtime without spare capacity" {
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .nothing });
    defer threaded.deinit();
    var context: TestContext = .{ .io = threaded.io() };
    try forEach(&context, .{ .alloc = std.testing.allocator, .io = threaded.io(), .count = 8 });
    try std.testing.expectEqual(8, context.total());

    // Requests that the runtime refuses are retried after the helpers exit.
    var roomy = std.Io.Threaded.init(std.testing.allocator, .{});
    defer roomy.deinit();
    context = .{ .io = roomy.io(), .refusals = .init(max_workers) };
    try forEach(&context, .{ .alloc = std.testing.allocator, .io = roomy.io(), .count = 8 });
    for (context.seen[0..8]) |*value| try std.testing.expectEqual(1, value.load(.monotonic));

    context = .{ .io = roomy.io(), .refusals = .init(100) };
    try std.testing.expectError(error.ConcurrencyUnavailable, forEach(&context, .{ .alloc = std.testing.allocator, .io = roomy.io(), .count = 8 }));
}
