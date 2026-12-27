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

//! Coalesced, allocation-free notification with one joined std.Io consumer.
//! Producers retain the owning ResourceManager, never a DataServer callback.
const std = @import("std");

pub const Signal = struct {
    mutex: std.atomic.Mutex = .unlocked,
    epoch: @import("antfly_platform").atomic.Value(u64) = .init(0),
    ready: std.Io.Event = .unset,
    io: ?std.Io = null,
    relays: ?*Relay = null,

    // A linked storage kernel owns a different ResourceManager from its
    // control plane. Only forward an edge to the consumer's local event.
    // A borrowed context may have multiple independent consumers.
    const Relay = struct {
        target: *anyopaque,
        wake: *const fn (*anyopaque) callconv(.c) void,
        next: ?*Relay,
    };

    /// The callback runs under the producer fence and may only notify a
    /// distinct terminal signal. Never call back into storage or wait for work.
    pub fn attachRelay(self: *Signal, alloc: std.mem.Allocator, target: *anyopaque, wake: *const fn (*anyopaque) callconv(.c) void) !void {
        const relay = try alloc.create(Relay);
        errdefer alloc.destroy(relay);
        self.lock();
        defer self.mutex.unlock();
        var next = self.relays;
        while (next) |item| : (next = item.next) {
            if (item.target == target) return error.MaintenanceConsumerAlreadyBound;
        }
        relay.* = .{ .target = target, .wake = wake, .next = self.relays };
        self.relays = relay;
        // Replay an edge if the build completed before worker startup.
        if (self.snapshot() != 0) wake(target);
    }

    /// Returning fences every callback, including a concurrent notify.
    pub fn detachRelay(self: *Signal, alloc: std.mem.Allocator, target: *anyopaque) bool {
        self.lock();
        var link = &self.relays;
        while (link.*) |item| {
            if (item.target == target) {
                link.* = item.next;
                self.mutex.unlock();
                alloc.destroy(item);
                return true;
            }
            link = &item.next;
        }
        self.mutex.unlock();
        return false;
    }

    fn lock(self: *Signal) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    pub fn bind(self: *Signal, io: std.Io) !void {
        self.lock();
        defer self.mutex.unlock();
        if (self.io != null) return error.MaintenanceConsumerAlreadyBound;
        self.io = io;
    }

    /// Join the consumer before detaching; the mutex fences producers before
    /// its runtime is destroyed. Later notifications retain only the epoch.
    pub fn unbind(self: *Signal) void {
        self.lock();
        defer self.mutex.unlock();
        self.io = null;
    }

    pub fn snapshot(self: *const Signal) u64 {
        return self.epoch.load(.acquire);
    }

    pub fn assertUnbound(self: *Signal) void {
        self.lock();
        defer self.mutex.unlock();
        std.debug.assert(self.io == null and self.relays == null);
    }

    pub fn notify(self: *Signal) void {
        self.lock();
        defer self.mutex.unlock();
        if (self.epoch.fetchAdd(1, .release) == std.math.maxInt(u64))
            @panic("maintenance completion epoch exhausted");
        if (self.io) |io| self.ready.set(io);
        var next = self.relays;
        while (next) |relay| : (next = relay.next) relay.wake(relay.target);
    }

    /// Only the bound consumer waits/resets. Reset before rechecking the
    /// epoch, so a completion between observation and sleep cannot be lost.
    pub fn waitSince(self: *Signal, io: std.Io, observed: u64, timeout: std.Io.Timeout) std.Io.Cancelable!void {
        self.ready.reset();
        if (self.snapshot() != observed) return;
        self.ready.waitTimeout(io, timeout) catch |err| switch (err) {
            error.Timeout => {},
            error.Canceled => return error.Canceled,
        };
    }
};

test "maintenance completion survives an unbound consumer and coalesces notifications" {
    var signal: Signal = .{};
    signal.notify();
    signal.notify();
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{});
    defer runtime.deinit();
    const io = runtime.io();
    try signal.bind(io);
    defer signal.unbind();
    try std.testing.expectError(error.MaintenanceConsumerAlreadyBound, signal.bind(io));
    try signal.waitSince(io, 0, .none);
    try std.testing.expectEqual(@as(u64, 2), signal.snapshot());
}

test "maintenance completion wakes an Io consumer and detaches before runtime shutdown" {
    var signal: Signal = .{};
    {
        var runtime = std.Io.Threaded.init(std.testing.allocator, .{});
        defer runtime.deinit();
        const io = runtime.io();
        try signal.bind(io);
        defer signal.unbind();
        const observed = signal.snapshot();
        const Worker = struct {
            fn run(s: *Signal) void {
                s.notify();
            }
        };
        var future = try io.concurrent(Worker.run, .{&signal});
        defer future.await(io);
        try signal.waitSince(io, observed, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });
        try std.testing.expectEqual(observed + 1, signal.snapshot());
    }
    // No callback or std.Io reference from the destroyed consumer survives.
    signal.notify();
    try std.testing.expectEqual(@as(u64, 2), signal.snapshot());
}

test "checkpoint completion crosses distinct managers and detaches independently" {
    const alloc = std.testing.allocator;
    const Sink = struct {
        fn wake(ptr: *anyopaque) callconv(.c) void {
            const target: *Signal = @ptrCast(@alignCast(ptr));
            target.notify();
        }
    };
    var kernel: Signal = .{};
    var a: Signal = .{};
    var b: Signal = .{};
    kernel.notify();
    try std.testing.expectEqual(@as(u64, 0), a.snapshot());
    try kernel.attachRelay(alloc, &a, Sink.wake);
    try std.testing.expectEqual(@as(u64, 1), a.snapshot());
    try std.testing.expectError(error.MaintenanceConsumerAlreadyBound, kernel.attachRelay(alloc, &a, Sink.wake));
    try kernel.attachRelay(alloc, &b, Sink.wake);
    kernel.notify();
    try std.testing.expectEqual(@as(u64, 2), a.snapshot());
    try std.testing.expectEqual(@as(u64, 2), b.snapshot());
    try std.testing.expect(kernel.detachRelay(alloc, &a));
    try std.testing.expect(!kernel.detachRelay(alloc, &a));
    kernel.notify();
    try std.testing.expectEqual(@as(u64, 2), a.snapshot());
    try std.testing.expectEqual(@as(u64, 3), b.snapshot());
    try std.testing.expect(kernel.detachRelay(alloc, &b));
    kernel.assertUnbound();
}

test "checkpoint relay cannot outlive its consumer during concurrent notifications" {
    const Fixture = struct {
        producer: Signal = .{},
        sink: Signal = .{},
        stop: std.atomic.Value(bool) = .init(false),

        fn wake(ptr: *anyopaque) callconv(.c) void {
            const sink: *Signal = @ptrCast(@alignCast(ptr));
            sink.notify();
        }

        fn send(self: *@This()) void {
            while (!self.stop.load(.acquire)) {
                self.producer.notify();
                std.Thread.yield() catch {};
            }
        }
    };
    var f: Fixture = .{};
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    try f.sink.bind(io);
    var attached = false;
    defer {
        if (attached) _ = f.producer.detachRelay(alloc, &f.sink);
        f.sink.unbind();
    }
    try f.producer.attachRelay(alloc, &f.sink, Fixture.wake);
    attached = true;
    var task = try io.concurrent(Fixture.send, .{&f});
    defer {
        f.stop.store(true, .release);
        task.await(io);
    }
    try f.sink.waitSince(io, 0, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
    try std.testing.expect(f.sink.snapshot() > 0);
    try std.testing.expect(f.producer.detachRelay(alloc, &f.sink));
    attached = false;
    const observed = f.sink.snapshot();
    for (0..64) |_| f.producer.notify();
    try std.testing.expectEqual(observed, f.sink.snapshot());
}
