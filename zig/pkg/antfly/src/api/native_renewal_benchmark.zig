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

//! Compare independent native lease renewals with a serial active-owner sweep.
//! Only the heartbeat cadence is accelerated. Owner checks and renewal calls
//! use the production code and clocks. The authority performs in-memory I/O.
const std = @import("std");
const lease = @import("lake_index_reader_lease.zig");
const lifecycle = @import("../metadata/lake_index_lifecycle.zig");
const Request = @import("antfly_local_sources").api_operation.RequestContext;
const clock = @import("antfly_platform").time;
const Io = std.Io;
const ns_per_ms = std.time.ns_per_ms;

const Cadence = struct {
    // This benchmark owns a single Threaded Io and joins all jobs between trials.
    var original_sleep: @FieldType(Io.VTable, "sleep") = undefined;
    var serial: bool = false;
    var wakeups: std.atomic.Value(usize) = .init(0);

    fn sleep(userdata: ?*anyopaque, timeout: Io.Timeout) Io.Cancelable!void {
        if (timeout == .duration and timeout.duration.raw.nanoseconds == (lifecycle.lease_ms / 3) * ns_per_ms) {
            // The serial variant renews through one shared service. End the
            // independently spawned task before it makes a renewal call.
            if (serial) return error.Canceled;
            try original_sleep(userdata, .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(10) } });
            _ = wakeups.fetchAdd(1, .monotonic);
        } else try original_sleep(userdata, timeout);
    }
};

const Trial = struct {
    io: Io,
    slow: bool,
    last: [64]std.atomic.Value(u64) = @splat(.init(0)),
    renewals: std.atomic.Value(usize) = .init(0),
    longest_gap: std.atomic.Value(u64) = .init(0),
    late: std.atomic.Value(usize) = .init(0),

    fn read(_: *anyopaque, allocator: std.mem.Allocator, _: u64, _: Request) ![]u8 {
        return lifecycle.encode(allocator, .{});
    }

    fn mutate(raw: *anyopaque, table: u64, _: u64, mutation: lifecycle.Mutation, _: Request) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (mutation != .renew) return;
        if (self.slow and table == 0) try self.io.sleep(.fromMilliseconds(40), .awake);
        const last = &self.last[table];
        const previous = last.load(.acquire);
        if (previous != 0) {
            const now = clock.monotonicNs();
            // Each authority has one renewal worker. The measuring thread
            // clears its timestamp at last release to close the interval.
            if (last.cmpxchgStrong(previous, now, .acq_rel, .acquire) == null)
                self.recordGap(now - previous);
        }
        _ = self.renewals.fetchAdd(1, .monotonic);
    }

    fn recordGap(self: *@This(), gap: u64) void {
        _ = self.longest_gap.fetchMax(gap, .monotonic);
        if (gap > 30 * ns_per_ms) _ = self.late.fetchAdd(1, .monotonic);
    }

    fn sweep(self: *@This(), handles: []const *lease.Handle, comptime renew: anytype) !void {
        while (true) {
            try self.io.sleep(.fromMilliseconds(10), .awake);
            for (handles) |handle| try renew(handle.owner);
        }
    }
};

pub fn run(comptime renew: anytype) !void {
    var threaded = Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(100) });
    defer threaded.deinit();
    var io = threaded.io();
    var vtable = io.vtable.*;
    Cadence.original_sleep = vtable.sleep;
    vtable.sleep = Cadence.sleep;
    io.vtable = &vtable;
    for ([_]usize{ 1, 16, 64 }) |owners| {
        for ([_]bool{ false, true }) |slow| {
            for ([_]bool{ false, true }) |serial| try measure(io, owners, slow, serial, renew);
        }
    }
}

fn measure(io: Io, owners: usize, slow: bool, serial: bool, comptime renew: anytype) !void {
    Cadence.serial = serial;
    var trial: Trial = .{ .io = io, .slow = slow };
    var pool: lease.Pool = .{};
    var pool_live = true;
    defer if (pool_live) pool.deinit(io);
    const authority: lease.Authority = .{ .ptr = &trial, .context = .{}, .read = Trial.read, .mutate = Trial.mutate };
    var handles: [64]*lease.Handle = undefined;
    var opened: usize = 0;
    defer for (handles[0..opened]) |handle| handle.deinit();
    for (handles[0..owners], 0..) |*handle, i| {
        handle.* = try pool.acquire(io, authority, i, 1, .{});
        opened += 1;
    }
    const Worker = struct {
        fn run(tr: *Trial, active: []const *lease.Handle) !void {
            try tr.sweep(active, renew);
        }
    };
    var service = if (serial) try io.concurrent(Worker.run, .{ &trial, handles[0..owners] }) else null;
    defer if (service) |*job| job.cancel(io) catch {};
    const start = clock.monotonicNs();
    const healthy = trial.last[@intFromBool(slow)..owners];
    for (healthy) |*last| last.store(start, .release);
    var latency: [512]u64 = undefined;
    for (&latency, 0..) |*sample, i| {
        const began = clock.monotonicNs();
        {
            const handle = try pool.acquire(io, authority, i % owners, 1, .{});
            defer handle.deinit();
            try handle.readContext().ensureActive();
        }
        sample.* = clock.monotonicNs() - began;
        if (i % 16 == 0) try io.sleep(.fromMilliseconds(4), .awake);
    }
    for (healthy) |*last| {
        const previous = last.swap(0, .acq_rel);
        trial.recordGap(clock.monotonicNs() - previous);
    }
    // Park the serial service at last release. Join before freeing its handles.
    if (service) |*job| job.cancel(io) catch |err| switch (err) {
        error.Canceled => {},
        else => return err,
    };
    service = null;
    for (handles[0..opened]) |handle| handle.deinit();
    opened = 0;
    Cadence.wakeups.store(0, .monotonic);
    try io.sleep(.fromMilliseconds(50), .awake);
    const idle = Cadence.wakeups.load(.monotonic);
    const stop = clock.monotonicNs();
    pool.deinit(io);
    pool_live = false;
    const shutdown_us = (clock.monotonicNs() - stop) / 1000;
    try std.testing.expect(trial.renewals.load(.monotonic) != 0);
    std.mem.sort(u64, &latency, {}, std.sort.asc(u64));
    std.debug.print("native owners={} serial={} slow={} idle_wakes={} borrow_p99_ns={} healthy_max_gap_us={} late={} renewals={} shutdown_us={}\n", .{ owners, serial, slow, idle, latency[latency.len * 99 / 100], trial.longest_gap.load(.monotonic) / 1000, trial.late.load(.monotonic), trial.renewals.load(.monotonic), shutdown_us });
}
