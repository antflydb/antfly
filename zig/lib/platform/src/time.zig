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
const builtin = @import("builtin");

var freestanding_counter: u64 = 0;
const is_hostless = builtin.os.tag == .freestanding or builtin.os.tag == .wasi;

/// Host-owned clocks for serialized freestanding execution. Install before
/// opening any lease or request; callbacks must remain valid for the instance.
/// Authority must include suspension, and failed/backward clocks return zero.
pub const HostClocks = struct {
    monotonic_ns: *const fn () u64,
    realtime_ns: *const fn () u64,
    authority_ns: *const fn () u64,
};
var host_clocks: ?HostClocks = null;
pub fn installHostClocks(clocks: HostClocks) void {
    if (comptime !is_hostless) @compileError("host clocks are only supported in freestanding hosts");
    host_clocks = clocks;
}

/// A synthetic freestanding counter cannot authorize expiring remote roots.
pub fn hasHostAuthorityClock() bool {
    return !is_hostless or host_clocks != null;
}

pub fn sleepNs(ns: u64) void {
    if (comptime is_hostless) return;

    var req = std.posix.timespec{
        .sec = @intCast(ns / std.time.ns_per_s),
        .nsec = @intCast(ns % std.time.ns_per_s),
    };
    while (true) switch (std.posix.errno(std.posix.system.nanosleep(&req, &req))) {
        .SUCCESS => return,
        .INTR => continue,
        else => return,
    };
}

pub fn yieldBriefly() void {
    if (comptime builtin.os.tag != .freestanding) {
        const io = std.Io.Threaded.global_single_threaded.io();
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        io.sleep(.fromMicroseconds(100), .awake) catch unreachable;
    }
}

/// Scheduler handoff for synchronous compatibility APIs with no borrowed Io.
/// No executor workers are created. Use an owner's Io waits when available;
/// freestanding callers retain only a processor hint.
pub fn yieldNow() void {
    if (comptime builtin.os.tag == .freestanding) {
        std.atomic.spinLoopHint();
    } else {
        const io = std.Io.Threaded.global_single_threaded.io();
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        io.sleep(.zero, .awake) catch unreachable;
    }
}

/// Borrowed native runtimes retain their awake-clock authority. Freestanding
/// hosts have no native Io vtable and use the platform monotonic clock.
pub fn awakeNs(io: std.Io) u64 {
    if (comptime builtin.os.tag == .freestanding) return monotonicNs();
    return @intCast(@max(0, std.Io.Clock.awake.now(io).nanoseconds));
}

/// A deterministic simulation's monotonic clock for the calling thread.
/// Production never installs one. A simulator that runs product code on one
/// OS thread installs it so that deadlines taken with `monotonicNs` or
/// `authorityNs` follow simulated time instead of how busy the host is.
pub const MonotonicOverride = struct {
    ctx: *anyopaque,
    now_ns: *const fn (*anyopaque) u64,
};
const monotonic_override = if (is_hostless) struct {
    var current: ?MonotonicOverride = null;
} else struct {
    threadlocal var current: ?MonotonicOverride = null;
};

/// Installs or clears the calling thread's override and returns the previous
/// one, so nested owners can restore it. Other threads keep the host clock.
pub fn swapMonotonicOverride(next: ?MonotonicOverride) ?MonotonicOverride {
    if (comptime is_hostless) @compileError("hostless targets install HostClocks instead");
    const previous = monotonic_override.current;
    monotonic_override.current = next;
    return previous;
}

/// The host's monotonic clock even while an override is installed. Only for
/// code that must bound real elapsed time, such as a simulator's own watchdog.
pub fn hostMonotonicNs() u64 {
    if (comptime is_hostless) return monotonicNs();
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(.MONOTONIC, &ts))) {
        .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return 0,
    }
}

pub fn monotonicNs() u64 {
    if (comptime is_hostless) {
        if (host_clocks) |clocks| return clocks.monotonic_ns();
        freestanding_counter +%= 1;
        return freestanding_counter;
    }
    if (monotonic_override.current) |override| return override.now_ns(override.ctx);
    return hostMonotonicNs();
}

/// Suspend-inclusive authority clock for fail-closed lease deadlines. Linux
/// CLOCK_BOOTTIME advances while a VM/node is suspended; MONOTONIC does not.
/// Other supported platforms fall back to their monotonic clock.
pub fn authorityNs() u64 {
    if (comptime is_hostless) {
        if (host_clocks) |clocks| return clocks.authority_ns();
    } else if (monotonic_override.current) |override| return override.now_ns(override.ctx);
    if (comptime builtin.os.tag == .linux) {
        var ts: std.posix.timespec = undefined;
        switch (std.posix.errno(std.posix.system.clock_gettime(.BOOTTIME, &ts))) {
            .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
            // A suspend-blind fallback could reopen a stale writer after node
            // resume. Saturating time expires every outstanding authority.
            else => return std.math.maxInt(u64),
        }
    }
    return monotonicNs();
}

pub fn realtimeNs() u64 {
    if (comptime is_hostless) {
        if (host_clocks) |clocks| return clocks.realtime_ns();
        freestanding_counter +%= 1;
        return freestanding_counter;
    }

    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(.REALTIME, &ts))) {
        .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return 0,
    }
}

pub fn nowSeconds() u64 {
    return monotonicNs() / std.time.ns_per_s;
}

/// CPU consumed by the calling OS thread, not elapsed wall time or node-wide
/// CPU. Use only around synchronous work on the same thread. Unsupported
/// targets and clock failures are explicit absence, never a fabricated zero.
pub fn threadCpuNs() ?u64 {
    if (comptime builtin.os.tag != .linux and builtin.os.tag != .macos) return null;
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(.THREAD_CPUTIME_ID, &ts))) {
        .SUCCESS => return std.math.cast(u64, @as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return null,
    }
}

test "monotonic override replaces the calling thread's clock until cleared" {
    if (comptime is_hostless) return;
    const Sim = struct {
        now: u64,
        fn read(ctx: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.now;
        }
    };
    var sim: Sim = .{ .now = 42 };
    const previous = swapMonotonicOverride(.{ .ctx = &sim, .now_ns = Sim.read });
    try std.testing.expect(previous == null);
    try std.testing.expectEqual(@as(u64, 42), monotonicNs());
    try std.testing.expectEqual(@as(u64, 42), authorityNs());
    try std.testing.expectEqual(@as(u64, 0), nowSeconds());
    sim.now = 3 * std.time.ns_per_s;
    try std.testing.expectEqual(@as(u64, 3), nowSeconds());
    try std.testing.expect(hostMonotonicNs() != 3 * std.time.ns_per_s);

    const Other = struct {
        fn run(seen: *u64) void {
            seen.* = monotonicNs();
        }
    };
    var seen: u64 = 0;
    const thread = try std.Thread.spawn(.{}, Other.run, .{&seen});
    thread.join();
    try std.testing.expect(seen != sim.now);

    const installed = swapMonotonicOverride(previous);
    try std.testing.expect(installed != null);
    const before = monotonicNs();
    try std.testing.expect(before != sim.now);
    try std.testing.expect(monotonicNs() >= before);
}

test "thread CPU clock is monotonic where supported" {
    const before = threadCpuNs() orelse return;
    const after = threadCpuNs() orelse return error.TestUnexpectedResult;
    try std.testing.expect(after >= before);
}

pub fn residentBytes() usize {
    if (comptime is_hostless) return 0;

    const usage = std.posix.getrusage(std.posix.rusage.SELF);
    if (usage.maxrss <= 0) return 0;
    const maxrss: usize = @intCast(usage.maxrss);
    return switch (builtin.os.tag) {
        .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos => maxrss,
        .linux => std.math.mul(usize, maxrss, 1024) catch std.math.maxInt(usize),
        else => maxrss,
    };
}
