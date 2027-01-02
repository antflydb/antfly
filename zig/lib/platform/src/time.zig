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

/// A cooperative simulation runs all of its tasks on one OS thread.
/// Keep native-only clock consumers (including profiling and legacy waits)
/// on that scheduler's timeline. No override exists in production builds.
pub const Simulation = if (builtin.is_test) struct {
    threadlocal var active: ?std.Io = null;
    previous: ?std.Io,

    pub fn enter(io: std.Io) @This() {
        const previous = active;
        active = io;
        return .{ .previous = previous };
    }

    pub fn leave(self: @This()) void {
        active = self.previous;
    }

    /// A linked storage owner is a separate compilation. Only the driver
    /// owns the scheduler and its TLS. Pass scalar samples across the ABI,
    /// never a Zig Io or a pointer to another compilation's vtable.
    pub fn provide() void {
        @export(&serve, .{ .name = clock_symbol, .visibility = .hidden });
    }
} else void;

pub inline fn simulatedIo() ?std.Io {
    return if (comptime builtin.is_test) Simulation.active else null;
}

const clock_symbol = "antfly_vopr_clock_v1";
const linked_simulation = @hasDecl(@import("root"), "vopr_scheduler_clock") and @import("root").vopr_scheduler_clock;
pub const supports_simulation = builtin.is_test or linked_simulation;
const Sample = enum(u8) { awake, boot, real, cpu_thread, sleep, yield_thread };

fn serve(op: Sample, value: *u64) callconv(.c) bool {
    const io = simulatedIo() orelse return false;
    switch (op) {
        .sleep => io.sleep(.fromNanoseconds(value.*), .awake) catch {},
        .yield_thread => {
            const protection = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(protection);
            io.sleep(.fromNanoseconds(value.*), .awake) catch unreachable;
        },
        inline else => |kind| {
            const clock: std.Io.Clock = @field(std.Io.Clock, @tagName(kind));
            value.* = @intCast(@max(0, clock.now(io).nanoseconds));
        },
    }
    return true;
}

inline fn sample(op: Sample, value: *u64) bool {
    if (comptime linked_simulation) return @extern(*const @TypeOf(serve), .{ .name = clock_symbol })(op, value);
    if (comptime builtin.is_test) return serve(op, value);
    return false;
}

pub fn simulatedTime(op: Sample) ?u64 {
    var ns: u64 = 0;
    return if (sample(op, &ns)) ns else null;
}

pub fn simulatedSleep(ns: u64, protect: bool) bool {
    var duration = ns;
    return sample(if (protect) .yield_thread else .sleep, &duration);
}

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
    if (comptime supports_simulation) if (simulatedSleep(ns, false)) return;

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
        if (comptime supports_simulation) if (simulatedSleep(100 * std.time.ns_per_us, true)) return;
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
        if (comptime supports_simulation) if (simulatedSleep(0, true)) return;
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

pub fn monotonicNs() u64 {
    if (comptime supports_simulation) if (simulatedTime(.awake)) |ns| return ns;
    if (comptime is_hostless) {
        if (host_clocks) |clocks| return clocks.monotonic_ns();
        freestanding_counter +%= 1;
        return freestanding_counter;
    }

    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(.MONOTONIC, &ts))) {
        .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return 0,
    }
}

/// Suspend-inclusive authority clock for fail-closed lease deadlines. Linux
/// CLOCK_BOOTTIME advances while a VM/node is suspended; MONOTONIC does not.
/// Other supported platforms fall back to their monotonic clock.
pub fn authorityNs() u64 {
    if (comptime supports_simulation) if (simulatedTime(.boot)) |ns| return ns;
    if (comptime is_hostless) if (host_clocks) |clocks| return clocks.authority_ns();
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
    if (comptime supports_simulation) if (simulatedTime(.real)) |ns| return ns;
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
    if (comptime supports_simulation) if (simulatedTime(.cpu_thread)) |ns| return ns;
    if (comptime builtin.os.tag != .linux and builtin.os.tag != .macos) return null;
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(.THREAD_CPUTIME_ID, &ts))) {
        .SUCCESS => return std.math.cast(u64, @as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return null,
    }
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
