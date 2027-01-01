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

//! Opt-in phase correlation for a single-shard foreground write benchmark.
//! Match the smallest document key across process and routing boundaries.
//! The driver uses disjoint keys and never retries a batch.
const std = @import("std");
const platform = @import("antfly_platform");
var enabled_cache = std.atomic.Value(u8).init(0);
var append_sync_cache = std.atomic.Value(u8).init(0);
threadlocal var current: ?u64 = null;
threadlocal var activity: []const u8 = "storage";
var sequence = platform.atomic.Value(u64).init(1);

pub fn nextId() u64 {
    return sequence.fetchAdd(1, .monotonic);
}

/// An open-profile close attempt shares a single ID across the wrapper,
/// core and index owners. Unprofiled cleanup never reads the clock.
pub fn closePhase(id: u64, comptime step: []const u8) void {
    if (id != 0) std.log.info("antfly_close phase={s} at_ns={d} close_id={d}", .{ step, platform.time.monotonicNs(), id });
}

pub fn currentBatch() ?u64 {
    return current;
}

pub fn currentActivity() []const u8 {
    return if (current != null) "batch" else activity;
}

pub fn enterActivity(name: []const u8) []const u8 {
    const previous = activity;
    activity = name;
    return previous;
}

pub fn enabled() bool {
    return flag(&enabled_cache, "ANTFLY_BENCH_WRITE_STALL_TRACE");
}

fn flag(cache: *std.atomic.Value(u8), comptime name: [*:0]const u8) bool {
    var cached = cache.load(.monotonic);
    if (cached == 0) {
        cached = if (platform.env.getenvBool(name)) 2 else 1;
        cache.store(cached, .monotonic);
    }
    return cached == 2;
}

/// Measure the file sync itself, including waits in the I/O implementation.
/// The hosted comparison collects these in separate diagnostic trials. Emit
/// no paths or keys, and leave the normal append path free of clock reads.
pub fn syncAppend(file: std.Io.File, io: std.Io) !void {
    if (!flag(&append_sync_cache, "ANTFLY_BENCH_APPEND_SYNC_TRACE")) return file.sync(io);
    const start = platform.time.monotonicNs();
    const result = file.sync(io);
    const elapsed = platform.time.monotonicNs() -| start;
    const ok: u8 = if (result) |_| 1 else |_| 0;
    // ReleaseFast can compile out informational logging. Write a single
    // complete record after taking the end timestamp, even on sync failure.
    std.debug.print("antfly_append_sync ns={d} ok={d}\n", .{ elapsed, ok });
    return result;
}

pub fn batch(writes: anytype) ?u64 {
    if (writes.len == 0 or !enabled()) return null;
    var first = writes[0].key;
    for (writes[1..]) |write| if (std.mem.order(u8, write.key, first) == .lt) {
        first = write.key;
    };
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(first, &hash, .{});
    return std.mem.readInt(u64, hash[0..8], .big);
}

pub fn enter(id: ?u64) ?u64 {
    const previous = current;
    current = id;
    return previous;
}

pub fn phase(id: ?u64, comptime name: []const u8) void {
    if (id) |value| std.log.info("antfly_stall_phase batch={d} phase={s} at_ns={d}", .{ value, name, platform.time.monotonicNs() });
}

pub fn sourcePhase(comptime name: []const u8) void {
    phase(current, name);
}

/// Distinguish contention before a batch exists from a slow admitted write.
/// Rate limit each site independently so a hot redelivery loop cannot turn
/// the tracing sink into a second bottleneck.
pub fn deferred(comptime stage: []const u8, lock: u64, index: u64) void {
    deferredWithState(stage, lock, index, 0, false, 0, 0);
}

pub fn deferredWithState(comptime stage: []const u8, lock: u64, index: u64, readers: usize, writer: bool, waiting_writers: u64, priority_readers: u64) void {
    if (!enabled()) return;
    const Site = struct {
        var next = platform.atomic.Value(u64).init(0);
        const label = stage;
    };
    const now = platform.time.monotonicNs();
    const due = Site.next.load(.monotonic);
    if (now < due or Site.next.cmpxchgStrong(due, now +| std.time.ns_per_s, .monotonic, .monotonic) != null) return;
    std.log.info("antfly_stall_deferred stage={s} lock={d} index={d} batch={?d} at_ns={d} readers={d} writer={} waiting_writers={d} priority_readers={d}", .{
        Site.label, lock, index, currentBatch(), now, readers, writer, waiting_writers, priority_readers,
    });
}
