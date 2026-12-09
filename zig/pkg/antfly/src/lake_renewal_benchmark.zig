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

//! Run with zig build remote-lake-renewal-benchmark -Doptimize=ReleaseFast.
//! Supply ANTFLY_LAKE_BENCH_URI=gs://bucket/scratch or s3://bucket/scratch
//! and ordinary provider credentials. The bucket must already exist.
const std = @import("std");
const Opened = @import("antfly_local_sources").serverless_object_store_support.OpenedObjectStore;
const pins = @import("serverless/lake_snapshot_pins.zig");
const clock = @import("antfly_platform").time;
const Io = std.Io;
const a = std.heap.smp_allocator;
const owner_count = 64;
const Mode = enum { prime, measure, verify };

const Owner = struct {
    opened: Opened,
    snapshot: [4]u8,
    deadline: u64 = 0,
    queued_us: i64 = 0,
    finished_us: i64 = 0,
    late: bool = false,

    fn store(self: *Owner) pins.Store {
        return .{ .client = self.opened.client, .bucket = self.opened.bucket, .prefix = self.opened.prefix };
    }
};

const Sweep = struct {
    io: Io,
    owners: []Owner,
    mode: Mode,
    gate: Io.Event = .unset,
    start: Io.Timestamp = undefined,
    next: std.atomic.Value(usize) = .init(0),

    fn elapsed(self: *const Sweep) i64 {
        return @intCast(@divTrunc(self.start.durationTo(Io.Timestamp.now(self.io, .awake)).toNanoseconds(), 1000));
    }

    fn one(self: *Sweep, idx: usize) !void {
        const owner = &self.owners[idx];
        const store = owner.store();
        if (self.mode == .verify) {
            try std.testing.expectEqual(owner.deadline, try store.deadline(a, &owner.snapshot));
            return;
        }
        owner.queued_us = self.elapsed();
        if (self.mode == .measure and idx == 0) try self.io.sleep(.fromMilliseconds(40), .awake);
        const previous = owner.deadline;
        owner.deadline = try store.acquire(a, &owner.snapshot, clock.realtimeNs());
        owner.finished_us = self.elapsed();
        if (self.mode == .measure) {
            // A successful provider write after the old horizon is a missed renewal.
            owner.late = clock.realtimeNs() >= previous;
            try std.testing.expect(owner.deadline > previous);
        }
    }

    fn worker(self: *Sweep, assigned: ?usize) anyerror!void {
        try self.gate.wait(self.io);
        if (assigned) |idx| return self.one(idx);
        while (true) {
            const idx = self.next.fetchAdd(1, .monotonic);
            if (idx >= self.owners.len) return;
            try self.one(idx);
        }
    }

    fn run(io: Io, owners: []Owner, mode: Mode, lanes: usize) !void {
        var sweep: Sweep = .{ .io = io, .owners = owners, .mode = mode };
        var tasks: [owner_count]Io.Future(anyerror!void) = undefined;
        var started: usize = 0;
        defer for (tasks[0..started]) |*task| {
            task.cancel(io) catch {};
        };
        for (tasks[0..lanes], 0..) |*task, i| {
            task.* = try io.concurrent(worker, .{ &sweep, if (lanes == owners.len) i else null });
            started += 1;
        }
        sweep.start = Io.Timestamp.now(io, .awake);
        sweep.gate.set(io);
        for (tasks[0..started]) |*task| task.await(io) catch |err| {
            std.debug.print("remote_renewal mode={s} lanes={} error={s}\n", .{ @tagName(mode), lanes, @errorName(err) });
            return err;
        };
    }
};

fn measure(io: Io, owners: []Owner) !void {
    const policies = [_]usize{ owner_count, 1, 4 };
    for (0..3) |trial| for (0..policies.len) |order| {
        const lanes = policies[(trial + order) % policies.len];
        // Each owner gets its own warm client and previously published pin.
        try Sweep.run(io, owners, .prime, 8);
        try Sweep.run(io, owners, .measure, lanes);
        var healthy: [owner_count - 1]i64 = undefined;
        var max_queue: i64 = 0;
        var missed: usize = @intFromBool(owners[0].late);
        for (owners[1..], &healthy) |owner, *us| {
            us.* = owner.finished_us;
            max_queue = @max(max_queue, owner.queued_us);
            missed += @intFromBool(owner.late);
        }
        std.mem.sort(i64, &healthy, {}, std.sort.asc(i64));
        std.debug.print("remote_renewal trial={} lanes={} owners={} slow_us={} healthy_p50_us={} healthy_p95_us={} last_healthy_us={} max_healthy_queue_us={} missed={}\n", .{
            trial + 1,                                  lanes,                    owners.len, owners[0].finished_us, healthy[healthy.len / 2],
            healthy[(95 * healthy.len + 99) / 100 - 1], healthy[healthy.len - 1], max_queue,  missed,
        });
        try Sweep.run(io, owners, .verify, 8);
    };
}

// The prefix ends in a slash and includes a fresh random run ID. Remove
// individual versions so this also works on versioned qualification buckets.
fn clean(opened: *Opened, prefix: []const u8) !void {
    while (true) {
        var versions = try opened.client.listObjectVersions(opened.bucket, .{ .prefix = prefix });
        defer versions.deinit(a);
        if (versions.entries.len == 0) return;
        for (versions.entries) |entry| {
            if (!std.mem.startsWith(u8, entry.key, prefix)) return error.UnexpectedObjectPrefix;
            try opened.client.deleteObject(opened.bucket, entry.key, .{ .version_id = entry.version_id });
        }
    }
}

test "remote lake renewal benchmark" {
    const env = std.c.getenv("ANTFLY_LAKE_BENCH_URI") orelse return error.MissingBenchmarkUri;
    const base = std.mem.trimEnd(u8, std.mem.span(env), "/");
    if (!std.mem.startsWith(u8, base, "gs://") and !std.mem.startsWith(u8, base, "s3://")) return error.InvalidBenchmarkUri;
    // HTTP setup and cancellation may start additional tasks on this runtime.
    // The independent variable is the number of renewal workers.
    var threaded = Io.Threaded.init(a, .{ .concurrent_limit = .limited(4 * owner_count) });
    defer threaded.deinit();
    const io = threaded.io();
    var nonce: [16]u8 = undefined;
    io.random(&nonce);
    const run_uri = try std.fmt.allocPrint(a, "{s}/renewal-{s}", .{ base, std.fmt.bytesToHex(nonce, .lower) });
    defer a.free(run_uri);
    var owners: [owner_count]Owner = undefined;
    var initialized: usize = 0;
    defer for (owners[0..initialized]) |*owner| owner.opened.deinit();
    for (&owners, 0..) |*owner, idx| {
        owner.* = .{ .opened = try Opened.initRemoteUriWithOptions(a, run_uri, "", .{ .io = io, .ensure_bucket = false }), .snapshot = undefined };
        initialized += 1;
        _ = try std.fmt.bufPrint(&owner.snapshot, "{d:0>4}", .{idx});
    }
    const opened = &owners[0].opened;
    const prefix = try std.fmt.allocPrint(a, "{s}/", .{opened.prefix});
    defer a.free(prefix);
    std.debug.print("remote_renewal run={s}\n", .{run_uri});
    var before = try opened.client.listObjectVersions(opened.bucket, .{ .prefix = prefix, .max_keys = 1 });
    defer before.deinit(a);
    if (before.entries.len != 0) return error.BenchmarkPrefixAlreadyExists;
    const result = measure(io, &owners);
    try clean(opened, prefix);
    std.debug.print("remote_renewal cleanup=empty\n", .{});
    try result;
}
