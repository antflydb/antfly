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

//! Additional workloads for zig build storage-contention-benchmark -Doptimize=ReleaseFast.
const std = @import("std");
const httpx = @import("httpx");
const pins = @import("serverless/lake_snapshot_pins.zig");
const objectstore = @import("objectstore");
const Io = std.Io;

fn micros(io: Io, start: Io.Timestamp) i64 {
    return @intCast(@divTrunc(start.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds(), 1000));
}

test "storage contention benchmark lake renewal scheduling" {
    // One renewal sweep. All owners become runnable together; the first
    // provider takes 40 ms. Each owner uses an independent object store.
    const Worker = struct {
        io: Io,
        gate: Io.Event = .unset,
        start: Io.Timestamp = undefined,
        owners: usize,
        next: std.atomic.Value(usize) = .init(0),
        completion_us: [64]i64 = @splat(0),

        fn renewOne(self: *@This(), i: usize) !void {
            var memory = objectstore.MemoryClient.init(std.heap.smp_allocator);
            defer memory.deinit();
            const store: pins.Store = .{ .client = memory.client(), .bucket = "lake", .prefix = "pin" };
            if (i == 0) try self.io.sleep(.fromMilliseconds(40), .awake);
            _ = try store.acquire(std.heap.smp_allocator, "snapshot", @import("antfly_platform").time.realtimeNs());
            self.completion_us[i] = micros(self.io, self.start);
        }

        fn run(self: *@This(), assigned: ?usize) anyerror!void {
            try self.gate.wait(self.io);
            if (assigned) |i| return self.renewOne(i);
            while (true) {
                const i = self.next.fetchAdd(1, .monotonic);
                if (i >= self.owners) return;
                try self.renewOne(i);
            }
        }
    };
    var threaded = Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(80) });
    defer threaded.deinit();
    const io = threaded.io();
    for ([_]usize{ 8, 32, 64 }) |owners| {
        for ([_]usize{ owners, 1, 4 }) |lanes| {
            var worker: Worker = .{ .io = io, .owners = owners };
            var tasks: [64]Io.Future(anyerror!void) = undefined;
            var started: usize = 0;
            defer for (tasks[0..started]) |*task| {
                task.cancel(io) catch {};
            };
            for (tasks[0..lanes], 0..) |*task, i| {
                task.* = try io.concurrent(Worker.run, .{ &worker, if (lanes == owners) i else null });
                started += 1;
            }
            worker.start = Io.Timestamp.now(io, .awake);
            worker.gate.set(io);
            for (tasks[0..started]) |*task| try task.await(io);
            for (worker.completion_us[0..owners]) |us| try std.testing.expect(us > 0);
            std.debug.print("renewal owners={} tasks={} slow_us={} last_healthy_us={}\n", .{ owners, lanes, worker.completion_us[0], std.mem.max(i64, worker.completion_us[1..owners]) });
        }
    }
}

test "storage contention benchmark HTTP response deadlines" {
    const io = std.testing.io;
    // Pace real socket reads so a large HTTP/1 response needs many writes.
    const Peer = struct {
        fn read(sock: *httpx.Socket) !usize {
            var buf: [4096]u8 = undefined;
            var bytes: usize = 0;
            while (true) {
                const n = try sock.recv(&buf);
                if (n == 0) return bytes;
                bytes += n;
                try sock.io.sleep(.fromMilliseconds(3), .awake);
            }
        }
    };
    const payload: [256 * 1024]u8 = @splat('x');
    for ([_]bool{ false, true }) |absolute| {
        var listener = try httpx.socket.TcpListener.init(.{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, io);
        defer listener.deinit();
        var client = try httpx.Socket.connect(listener.getLocalAddress(), io);
        defer client.close();
        var peer = try listener.accept();
        defer peer.socket.close();
        client.enableNativeTimeouts();
        try client.setSendTimeout(50);
        try std.posix.setsockopt(client.handle, std.posix.SOL.SOCKET, std.posix.SO.SNDBUF, std.mem.asBytes(&@as(c_int, 8192)));
        var reader = try io.concurrent(Peer.read, .{&peer.socket});
        defer _ = reader.cancel(io) catch {};
        const start = Io.Timestamp.now(io, .awake);
        if (absolute) client.setRequestDeadline(httpx.common.milliTimestamp(io) + 50);
        var timed_out = false;
        // Use ordinary HTTP chunk-sized writes, just as a streaming response would.
        var offset: usize = 0;
        while (offset < payload.len) : (offset += 4096) {
            client.sendAll(payload[offset..][0..4096]) catch |err| {
                if (err != error.Timeout) return err;
                timed_out = true;
                break;
            };
            try io.sleep(.fromMilliseconds(2), .awake);
        }
        const elapsed = micros(io, start);
        try client.shutdownWrite();
        const bytes = try reader.await(io);
        try std.testing.expectEqual(absolute, timed_out);
        if (timed_out) {
            // The final sendAll may have transmitted part of the last chunk.
            try std.testing.expect(bytes >= offset and bytes <= offset + 4096);
        } else try std.testing.expectEqual(offset, bytes);
        std.debug.print("H1 absolute={} elapsed_us={} received={} timeout={}\n", .{ absolute, elapsed, bytes, timed_out });
    }

    // Drive the actual inline H2 credit loop. A peer sends sibling data and
    // grants a byte each turn. The comparison carries a single response deadline.
    const Writer = struct {
        bytes: usize = 0,
        pub fn writeAll(self: *@This(), data: []const u8) !void {
            self.bytes += data.len;
        }
    };
    const PeerCredit = struct {
        deadline: ?i64,
        siblings: usize = 0,
        pub fn readForCredit(self: *@This(), conn: *httpx.H2Connection, writer: *Writer, _: Io.Timeout) !void {
            try conn.io.sleep(.fromMilliseconds(8), .awake);
            try conn.writeData(writer, 3, "ok", false);
            self.siblings += 1;
            if (self.deadline) |end| if (httpx.common.milliTimestamp(conn.io) >= end) return error.Timeout;
            try conn.stream_manager.getStream(1).?.updateSendWindow(1);
        }
    };
    for ([_]bool{ false, true }) |absolute| {
        var conn = httpx.H2Connection.initServer(std.testing.allocator, io);
        defer conn.deinit();
        (try conn.stream_manager.getOrCreateStream(1)).send_window = 0;
        _ = try conn.stream_manager.getOrCreateStream(3);
        conn.send_window_timeout = .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(50) } };
        var peer: PeerCredit = .{ .deadline = if (absolute) httpx.common.milliTimestamp(io) + 50 else null };
        var writer: Writer = .{};
        const start = Io.Timestamp.now(io, .awake);
        const result = conn.writeDataWithCredit(&writer, 1, "0123456789abcdef", true, &peer);
        if (absolute) try std.testing.expectError(error.Timeout, result) else try result;
        try conn.writeData(&writer, 3, "done", true);
        std.debug.print("H2 absolute={} elapsed_us={} sibling_writes={}\n", .{ absolute, micros(io, start), peer.siblings + 1 });
    }
    var stalled = httpx.H2Connection.initServer(std.testing.allocator, io);
    defer stalled.deinit();
    (try stalled.stream_manager.getOrCreateStream(1)).send_window = 0;
    _ = try stalled.stream_manager.getOrCreateStream(3);
    stalled.send_window_timeout = .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(50) } };
    const Stalled = struct {
        fn write(conn: *httpx.H2Connection, entered: *Io.Event) !void {
            var writer: Writer = .{};
            conn.write_mutex.lockUncancelable(conn.io);
            defer conn.write_mutex.unlock(conn.io);
            entered.set(conn.io);
            try conn.writeDataBlocking(&writer, 1, "stalled", true);
        }
    };
    var entered: Io.Event = .unset;
    const begin = Io.Timestamp.now(io, .awake);
    var task = try io.concurrent(Stalled.write, .{ &stalled, &entered });
    defer task.cancel(io) catch {};
    try entered.wait(io);
    var sibling: Writer = .{};
    {
        stalled.write_mutex.lockUncancelable(io);
        defer stalled.write_mutex.unlock(io);
        try stalled.writeDataBlocking(&sibling, 3, "ok", false);
    }
    const sibling_us = micros(io, begin);
    try std.testing.expectError(error.Timeout, task.await(io));
    try stalled.writeData(&sibling, 3, "done", true);
    try std.testing.expectEqual(@as(usize, 24), sibling.bytes);
    std.debug.print("H2 no_credit elapsed_us={} sibling_first_us={}\n", .{ micros(io, begin), sibling_us });
}
