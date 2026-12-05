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

test "storage contention benchmark filesystem object digest" {
    const a = std.heap.smp_allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    var fs = try objectstore.FilesystemClient.initWithIo(a, path, io);
    defer fs.deinit();
    var client = fs.client();
    try client.makeBucket("bench");
    const body = try a.alloc(u8, 4 << 20);
    defer a.free(body);
    @memset(body, 27);
    const Worker = struct {
        fn write(shared: *objectstore.Client, start: *Io.Event, key: []const u8, data: []const u8, stale: bool) anyerror!void {
            try start.wait(std.testing.io);
            for (0..4) |_| {
                const result = shared.putObject("bench", key, data, .{ .if_match_etag = if (stale) "stale" else null });
                if (stale) {
                    try std.testing.expectError(error.PreconditionFailed, result);
                } else {
                    var written = try result;
                    written.deinit(shared.allocator);
                }
            }
        }
    };
    const keys = [_][]const u8{ "a", "b", "c", "d" };
    for (keys) |key| {
        var seed = try client.putObject("bench", key, "seed", .{});
        seed.deinit(a);
    }
    for ([_]usize{ 4096, body.len }) |size| {
        for ([_]bool{ false, true }) |shared| {
            for ([_]bool{ false, true }) |stale| {
                var samples: [5]i64 = undefined;
                for (&samples) |*duration| {
                    var gate: Io.Event = .unset;
                    var futures: [4]Io.Future(anyerror!void) = undefined;
                    var started: usize = 0;
                    defer for (futures[0..started]) |*task| {
                        _ = task.cancel(io) catch {};
                    };
                    for (&futures, keys) |*task, key| {
                        task.* = try io.concurrent(Worker.write, .{ &client, &gate, if (shared) keys[0] else key, body[0..size], stale });
                        started += 1;
                    }
                    const start = Io.Timestamp.now(io, .awake);
                    gate.set(io);
                    for (&futures) |*task| try task.await(io);
                    duration.* = micros(io, start);
                }
                std.mem.sort(i64, &samples, {}, std.sort.asc(i64));
                std.debug.print("fs-put bytes={d} same_key={} stale={} puts=16 median_us={d}\n", .{ size, shared, stale, samples[2] });
            }
        }
    }
}

test "storage contention benchmark graph export sort" {
    const graph = @import("serverless/graph_segment/builder.zig");
    const cancel = @import("antfly_cancellation").CancellationToken;
    const a = std.heap.smp_allocator;
    const io = std.testing.io;
    var signal = std.atomic.Value(bool).init(false);
    for ([_]bool{ false, true }) |hub| {
        var builder = graph.Builder{ .alloc = a };
        defer builder.deinit();
        for (0..8192) |i| {
            var buf: [32]u8 = undefined;
            const label = try std.fmt.bufPrint(&buf, "node{d}", .{(i * 7919) % 8192});
            if (hub) try builder.addEdge("hub", label, "link", 1, null) else try builder.addNode(label);
        }
        const expected = try builder.encodeAlloc(64 << 20, .none);
        defer a.free(expected);
        var reversed = graph.Builder{ .alloc = a };
        defer reversed.deinit();
        for (0..8192) |i| {
            var buf: [32]u8 = undefined;
            const label = try std.fmt.bufPrint(&buf, "node{d}", .{((8191 - i) * 7919) % 8192});
            if (hub) try reversed.addEdge("hub", label, "link", 1, null) else try reversed.addNode(label);
        }
        const reverse_bytes = try reversed.encodeAlloc(64 << 20, .fromAtomic(&signal));
        defer a.free(reverse_bytes);
        try std.testing.expectEqualSlices(u8, expected, reverse_bytes);
        for ([_]cancel{ .none, .fromAtomic(&signal) }, 0..) |token, variant| {
            var samples: [9]i64 = undefined;
            for (&samples) |*sample| {
                const start = Io.Timestamp.now(io, .awake);
                const bytes = try builder.encodeAlloc(64 << 20, token);
                defer a.free(bytes);
                sample.* = micros(io, start);
                try std.testing.expectEqualSlices(u8, expected, bytes);
            }
            std.mem.sort(i64, &samples, {}, std.sort.asc(i64));
            std.debug.print("graph-export hub={} active={d} median_us={d} bytes={d}\n", .{ hub, variant, samples[4], expected.len });
        }
    }
}

test "storage contention benchmark SQL leased output" {
    const src = @import("antfly_local_sources");
    const Fixture = struct {
        payload: []u8,
        distinct: bool,
        fn check(_: *anyopaque) !void {}
        fn produce(pipe: *src.sql_parallel_output.Pipe, values: src.sql_execution_batch.Batch, keys: src.sql_execution_batch.Batch, ids: []const u64) anyerror!void {
            pipe.appendBatch(values, keys, ids) catch |err| {
                pipe.finish(err);
                return err;
            };
            pipe.finish(null);
        }
        fn json(raw: *anyopaque, row: usize, _: usize) !?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const start = if (self.distinct) row * 65536 else 0;
            return self.payload[start..][0..65536];
        }
        fn cell(_: *anyopaque, _: std.mem.Allocator, _: usize, _: usize) !src.sql_scalar.Datum {
            return error.UnexpectedScalarMaterialization;
        }
    };
    const a = std.heap.smp_allocator;
    const io = std.testing.io;
    const payload = try a.alloc(u8, 8 * 65536);
    defer a.free(payload);
    for (0..8) |row| {
        const part = payload[row * 65536 ..][0..65536];
        @memset(part, @as(u8, 'a') + @as(u8, @intCast(row)));
        part[0] = '"';
        part[part.len - 1] = '"';
    }
    for ([_]bool{ false, true }) |distinct| {
        var fixture: Fixture = .{ .payload = payload, .distinct = distinct };
        // The spill manager serializes access to its backing allocator.
        var meter = std.testing.FailingAllocator.init(a, .{});
        var manager: src.sql_spill.Manager = .{ .alloc = meter.allocator(), .io = io, .context = &fixture, .checkpoint = Fixture.check };
        defer manager.deinit();
        const values: src.sql_execution_batch.Batch = .{ .reader = .{ .ptr = &fixture, .read = Fixture.cell, .read_json = Fixture.json, .count = 8, .width = 1 } };
        const keys: [8][]const src.sql_scalar.Datum = @splat(&.{});
        const ids: [8]u64 = @splat(0);
        var times: [31]i64 = undefined;
        for (&times) |*us| {
            const pipe = try src.sql_parallel_output.Pipe.create(&manager, 4 << 20);
            defer pipe.close();
            const start = Io.Timestamp.now(io, .awake);
            var producer = try io.concurrent(Fixture.produce, .{ pipe, values, .{ .rows = &keys }, &ids });
            defer {
                pipe.stop();
                producer.cancel(io) catch {};
            }
            var rows: usize = 0;
            while (try pipe.nextBatch(8)) |view| {
                rows += view.count;
                view.deinit();
            }
            try producer.await(io);
            us.* = micros(io, start);
            try std.testing.expectEqual(@as(usize, 8), rows);
            if (distinct) {
                try std.testing.expect(pipe.json_hash_bytes >= 8 * 65536);
            } else try std.testing.expectEqual(@as(usize, 65536), pipe.json_hash_bytes);
        }
        std.mem.sort(i64, &times, {}, std.sort.asc(i64));
        std.debug.print("leased-output distinct={} rows=8 cell_bytes=65536 median_us={d} allocs_per_batch={d} allocated_bytes_per_batch={d}\n", .{ distinct, times[15], meter.allocations / times.len, meter.allocated_bytes / times.len });
    }
}

test "storage contention benchmark pager retirement during dirty I/O" {
    const src = @import("antfly_local_sources");
    const PagerPtr = @typeInfo(@FieldType(src.sql_spill.Manager, "execution_pages")).optional.child;
    const SlowTransfer = struct {
        pager: PagerPtr = undefined,
        armed: std.atomic.Value(bool) = .init(false),
        entered: Io.Event = .unset,

        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.armed.load(.acquire)) return;
            const io = self.pager.manager.io;
            if (self.pager.file_mutex.tryLock()) {
                self.pager.file_mutex.unlock(io);
                return;
            }
            if (self.armed.swap(false, .acq_rel)) {
                self.entered.set(io);
                try io.sleep(.fromMilliseconds(25), .awake);
            }
        }
        fn evict(self: *@This(), id: usize) anyerror!void {
            defer self.entered.set(self.pager.manager.io);
            const lease = try self.pager.pin(id, true);
            lease.release();
        }
    };
    const io = std.testing.io;
    var samples: [9]i64 = undefined;
    for (&samples) |*sample| {
        var delay: SlowTransfer = .{};
        var manager: src.sql_spill.Manager = .{ .alloc = std.heap.smp_allocator, .io = io, .page_residency_bytes = 16384, .context = &delay, .checkpoint = SlowTransfer.check };
        defer manager.deinit();
        const pager = try manager.pager();
        delay.pager = pager;
        const dirty = try pager.create();
        const next = try pager.create();
        const first = try pager.pin(dirty, true);
        first.data[0] = 23;
        first.release();
        delay.armed.store(true, .release);
        var worker = try io.concurrent(SlowTransfer.evict, .{ &delay, next });
        defer worker.cancel(io) catch {};
        try delay.entered.wait(io);
        const start = Io.Timestamp.now(io, .awake);
        pager.retire(dirty);
        sample.* = micros(io, start);
        try worker.await(io);
        try std.testing.expect(!delay.armed.load(.acquire));
        try std.testing.expectEqual(dirty, try pager.create());
        pager.retire(dirty);
        pager.retire(next);
    }
    std.mem.sort(i64, &samples, {}, std.sort.asc(i64));
    std.debug.print("pager-retire dirty_delay_ms=25 median_us={d} max_us={d}\n", .{ samples[4], samples[8] });
}
