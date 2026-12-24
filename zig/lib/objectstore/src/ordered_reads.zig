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

//! Parallel ranged reads whose bodies are consumed one at a time, in order.

const std = @import("std");
const client_mod = @import("client.zig");
const parallel = @import("parallel.zig");
const transfer = @import("transfer.zig");
const types = @import("types.zig");

pub const Read = struct {
    key: []const u8,
    /// Pins the read to one version of the object.
    etag: []const u8,
    offset: u64,
    /// Zero yields an empty body without a request.
    length: u64,
};

const max_window = 32;

/// Calls `context.consume(index, body)` for every read, in order and never
/// concurrently. Bodies held at a time stay within the transfer memory budget,
/// unless a single read is larger.
pub fn forEach(store: *client_mod.Client, bucket: []const u8, reads: []const Read, cancellation: ?types.CancellationToken, context: anytype) !void {
    var start: usize = 0;
    while (start < reads.len) {
        var end = start + 1;
        var bytes = reads[start].length;
        while (end < reads.len and end - start < max_window) : (end += 1) {
            bytes = std.math.add(u64, bytes, reads[end].length) catch break;
            if (bytes > transfer.memory_budget) break;
        }
        var window: Window(@TypeOf(context)) = .{ .store = store, .bucket = bucket, .reads = reads[start..end], .first = start, .context = context };
        defer window.deinit();
        try parallel.forEach(&window, .{
            .alloc = store.allocator,
            .io = store.fanOutIo(),
            .count = end - start,
            .cancellation = cancellation,
        });
        start = end;
    }
}

fn Window(comptime Context: type) type {
    return struct {
        store: *client_mod.Client,
        bucket: []const u8,
        reads: []const Read,
        first: usize,
        context: Context,
        mutex: std.atomic.Mutex = .unlocked,
        results: [max_window]?types.GetResult = @splat(null),
        next: usize = 0,
        /// One worker consumes while the others keep fetching.
        consuming: bool = false,

        fn deinit(self: *@This()) void {
            for (&self.results) |*slot| if (slot.*) |*result| result.deinit(self.store.allocator);
        }

        pub fn run(self: *@This(), index: usize, _: []u8, cancellation: ?types.CancellationToken) !void {
            const read = self.reads[index];
            if (cancellation) |token| try token.check();
            var result: types.GetResult = if (read.length == 0) .{
                .body = &.{},
                .metadata = .{ .bucket = &.{}, .key = &.{}, .content_length = 0 },
            } else try self.store.getObject(self.bucket, read.key, .{
                .range = .{ .offset = read.offset, .length = read.length },
                .if_match_etag = read.etag,
                .skip_metadata_probe = true,
                // Some gateways ignore Range. Keep every body bounded anyway.
                .max_response_bytes = std.math.cast(usize, read.length) orelse return error.ResponseTooLarge,
                .cancellation = cancellation,
            });
            if (result.body.len != read.length) {
                result.deinit(self.store.allocator);
                return error.ShortObjectRead;
            }
            self.lock();
            self.results[index] = result;
            if (self.consuming) return self.mutex.unlock();
            self.consuming = true;
            while (self.next < self.reads.len) {
                var ready = self.results[self.next] orelse break;
                self.results[self.next] = null;
                const at = self.next;
                self.next += 1;
                self.mutex.unlock();
                defer ready.deinit(self.store.allocator);
                // On failure `consuming` stays set, so nothing later is consumed.
                if (cancellation) |token| try token.check();
                try self.context.consume(self.first + at, ready.body);
                self.lock();
            }
            self.consuming = false;
            self.mutex.unlock();
        }

        fn lock(self: *@This()) void {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        }
    };
}

const TestStore = struct {
    io: std.Io,
    fail_at: ?u64 = null,
    active: std.atomic.Value(usize) = .init(0),
    peak: std.atomic.Value(usize) = .init(0),

    const concurrent_vtable: client_mod.Client.VTable = blk: {
        var result: client_mod.Client.VTable = undefined;
        result.get_object = get;
        result.supports_concurrent_requests = true;
        result.request_io = requestIo;
        break :blk result;
    };

    fn requestIo(raw: *anyopaque) ?std.Io {
        const self: *TestStore = @ptrCast(@alignCast(raw));
        return self.io;
    }

    /// Each body repeats its offset. Earlier ranges take longer to arrive.
    fn get(raw: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const u8, opts: types.GetOptions) !types.GetResult {
        const self: *TestStore = @ptrCast(@alignCast(raw));
        _ = self.peak.fetchMax(self.active.fetchAdd(1, .monotonic) + 1, .monotonic);
        defer _ = self.active.fetchSub(1, .monotonic);
        const range = opts.range.?;
        try self.io.sleep(.fromMilliseconds(@intCast(8 - 2 * (range.offset % 4))), .awake);
        if (self.fail_at == range.offset) return error.PreconditionFailed;
        const body = try alloc.alloc(u8, @intCast(range.length.?));
        errdefer alloc.free(body);
        @memset(body, @intCast(range.offset));
        const bucket = try alloc.dupe(u8, "b");
        errdefer alloc.free(bucket);
        return .{ .body = body, .metadata = .{ .bucket = bucket, .key = try alloc.dupe(u8, "k"), .content_length = body.len } };
    }
};

const TestSink = struct {
    next: usize = 0,
    fail_at: ?usize = null,

    pub fn consume(self: *TestSink, index: usize, body: []const u8) !void {
        try std.testing.expectEqual(self.next, index);
        if (self.fail_at == index) return error.ExpectedFailure;
        self.next += 1;
        try std.testing.expectEqual(index % 5, body.len);
        for (body) |byte| try std.testing.expectEqual(index, byte);
    }
};

test "ordered reads fetch in parallel and consume in order" {
    const alloc = std.testing.allocator;
    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    var reads: [70]Read = undefined;
    for (&reads, 0..) |*read, index| read.* = .{ .key = "k", .etag = "e", .offset = index, .length = index % 5 };

    var fake: TestStore = .{ .io = threaded.io() };
    var store: client_mod.Client = .{ .allocator = alloc, .ptr = &fake, .vtable = &TestStore.concurrent_vtable };
    var sink: TestSink = .{};
    try forEach(&store, "b", &reads, null, &sink);
    try std.testing.expectEqual(reads.len, sink.next);
    try std.testing.expect(fake.peak.load(.monotonic) > 1);

    // Nothing after a failed read or a failed consumer is consumed.
    fake.fail_at = 41;
    sink = .{};
    try std.testing.expectError(error.PreconditionFailed, forEach(&store, "b", &reads, null, &sink));
    try std.testing.expect(sink.next <= 41);
    fake.fail_at = null;
    sink = .{ .fail_at = 6 };
    try std.testing.expectError(error.ExpectedFailure, forEach(&store, "b", &reads, null, &sink));
    try std.testing.expectEqual(6, sink.next);

    var signal: std.atomic.Value(bool) = .init(true);
    sink = .{};
    try std.testing.expectError(error.Canceled, forEach(&store, "b", &reads, .fromAtomic(&signal), &sink));
    try std.testing.expectEqual(0, sink.next);
}
