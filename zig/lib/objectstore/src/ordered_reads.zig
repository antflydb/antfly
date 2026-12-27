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

// A failed or cancelled restore can leave fetched bodies waiting for
// an earlier range. The window owns those bytes until release, including
// responses that fail validation before reaching the consumer.
fn release(result: *types.GetResult, alloc: std.mem.Allocator) void {
    std.crypto.secureZero(u8, result.body);
    result.deinit(alloc);
}

pub const Read = struct {
    key: []const u8,
    /// Pins the read to one version of the object. Null is for bytes that the
    /// caller verifies itself, such as against a digest.
    etag: ?[]const u8 = null,
    /// Fails the read with `PreconditionFailed` if the object has another size.
    object_size: ?u64 = null,
    offset: u64,
    /// Zero yields an empty body without a request.
    length: u64,

    fn fetch(self: Read, store: *client_mod.Client, bucket: []const u8, cancellation: ?types.CancellationToken) !types.GetResult {
        if (self.length == 0) return .{
            .body = &.{},
            .metadata = .{ .bucket = &.{}, .key = &.{}, .content_length = 0 },
        };
        var result = store.getObject(bucket, self.key, .{
            .range = .{ .offset = self.offset, .length = self.length },
            .if_match_etag = self.etag,
            .skip_metadata_probe = true,
            // Some gateways ignore Range. Keep every body bounded anyway.
            .max_response_bytes = std.math.cast(usize, self.length) orelse return error.ResponseTooLarge,
            .cancellation = cancellation,
        }) catch |err| {
            // The range starts past the end of an object that shrank.
            if (err == error.InvalidRange and self.object_size != null) return error.PreconditionFailed;
            return err;
        };
        errdefer release(&result, store.allocator);
        if (self.object_size) |expected| {
            if (result.response_range) |range| {
                if (range.offset != self.offset or range.total != expected) return error.PreconditionFailed;
            } else {
                var metadata = try store.statObjectWithOptions(bucket, self.key, .{ .cancellation = cancellation });
                defer metadata.deinit(store.allocator);
                if (metadata.content_length != expected) return error.PreconditionFailed;
            }
        }
        if (result.body.len != self.length) return error.ShortObjectRead;
        return result;
    }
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
            for (&self.results) |*slot| if (slot.*) |*result| release(result, self.store.allocator);
        }

        pub fn run(self: *@This(), index: usize, _: []u8, cancellation: ?types.CancellationToken) !void {
            const read = self.reads[index];
            if (cancellation) |token| try token.check();
            const result = try read.fetch(self.store, self.bucket, cancellation);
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
                defer release(&ready, self.store.allocator);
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
    /// Reported in Content-Range, or only by a metadata request when null.
    total: ?u64 = null,
    stats: std.atomic.Value(usize) = .init(0),

    const concurrent_vtable: client_mod.Client.VTable = blk: {
        var result: client_mod.Client.VTable = undefined;
        result.get_object = get;
        result.stat_object_with_options = stat;
        result.supports_concurrent_requests = true;
        result.request_io = requestIo;
        break :blk result;
    };

    fn requestIo(raw: *anyopaque) ?std.Io {
        const self: *TestStore = @ptrCast(@alignCast(raw));
        return self.io;
    }

    fn stat(raw: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        const self: *TestStore = @ptrCast(@alignCast(raw));
        if (opts.cancellation == null) return error.MissingCancellation;
        _ = self.stats.fetchAdd(1, .monotonic);
        const bucket = try alloc.dupe(u8, "b");
        errdefer alloc.free(bucket);
        return .{ .bucket = bucket, .key = try alloc.dupe(u8, "k"), .content_length = 100 };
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
        const response_range: ?types.ContentRange = if (self.total) |total| .{ .offset = range.offset, .length = body.len, .total = total } else null;
        return .{ .body = body, .response_range = response_range, .metadata = .{ .bucket = bucket, .key = try alloc.dupe(u8, "k"), .content_length = body.len } };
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

test "ordered reads check the object size without a metadata request" {
    const alloc = std.testing.allocator;
    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    var reads: [5]Read = undefined;
    for (&reads, 0..) |*read, index| read.* = .{ .key = "k", .object_size = 100, .offset = index, .length = index };

    var fake: TestStore = .{ .io = threaded.io(), .total = 100 };
    var store: client_mod.Client = .{ .allocator = alloc, .ptr = &fake, .vtable = &TestStore.concurrent_vtable };
    var sink: TestSink = .{};
    try forEach(&store, "b", &reads, null, &sink);
    try std.testing.expectEqual(reads.len, sink.next);
    try std.testing.expectEqual(0, fake.stats.load(.monotonic));

    fake.total = 101;
    sink = .{ .next = 1 };
    try std.testing.expectError(error.PreconditionFailed, forEach(&store, "b", reads[1..], null, &sink));

    // Stores that do not report the size are asked for it.
    var signal: std.atomic.Value(bool) = .init(false);
    fake.total = null;
    sink = .{};
    try forEach(&store, "b", &reads, .fromAtomic(&signal), &sink);
    try std.testing.expectEqual(4, fake.stats.load(.monotonic));
    for (&reads) |*read| read.object_size = 99;
    sink = .{};
    try std.testing.expectError(error.PreconditionFailed, forEach(&store, "b", &reads, .fromAtomic(&signal), &sink));
}
