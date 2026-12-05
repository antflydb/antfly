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

//! A serving request's deadline and cancellation reach object providers through
//! one owner. No inventory or object request may refresh outside that context.
const std = @import("std");
const storage = @import("../../storage/object_storage.zig");
const Allocator = std.mem.Allocator;

/// Reservations include failures and concurrent workers. Retrying cannot turn
/// a selective query into an unbounded speculative scan.
pub const ReadAheadBudget = struct {
    used: @import("antfly_platform").atomic.Value(u64) = .init(0),
    failure_mutex: std.atomic.Mutex = .unlocked,
    failures: [16]?[32]u8 = @splat(null),
    failure_cursor: usize = 0,
    pub fn hasFailure(self: *ReadAheadBudget, key: [32]u8) bool {
        while (!self.failure_mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.failure_mutex.unlock();
        for (self.failures) |entry| if (entry) |value| if (std.mem.eql(u8, &value, &key)) return true;
        return false;
    }
    pub fn recordFailure(self: *ReadAheadBudget, key: [32]u8) void {
        while (!self.failure_mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.failure_mutex.unlock();
        for (&self.failures) |*entry| {
            if (entry.*) |value| {
                if (std.mem.eql(u8, &value, &key)) return;
            } else {
                entry.* = key;
                return;
            }
        }
        self.failures[self.failure_cursor] = key;
        self.failure_cursor = (self.failure_cursor + 1) % self.failures.len;
    }
    pub fn reserve(self: *ReadAheadBudget, bytes: u64) bool {
        const maximum = 8 * 1024 * 1024;
        var used = self.used.load(.monotonic);
        while (bytes <= maximum - used) {
            if (self.used.cmpxchgWeak(used, used + bytes, .monotonic, .monotonic)) |observed| {
                used = observed;
            } else return true;
        }
        return false;
    }
};

/// Request-owned, bounded diagnostics. Workers share atomics, never a request
/// arena or a callback retained by a cache. Elapsed I/O sums may overlap.
pub const IoTrace = struct {
    pub const Snapshot = struct {
        ram_hits: u64 = 0,
        disk_hits: u64 = 0,
        provider_reads: u64 = 0,
        provider_bytes: u64 = 0,
        provider_errors: u64 = 0,
        provider_nanoseconds: u64 = 0,
        peak_inflight: u64 = 0,
        opening_nanoseconds: u64 = 0,
        read_ahead_bytes: u64 = 0,
        map_lookup_nanoseconds: u64 = 0,
        map_provider_reads: u64 = 0,
        map_provider_nanoseconds: u64 = 0,
        map_locator_hits: u64 = 0,
        prefetch_submitted: u64 = 0,
        prefetch_declined: u64 = 0,
        prefetch_queue_nanoseconds: u64 = 0,
        navigation_provider_reads: u64 = 0,
        navigation_provider_nanoseconds: u64 = 0,
        payload_provider_reads: u64 = 0,
        payload_provider_nanoseconds: u64 = 0,
        cache_wait_nanoseconds: u64 = 0,
        decoded_cache_hits: u64 = 0,
        source_peak_inflight: u64 = 0,
        hydration_lane_submitted: u64 = 0,
        hydration_lane_declined: u64 = 0,
        source_provider_reads: u64 = 0,
        source_provider_bytes: u64 = 0,
        source_provider_nanoseconds: u64 = 0,
        source_provider_errors: u64 = 0,
        pub fn add(self: *Snapshot, other: Snapshot) void {
            inline for (@typeInfo(Snapshot).@"struct".field_names) |field| {
                if (comptime std.mem.endsWith(u8, field, "peak_inflight")) @field(self, field) = @max(@field(self, field), @field(other, field)) else @field(self, field) +|= @field(other, field);
            }
        }
        pub fn since(self: Snapshot, before: Snapshot) Snapshot {
            var result: Snapshot = .{};
            inline for (@typeInfo(Snapshot).@"struct".field_names) |field| @field(result, field) = if (comptime std.mem.endsWith(u8, field, "peak_inflight")) @field(self, field) else @field(self, field) -| @field(before, field);
            return result;
        }
    };
    const fields = @typeInfo(Snapshot).@"struct".field_names.len;
    values: [fields]@import("antfly_platform").atomic.Value(u64) = @splat(.init(0)),
    active: @import("antfly_platform").atomic.Value(u64) = .init(0),
    source_active: @import("antfly_platform").atomic.Value(u64) = .init(0),
    read_ahead_budget: ReadAheadBudget = .{},
    /// Composed leaves/refills share their outer request's one allowance.
    read_ahead_shared: ?*ReadAheadBudget = null,
    pub fn readAheadFailed(self: *IoTrace, key: [32]u8) bool {
        return (self.read_ahead_shared orelse &self.read_ahead_budget).hasFailure(key);
    }
    pub fn failReadAhead(self: *IoTrace, key: [32]u8) void {
        (self.read_ahead_shared orelse &self.read_ahead_budget).recordFailure(key);
    }
    pub fn reserveReadAhead(self: *IoTrace, bytes: u64) bool {
        const budget = self.read_ahead_shared orelse &self.read_ahead_budget;
        if (!budget.reserve(bytes)) return false;
        self.add("read_ahead_bytes", bytes);
        return true;
    }
    pub fn add(self: *IoTrace, comptime field: []const u8, value: u64) void {
        inline for (@typeInfo(Snapshot).@"struct".field_names, 0..) |name, i| if (comptime std.mem.eql(u8, field, name)) {
            _ = self.values[i].fetchAdd(value, .monotonic);
            return;
        };
        @compileError("unknown I/O trace counter");
    }
    pub fn snapshot(self: *const IoTrace) Snapshot {
        var result: Snapshot = .{};
        inline for (@typeInfo(Snapshot).@"struct".field_names, 0..) |field, i| @field(result, field) = self.values[i].load(.monotonic);
        return result;
    }
    pub fn beginSource(self: *IoTrace) void {
        const active = self.source_active.fetchAdd(1, .monotonic) + 1;
        inline for (@typeInfo(Snapshot).@"struct".field_names, 0..) |field, i| if (comptime std.mem.eql(u8, field, "source_peak_inflight")) {
            _ = self.values[i].fetchMax(active, .monotonic);
        };
    }
    pub fn endSource(self: *IoTrace) void {
        _ = self.source_active.fetchSub(1, .monotonic);
    }
    pub fn begin(self: *IoTrace) u64 {
        const active = self.active.fetchAdd(1, .monotonic) + 1;
        inline for (@typeInfo(Snapshot).@"struct".field_names, 0..) |field, i| if (comptime std.mem.eql(u8, field, "peak_inflight")) {
            _ = self.values[i].fetchMax(active, .monotonic);
        };
        return @import("antfly_platform").time.monotonicNs();
    }
    pub fn end(self: *IoTrace, start: u64, requests: u64, bytes: u64, failed: bool) void {
        self.endClass(start, requests, bytes, failed, .artifact);
    }
    pub fn endClass(self: *IoTrace, start: u64, requests: u64, bytes: u64, failed: bool, class: IoClass) void {
        const elapsed = @import("antfly_platform").time.monotonicNs() -| start;
        switch (class) {
            .artifact => {},
            .navigation => {
                self.add("navigation_provider_reads", requests);
                self.add("navigation_provider_nanoseconds", elapsed);
            },
            .payload => {
                self.add("payload_provider_reads", requests);
                self.add("payload_provider_nanoseconds", elapsed);
            },
        }
        _ = self.active.fetchSub(1, .monotonic);
        self.add("provider_reads", requests);
        self.add("provider_bytes", bytes);
        self.add("provider_errors", @intFromBool(failed));
        self.add("provider_nanoseconds", @import("antfly_platform").time.monotonicNs() -| start);
    }
};

pub const IoClass = enum { artifact, navigation, payload };
pub const Context = struct {
    io_class: IoClass = .artifact,
    io: ?std.Io = null,
    /// The owner has synchronized the construction allocator of every client
    /// used in this scope. Providers must separately advertise concurrency.
    parallel_object_io: bool = false,
    trace: ?*IoTrace = null,
    deadline_ns: ?u64 = null,
    cancellation: ?storage.CancellationToken = null,
    checkpoint: ?struct { ptr: *anyopaque, check: *const fn (*anyopaque) anyerror!void } = null,
    additional_checkpoint: ?struct { ptr: *anyopaque, check: *const fn (*anyopaque) anyerror!void } = null,
    /// Safe for transport polling, including a canceled child task. Lease
    /// checkpoints may perform I/O and belong only on fallible read boundaries.
    pub fn isCancelled(self: Context) bool {
        if (self.deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return true;
        return if (self.cancellation) |token| token.isCancelled() else false;
    }
    pub fn sha256(self: Context, bytes: []const u8) ![32]u8 {
        if (self.cancellation == null and self.deadline_ns == null and self.checkpoint == null and self.additional_checkpoint == null) {
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
            return digest;
        }
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        var offset: usize = 0;
        while (offset < bytes.len) {
            try self.ensureActive();
            const len = @min(@as(usize, 256 * 1024), bytes.len - offset);
            hash.update(bytes[offset..][0..len]);
            offset += len;
        }
        const digest = hash.finalResult();
        try self.ensureActive();
        return digest;
    }
    pub fn ensureActive(self: Context) !void {
        // The scoped deadline remains precise when an in-flight transport
        // adapter reports that same expiration through a boolean callback.
        if (self.deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.DeadlineExceeded;
        if (self.cancellation) |token| try token.check();
        if (self.checkpoint) |hook| try hook.check(hook.ptr);
        if (self.additional_checkpoint) |hook| try hook.check(hook.ptr);
    }
};

pub const Store = struct {
    base: storage.ObjectStorage,
    context: Context,
    extra_checkpoint: ?struct { ptr: *anyopaque, check: *const fn (*anyopaque) anyerror!void } = null,
    pub fn ensureActive(self: *const Store) !void {
        try self.context.ensureActive();
        if (self.extra_checkpoint) |hook| try hook.check(hook.ptr);
    }
    pub fn client(self: *Store, alloc: Allocator) storage.ObjectStorage {
        return .{ .allocator = alloc, .ptr = self, .vtable = &.{ .deinit = deinit, .bucket_exists = bucketExists, .make_bucket = makeBucket, .put_object = putObject, .get_object = getObject, .get_object_attributes = attributes, .stat_object = statObject, .stat_object_with_options = statObjectWithOptions, .delete_object = deleteObject, .list_objects = listObjects } };
    }
    fn from(raw: *anyopaque) *Store {
        return @ptrCast(@alignCast(raw));
    }
    const Cancellation = struct {
        store: *Store,
        caller: ?storage.CancellationToken,

        fn canceled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.store.context.isCancelled() or
                (if (self.caller) |caller| caller.isCancelled() else false);
        }

        fn token(self: *const @This()) storage.CancellationToken {
            return .{ .ptr = self, .is_cancelled_fn = canceled };
        }

        fn check(self: *const @This()) !void {
            try self.store.ensureActive();
            if (self.caller) |caller| try caller.check();
        }
    };
    fn deinit(_: Allocator, _: *anyopaque) void {}
    fn makeBucket(_: *anyopaque, _: []const u8, _: storage.BucketOptions) !void {
        return error.ExternalLakeReadOnly;
    }
    fn putObject(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: storage.PutOptions) !storage.PutResult {
        return error.ExternalLakeReadOnly;
    }
    fn deleteObject(_: *anyopaque, _: []const u8, _: []const u8, _: storage.DeleteOptions) !void {
        return error.ExternalLakeReadOnly;
    }
    fn bucketExists(raw: *anyopaque, bucket: []const u8, options: storage.BucketOptions) !bool {
        const self = from(raw);
        const combined: Cancellation = .{ .store = self, .caller = options.cancellation };
        try combined.check();
        var opts = options;
        opts.cancellation = combined.token();
        const result = self.base.bucketExistsWithOptions(bucket, opts) catch |err| {
            try combined.check();
            return err;
        };
        try combined.check();
        return result;
    }
    fn getObject(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: storage.GetOptions) !storage.GetResult {
        const self = from(raw);
        const combined: Cancellation = .{ .store = self, .caller = options.cancellation };
        try combined.check();
        var opts = options;
        opts.cancellation = combined.token();
        var base = self.base;
        base.allocator = alloc;
        var result = base.getObject(bucket, key, opts) catch |err| {
            try combined.check();
            return err;
        };
        errdefer result.deinit(alloc);
        try combined.check();
        return result;
    }
    fn statObject(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !storage.ObjectMetadata {
        return statObjectWithOptions(raw, alloc, bucket, key, .{});
    }
    fn statObjectWithOptions(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: @import("objectstore").StatOptions) !storage.ObjectMetadata {
        const self = from(raw);
        const combined: Cancellation = .{ .store = self, .caller = options.cancellation };
        try combined.check();
        var opts = options;
        opts.cancellation = combined.token();
        var base = self.base;
        base.allocator = alloc;
        var result = base.statObjectWithOptions(bucket, key, opts) catch |err| {
            try combined.check();
            return err;
        };
        errdefer result.deinit(alloc);
        try combined.check();
        return result;
    }
    fn attributes(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !storage.ObjectAttributes {
        const self = from(raw);
        try self.ensureActive();
        var base = self.base;
        base.allocator = alloc;
        var result = try base.getObjectAttributes(bucket, key);
        errdefer result.deinit(alloc);
        try self.ensureActive();
        return result;
    }
    fn listObjects(raw: *anyopaque, alloc: Allocator, bucket: []const u8, options: storage.ListOptions) !storage.ListResult {
        const self = from(raw);
        const combined: Cancellation = .{ .store = self, .caller = options.cancellation };
        try combined.check();
        var opts = options;
        opts.cancellation = combined.token();
        var base = self.base;
        base.allocator = alloc;
        var result = base.listObjects(bucket, opts) catch |err| {
            try combined.check();
            return err;
        };
        errdefer result.deinit(alloc);
        try combined.check();
        return result;
    }
};

test "external lake object requests reject cancellation and expired deadlines before I/O" {
    const alloc = std.testing.allocator;
    var memory = storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var signal = std.atomic.Value(bool).init(true);
    var store: Store = .{ .base = memory.client(), .context = .{ .cancellation = storage.CancellationToken.fromAtomic(&signal) } };
    var client = store.client(alloc);
    try std.testing.expectError(error.Canceled, client.getObject("bucket", "part", .{}));
    try std.testing.expectError(error.Canceled, client.listObjects("bucket", .{}));
    signal.store(false, .release);
    store.context.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, client.statObject("bucket", "part"));
}

test "external lake bounded window profiles deadline identity survives flattened transport cancellation" {
    const Bool = struct {
        fn canceled(_: *const anyopaque) bool {
            return true;
        }
    };
    var state: u8 = 0;
    const expired: Context = .{ .deadline_ns = 1, .cancellation = storage.CancellationToken.fromCallback(&state, Bool.canceled) };
    try std.testing.expectError(error.DeadlineExceeded, expired.ensureActive());
    const canceled_context: Context = .{ .cancellation = expired.cancellation };
    try std.testing.expectError(error.Canceled, canceled_context.ensureActive());
}

test "external lake opening I/O traces separate request traffic and overlapping reads" {
    var first: IoTrace = .{};
    var second: IoTrace = .{};
    const left = first.begin();
    const right = first.begin();
    first.end(left, 1, 12, false);
    first.end(right, 1, 0, true);
    first.add("disk_hits", 1);
    const before = first.snapshot();
    try std.testing.expectEqual(@as(u64, 2), before.peak_inflight);
    try std.testing.expectEqual(@as(u64, 2), before.provider_reads);
    try std.testing.expectEqual(@as(u64, 1), before.provider_errors);
    try std.testing.expectEqual(@as(u64, 12), before.provider_bytes);
    try std.testing.expectEqual(@as(u64, 0), second.snapshot().provider_reads);
    first.add("ram_hits", 1);
    const delta = first.snapshot().since(before);
    try std.testing.expectEqual(@as(u64, 1), delta.ram_hits);
    try std.testing.expectEqual(@as(u64, 0), delta.provider_reads);
    var merged: IoTrace.Snapshot = .{};
    merged.add(before);
    merged.add(delta);
    try std.testing.expectEqual(@as(u64, 2), merged.peak_inflight);
}

test "external lake read ahead reservations are bounded across retries and readers" {
    var trace: IoTrace = .{};
    for (0..8) |_| try std.testing.expect(trace.reserveReadAhead(1024 * 1024));
    try std.testing.expect(!trace.reserveReadAhead(1));
    try std.testing.expect(!trace.reserveReadAhead(std.math.maxInt(u64)));
    try std.testing.expectEqual(@as(u64, 8 * 1024 * 1024), trace.snapshot().read_ahead_bytes);
    var fresh: IoTrace = .{};
    try std.testing.expect(fresh.reserveReadAhead(1));
    var shared: ReadAheadBudget = .{};
    {
        trace.read_ahead_shared = &shared;
        fresh.read_ahead_shared = &shared;
        try std.testing.expect(trace.reserveReadAhead(7 * 1024 * 1024));
        try std.testing.expect(fresh.reserveReadAhead(1024 * 1024));
        try std.testing.expect(!trace.reserveReadAhead(1));
        try std.testing.expect(!fresh.reserveReadAhead(1));
        trace.failReadAhead(@splat(42));
        try std.testing.expect(fresh.readAheadFailed(@splat(42)));
        var independent: IoTrace = .{};
        try std.testing.expect(!independent.readAheadFailed(@splat(42)));
    }
}

test "external lake read ahead transport polling never invokes fallible lease checkpoints" {
    const a = std.testing.allocator;
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var calls: usize = 0;
    const Hook = struct {
        fn check(raw: *anyopaque) !void {
            const value: *usize = @ptrCast(@alignCast(raw));
            value.* += 1;
        }
    };
    const context: Context = .{ .checkpoint = .{ .ptr = &calls, .check = Hook.check } };
    try std.testing.expect(!context.isCancelled());
    var store: Store = .{ .base = memory.client(), .context = context, .extra_checkpoint = .{ .ptr = &calls, .check = Hook.check } };
    const combined: Store.Cancellation = .{ .store = &store, .caller = null };
    try std.testing.expect(!combined.token().isCancelled());
    try std.testing.expectEqual(@as(usize, 0), calls);
    try store.ensureActive();
    try std.testing.expectEqual(@as(usize, 2), calls);
    var expired = context;
    expired.deadline_ns = 0;
    try std.testing.expect(expired.isCancelled());
    try std.testing.expectError(error.DeadlineExceeded, expired.ensureActive());
    try std.testing.expectEqual(@as(usize, 2), calls);
}

test "external lake metadata honors caller cancellation separately from the query" {
    const a = std.testing.allocator;
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    const Transport = struct {
        signal: *std.atomic.Value(bool),
        saw_cancel: bool = false,

        fn poll(raw: *anyopaque, token: ?storage.CancellationToken) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.signal.store(true, .release);
            self.saw_cancel = token.?.isCancelled();
        }
        fn bucket(raw: *anyopaque, _: []const u8, opts: storage.BucketOptions) !bool {
            poll(raw, opts.cancellation);
            return true;
        }
        fn stat(raw: *anyopaque, _: Allocator, _: []const u8, _: []const u8, opts: @import("objectstore").StatOptions) !storage.ObjectMetadata {
            poll(raw, opts.cancellation);
            return error.ObjectNotFound;
        }
        fn list(raw: *anyopaque, _: Allocator, _: []const u8, opts: storage.ListOptions) !storage.ListResult {
            poll(raw, opts.cancellation);
            return error.ObjectNotFound;
        }
    };
    var query_signal = std.atomic.Value(bool).init(false);
    var caller_signal = std.atomic.Value(bool).init(false);
    const caller = storage.CancellationToken.fromAtomic(&caller_signal);
    var base = memory.client();
    var vtable = base.vtable.*;
    vtable.bucket_exists = Transport.bucket;
    vtable.stat_object_with_options = Transport.stat;
    vtable.list_objects = Transport.list;
    base.vtable = &vtable;
    var transport: Transport = .{ .signal = &caller_signal };
    base.ptr = &transport;
    var store: Store = .{ .base = base, .context = .{ .cancellation = storage.CancellationToken.fromAtomic(&query_signal) } };
    var client = store.client(a);
    for ([_]*std.atomic.Value(bool){ &caller_signal, &query_signal }) |signal| {
        transport.signal = signal;
        for (0..3) |method| {
            transport.saw_cancel = false;
            switch (method) {
                0 => try std.testing.expectError(error.Canceled, client.bucketExistsWithOptions("bucket", .{ .cancellation = caller })),
                1 => try std.testing.expectError(error.Canceled, client.statObjectWithOptions("bucket", "part", .{ .cancellation = caller })),
                else => try std.testing.expectError(error.Canceled, client.listObjects("bucket", .{ .cancellation = caller })),
            }
            try std.testing.expect(transport.saw_cancel);
            signal.store(false, .release);
        }
    }
    store.base = memory.client();
    _ = try client.bucketExistsWithOptions("bucket", .{ .cancellation = caller });
}
