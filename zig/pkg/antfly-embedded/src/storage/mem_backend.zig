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
const platform_sync = @import("antfly_platform").sync;
const Allocator = std.mem.Allocator;
const backend_adapter = @import("backend_adapter.zig");
const backend_erased = @import("backend_erased.zig");
const backend_types = @import("backend_types.zig");
const internal_keys = @import("internal_keys.zig");
const ordered = @import("mem_ordered.zig");

const State = struct {
    tree: ordered.Tree = .empty,

    pub fn deinit(self: *State, allocator: Allocator) void {
        self.tree.release(allocator);
        self.* = .{};
    }

    // O(1) snapshot: the persistent tree shares structure with the source, so a
    // transaction starts from the current version without copying it.
    fn clone(self: *const State, allocator: Allocator) !State {
        _ = allocator;
        return .{ .tree = self.tree.snapshot() };
    }

    fn get(self: *const State, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
        return self.tree.get(namespace.name, key) orelse error.NotFound;
    }

    fn put(self: *State, allocator: Allocator, namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
        const next = try self.tree.put(allocator, namespace.name, key, value);
        self.tree.release(allocator);
        self.tree = next;
    }

    fn delete(self: *State, allocator: Allocator, namespace: backend_types.Namespace, key: []const u8) !void {
        const next = try self.tree.remove(allocator, namespace.name, key);
        self.tree.release(allocator);
        self.tree = next;
    }
};

fn sameNamespace(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

fn namespaceOrder(a: ?[]const u8, b: ?[]const u8) std.math.Order {
    if (a == null and b == null) return .eq;
    if (a == null) return .lt;
    if (b == null) return .gt;
    return std.mem.order(u8, a.?, b.?);
}

pub const Options = struct {
    backend: backend_types.OpenOptions = .{},
};

// Reference-counted, immutable-while-shared snapshot of the store. Read
// transactions retain the current snapshot in O(1) instead of cloning the whole
// entry list; a writer clones into a fresh snapshot and publishes it on commit,
// so readers opened beforehand keep observing the snapshot they retained until
// they release it. This keeps snapshot isolation while making reads cheap.
const RcState = struct {
    refs: usize,
    state: State,
};

fn retainState(rc: *RcState) void {
    rc.refs += 1;
}

fn releaseState(allocator: Allocator, rc: *RcState) void {
    rc.refs -= 1;
    if (rc.refs == 0) {
        rc.state.deinit(allocator);
        allocator.destroy(rc);
    }
}

pub const Backend = struct {
    serialized_write_mutex: std.atomic.Mutex = .unlocked,
    allocator: Allocator,
    open_options: backend_types.OpenOptions,
    state: ?*RcState = null,
    writer_open: bool = false,
    mutex: std.atomic.Mutex = .unlocked,

    // Returns the current snapshot, creating an empty one on first use. Must be
    // called with the backend mutex held.
    fn ensureStateLocked(self: *Backend) !*RcState {
        if (self.state) |rc| return rc;
        const rc = try self.allocator.create(RcState);
        rc.* = .{ .refs = 1, .state = .{} };
        self.state = rc;
        return rc;
    }

    // The outer DocStore gate queues compound operations. Direct and bound
    // store users also need one writer across all views of this snapshot.
    fn openSnapshotLocked(self: *Backend, read_only: bool) !*RcState {
        if (!read_only) {
            if (self.open_options.read_only) return error.ReadOnly;
            if (self.writer_open) return error.WriterLocked;
        }
        const current = try self.ensureStateLocked();
        if (read_only) {
            retainState(current);
            return current;
        }
        var cloned = try current.state.clone(self.allocator);
        errdefer cloned.deinit(self.allocator);
        const rc = try self.allocator.create(RcState);
        rc.* = .{ .refs = 1, .state = cloned };
        self.writer_open = true;
        return rc;
    }

    const BoundStore = struct {
        backend: *Backend,
        namespace: backend_types.Namespace,

        pub fn writeSerialization(self: *@This()) backend_erased.WriteSerialization {
            return .{ .gate = &self.backend.serialized_write_mutex };
        }

        pub fn capabilities(_: *@This()) backend_types.Capabilities {
            return .{
                .ordered_ranges = true,
                .reverse_ranges = true,
                .cursors = true,
                .native_namespaces = false,
                .write_batches = .atomic,
                .single_writer = true,
                .read_snapshots = .snapshot,
            };
        }

        pub fn beginRead(self: *@This()) !BoundTxn {
            return try BoundTxn.open(self.backend, self.namespace, true);
        }

        pub fn beginProbe(self: *@This()) !BoundTxn {
            return self.beginRead();
        }

        pub fn beginWrite(self: *@This()) !BoundTxn {
            return try BoundTxn.open(self.backend, self.namespace, false);
        }

        pub fn beginBatch(self: *@This()) !BoundTxn {
            return try BoundTxn.open(self.backend, self.namespace, false);
        }

        pub fn beginBatchWithOptions(self: *@This(), options: backend_types.BatchOptions) !BoundTxn {
            _ = options;
            return try BoundTxn.open(self.backend, self.namespace, false);
        }

        pub fn forEachReplayLaneFrom(
            self: *@This(),
            lane_ordinal: u8,
            from_sequence: u64,
            max_entries: usize,
            ctx: *anyopaque,
            callback: backend_erased.Store.ReplayCallback,
        ) !backend_types.ReplayLaneIterationStats {
            const lower = internal_keys.replayRangeLower(lane_ordinal, from_sequence);
            const upper = internal_keys.replayRangeUpper(lane_ordinal);

            var snapshot = blk: {
                lockBackend(self.backend);
                defer self.backend.mutex.unlock();
                const state = try self.backend.ensureStateLocked();
                break :blk state.state.tree.snapshot();
            };
            defer snapshot.release(self.backend.allocator);

            var cursor = ordered.Cursor.init(self.backend.allocator);
            defer cursor.deinit();

            var stats = backend_types.ReplayLaneIterationStats{ .scan_batches = 1 };
            var found = try cursor.seekAtOrAfter(snapshot, self.namespace.name, lower[0..]);
            while (found) |entry| : (found = try cursor.next()) {
                if (namespaceOrder(entry.name, self.namespace.name) != .eq) break;
                if (std.mem.order(u8, entry.key, upper[0..]) != .lt) break;
                const sequence = internal_keys.parseReplayEntrySequence(entry.key, lane_ordinal) orelse break;
                try callback(ctx, sequence, entry.value);
                stats.scanned_entries += 1;
                stats.matched_entries += 1;
                stats.last_sequence = sequence;
                if (max_entries != 0 and stats.matched_entries >= max_entries) break;
            }
            return stats;
        }
    };

    // Namespace-scoped cursor over a retained tree snapshot. Holding its own
    // snapshot keeps the nodes alive even if the transaction writes afterwards.
    const BoundCursor = struct {
        alloc: Allocator,
        tree: ordered.Tree,
        namespace: backend_types.Namespace,
        inner: ordered.Cursor,

        fn init(alloc: Allocator, tree: ordered.Tree, namespace: backend_types.Namespace) BoundCursor {
            return .{
                .alloc = alloc,
                .tree = tree.snapshot(),
                .namespace = namespace,
                .inner = ordered.Cursor.init(alloc),
            };
        }

        pub fn close(self: *@This()) void {
            self.inner.deinit();
            self.tree.release(self.alloc);
            self.* = undefined;
        }

        fn entryOf(entry: ordered.Entry) backend_adapter.Entry {
            return .{ .key = entry.key, .value = entry.value };
        }

        // A forward step lands on the next entry in namespace order; once it
        // crosses out of this cursor's namespace the scan is exhausted.
        fn forward(self: *@This(), found: ?ordered.Entry) !backend_adapter.Entry {
            const entry = found orelse return error.NotFound;
            if (!sameNamespace(entry.name, self.namespace.name)) return error.NotFound;
            return entryOf(entry);
        }

        pub fn first(self: *@This()) !backend_adapter.Entry {
            return self.forward(try self.inner.seekAtOrAfter(self.tree, self.namespace.name, ""));
        }

        pub fn seekAtOrAfter(self: *@This(), key: []const u8) !backend_adapter.Entry {
            return self.forward(try self.inner.seekAtOrAfter(self.tree, self.namespace.name, key));
        }

        pub fn next(self: *@This()) !backend_adapter.Entry {
            return self.forward(try self.inner.next());
        }

        pub fn last(self: *@This()) !backend_adapter.Entry {
            var found = try self.inner.last(self.tree);
            while (found) |entry| {
                switch (namespaceOrder(entry.name, self.namespace.name)) {
                    .eq => return entryOf(entry),
                    .gt => found = try self.inner.prev(),
                    .lt => return error.NotFound,
                }
            }
            return error.NotFound;
        }

        pub fn prev(self: *@This()) !backend_adapter.Entry {
            const entry = (try self.inner.prev()) orelse return error.NotFound;
            if (!sameNamespace(entry.name, self.namespace.name)) return error.NotFound;
            return entryOf(entry);
        }

        pub fn seekAtOrBefore(self: *@This(), key: []const u8) !backend_adapter.Entry {
            const entry = (try self.inner.seekAtOrBefore(self.tree, self.namespace.name, key)) orelse return error.NotFound;
            if (!sameNamespace(entry.name, self.namespace.name)) return error.NotFound;
            return entryOf(entry);
        }
    };

    // Pin the persistent tree once. The generic cursor scope would copy
    // every body into scratch, even for a batch that only needs presence.
    const ReadScope = struct {
        alloc: Allocator,
        tree: ordered.Tree,
        namespace: backend_types.Namespace,

        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            return self.tree.get(self.namespace.name, key) orelse error.NotFound;
        }

        pub fn getManySorted(self: *@This(), keys: []const []const u8, values: []?[]const u8) !void {
            if (keys.len != values.len) return error.InvalidBatch;
            for (keys, values) |key, *value| value.* = self.tree.get(self.namespace.name, key);
        }

        pub fn reset(_: *@This()) void {}

        pub fn close(self: *@This()) void {
            self.tree.release(self.alloc);
            self.* = undefined;
        }
    };

    const BoundTxn = struct {
        allocator: Allocator,
        backend: *Backend,
        namespace: backend_types.Namespace,
        read_only: bool,
        rc: ?*RcState,

        pub fn forkBorrowedRead(self: *@This()) !BoundTxn {
            if (!self.read_only) return error.ReadOnly;
            const rc = self.rc orelse return error.TransactionClosed;
            lockBackend(self.backend);
            defer self.backend.mutex.unlock();
            retainState(rc);
            return self.*;
        }

        fn open(backend: *Backend, namespace: backend_types.Namespace, read_only: bool) !BoundTxn {
            lockBackend(backend);
            defer backend.mutex.unlock();
            const rc = try backend.openSnapshotLocked(read_only);
            return .{
                .allocator = backend.allocator,
                .backend = backend,
                .namespace = namespace,
                .read_only = read_only,
                .rc = rc,
            };
        }

        pub fn abort(self: *@This()) void {
            const rc = self.rc orelse return;
            lockBackend(self.backend);
            if (!self.read_only) self.backend.writer_open = false;
            releaseState(self.allocator, rc);
            self.backend.mutex.unlock();
            self.rc = null;
        }

        pub fn commit(self: *@This()) !void {
            if (self.read_only) return error.ReadOnly;
            const rc = self.rc orelse return error.ReadOnly;
            lockBackend(self.backend);
            defer self.backend.mutex.unlock();
            const old = self.backend.state.?;
            self.backend.state = rc;
            self.backend.writer_open = false;
            releaseState(self.allocator, old);
            self.rc = null;
        }

        /// Read results borrow the pinned state. Batches acquire no
        /// independent payload storage or block pins.
        pub fn releaseResults(self: *@This()) void {
            std.debug.assert(self.read_only);
        }

        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            return try self.rc.?.state.get(self.namespace, key);
        }

        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            if (self.read_only) return error.ReadOnly;
            try self.rc.?.state.put(self.allocator, self.namespace, key, value);
        }

        pub fn delete(self: *@This(), key: []const u8) !void {
            if (self.read_only) return error.ReadOnly;
            try self.rc.?.state.delete(self.allocator, self.namespace, key);
        }

        pub fn openReadScope(self: *@This(), _: Allocator) !ReadScope {
            const rc = self.rc orelse return error.TransactionClosed;
            return .{ .alloc = self.allocator, .tree = rc.state.tree.snapshot(), .namespace = self.namespace };
        }

        pub fn openCursor(self: *@This()) !BoundCursor {
            return BoundCursor.init(self.allocator, self.rc.?.state.tree, self.namespace);
        }
    };

    const NamespaceTxn = struct {
        allocator: Allocator,
        backend: *Backend,
        read_only: bool,
        rc: ?*RcState,

        fn open(backend: *Backend, read_only: bool) !NamespaceTxn {
            lockBackend(backend);
            defer backend.mutex.unlock();
            const rc = try backend.openSnapshotLocked(read_only);
            return .{
                .allocator = backend.allocator,
                .backend = backend,
                .read_only = read_only,
                .rc = rc,
            };
        }

        pub fn abort(self: *@This()) void {
            const rc = self.rc orelse return;
            lockBackend(self.backend);
            if (!self.read_only) self.backend.writer_open = false;
            releaseState(self.allocator, rc);
            self.backend.mutex.unlock();
            self.rc = null;
        }

        pub fn commit(self: *@This()) !void {
            if (self.read_only) return error.ReadOnly;
            const rc = self.rc orelse return error.ReadOnly;
            lockBackend(self.backend);
            defer self.backend.mutex.unlock();
            const old = self.backend.state.?;
            self.backend.state = rc;
            self.backend.writer_open = false;
            releaseState(self.allocator, old);
            self.rc = null;
        }

        pub fn get(self: *@This(), namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
            return try self.rc.?.state.get(namespace, key);
        }

        pub fn put(self: *@This(), namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
            if (self.read_only) return error.ReadOnly;
            try self.rc.?.state.put(self.allocator, namespace, key, value);
        }

        pub fn delete(self: *@This(), namespace: backend_types.Namespace, key: []const u8) !void {
            if (self.read_only) return error.ReadOnly;
            try self.rc.?.state.delete(self.allocator, namespace, key);
        }
    };

    pub fn init(allocator: Allocator, options: Options) Backend {
        return .{
            .allocator = allocator,
            .open_options = options.backend,
        };
    }

    pub fn close(self: *Backend) void {
        lockBackend(self);
        if (self.state) |rc| releaseState(self.allocator, rc);
        self.mutex.unlock();
        self.* = undefined;
    }

    pub fn capabilities(_: *Backend) backend_types.Capabilities {
        return .{
            .ordered_ranges = true,
            .reverse_ranges = false,
            .cursors = false,
            .native_namespaces = false,
            .write_batches = .atomic,
            .single_writer = true,
            .read_snapshots = .snapshot,
        };
    }

    pub fn beginRead(self: *Backend) !NamespaceTxn {
        return try NamespaceTxn.open(self, true);
    }

    pub fn beginWrite(self: *Backend) !NamespaceTxn {
        return try NamespaceTxn.open(self, false);
    }

    pub fn beginBatch(self: *Backend) !NamespaceTxn {
        return try NamespaceTxn.open(self, false);
    }

    pub fn beginBatchWithOptions(self: *Backend, options: backend_types.BatchOptions) !NamespaceTxn {
        _ = options;
        return try NamespaceTxn.open(self, false);
    }

    pub fn runtimeNamespaceStore(self: *Backend, allocator: Allocator) !backend_erased.NamespaceStore {
        return try backend_erased.namespaceStoreFrom(allocator, self, backend_types.Namespace, identityNamespace);
    }

    pub fn runtimeStore(
        self: *Backend,
        allocator: Allocator,
        namespace: backend_types.Namespace,
    ) !backend_erased.Store {
        return try backend_erased.storeFrom(allocator, BoundStore{
            .backend = self,
            .namespace = namespace,
        });
    }
};

fn lockBackend(backend: *Backend) void {
    platform_sync.lockYielding(&backend.mutex);
}

fn identityNamespace(namespace: backend_types.Namespace) !backend_types.Namespace {
    return namespace;
}

test "memory backend runtime erases namespace store handles" {
    var backend = Backend.init(std.testing.allocator, .{});
    defer backend.close();

    var runtime = try backend.runtimeNamespaceStore(std.testing.allocator);
    defer runtime.deinit();
    try std.testing.expect(!runtime.capabilities().native_namespaces);
    try std.testing.expect(!runtime.capabilities().ordered_append_puts);

    {
        var txn = try runtime.beginWrite();
        try txn.put(.{}, "meta:lsn", "1");
        try txn.put(.{ .name = "docs" }, "doc:a", "A");
        try txn.commit();
    }

    {
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectEqualStrings("1", try txn.get(.{}, "meta:lsn"));
        try std.testing.expectEqualStrings("A", try txn.get(.{ .name = "docs" }, "doc:a"));
    }
}

test "memory backend replay scan is empty before first transaction" {
    var backend = Backend.init(std.testing.allocator, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();

    const Context = struct {
        calls: usize = 0,

        fn handle(self: *@This(), _: u64, _: []const u8) !void {
            self.calls += 1;
        }
    };

    var context: Context = .{};
    const stats = try runtime.forEachReplayLaneFrom(
        internal_keys.replay_all_kind,
        1,
        0,
        &context,
        Context.handle,
    );

    try std.testing.expectEqual(@as(usize, 0), context.calls);
    try std.testing.expectEqual(@as(usize, 0), stats.scanned_entries);
    try std.testing.expectEqual(@as(usize, 0), stats.matched_entries);
}

test "memory backend runtime erases bound store handles with cursor access" {
    var backend = Backend.init(std.testing.allocator, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();
    try std.testing.expect(runtime.capabilities().cursors);
    try std.testing.expect(!runtime.capabilities().native_namespaces);

    {
        var txn = try runtime.beginWrite();
        try txn.put("doc:a", "A");
        try txn.put("doc:b", "B");
        try txn.commit();
    }

    {
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectEqualStrings("A", try txn.get("doc:a"));
        var cur = try txn.openCursor();
        defer cur.close();
        try std.testing.expectEqualStrings("doc:a", (try cur.first()).?.key);
        try std.testing.expectEqualStrings("doc:b", (try cur.seekAtOrAfter("doc:b")).?.key);
        try std.testing.expectEqualStrings("doc:a", (try cur.seekAtOrBefore("doc:a")).?.key);
    }
}

test "memory backend read scopes borrow values from one tree across batches" {
    const a = std.testing.allocator;
    var backend = Backend.init(a, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{ .name = "docs" });
    defer runtime.deinit();
    {
        var txn = try runtime.beginWrite();
        errdefer txn.abort();
        try txn.put("one", "before");
        try txn.commit();
    }
    var reader = try runtime.beginRead();
    defer reader.abort();
    const before = try reader.get("one");
    var scope = try reader.openReadScope(a);
    defer scope.close();
    var writer = try runtime.beginWrite();
    defer writer.abort();
    var pending = try writer.openReadScope(a);
    defer pending.close();
    try writer.put("one", "after");
    try writer.put("two", "new");

    // The writer advances its own root. Neither scope should copy the
    // original body or start returning the new rows after a reset.
    for ([_]*backend_erased.ReadScope{ &scope, &pending }) |view| {
        var values: [3]?[]const u8 = undefined;
        try view.getManySorted(&.{ "one", "one", "two" }, &values);
        for (values[0..2]) |value| try std.testing.expect(value.?.ptr == before.ptr);
        try std.testing.expect(values[2] == null);
        try view.reset();
        try std.testing.expectEqualStrings("before", try view.get("one"));
        try std.testing.expectError(error.NotFound, view.get("two"));
    }
    try std.testing.expectEqualStrings("after", try writer.get("one"));
}

test "memory backend read transactions are snapshot isolated" {
    var backend = Backend.init(std.testing.allocator, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();

    {
        var txn = try runtime.beginWrite();
        try txn.put("doc:a", "before");
        try txn.commit();
    }

    var read_before = try runtime.beginProbe();
    defer read_before.abort();

    {
        var txn = try runtime.beginWrite();
        try txn.put("doc:a", "after");
        try txn.commit();
    }

    try std.testing.expect(try read_before.releaseResults());
    try std.testing.expectEqualStrings("before", try read_before.get("doc:a"));

    {
        var read_after = try runtime.beginRead();
        defer read_after.abort();
        try std.testing.expectEqualStrings("after", try read_after.get("doc:a"));
    }
}

test "memory backend enforces single snapshot writer across bound and namespace views" {
    const a = std.testing.allocator;
    var backend = Backend.init(a, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{});
    defer runtime.deinit();
    {
        var writer = try backend.beginWrite();
        defer writer.abort();
        try std.testing.expectError(error.WriterLocked, backend.beginWrite());
        try std.testing.expectError(error.WriterLocked, backend.beginBatch());
        try std.testing.expectError(error.WriterLocked, runtime.beginWrite());
        try std.testing.expectError(error.WriterLocked, runtime.beginBatch());
        // A physical writer never excludes an immutable reader.
        var reader = try runtime.beginRead();
        reader.abort();
    }
    {
        var writer = try runtime.beginWrite();
        errdefer writer.abort();
        try std.testing.expectError(error.WriterLocked, backend.beginWrite());
        try writer.put("first", "value");
        try writer.commit();
    }
    {
        var writer = try backend.beginWrite();
        errdefer writer.abort();
        try writer.put(.{}, "second", "value");
        try writer.commit();
    }
    var reader = try runtime.beginRead();
    defer reader.abort();
    try std.testing.expectEqualStrings("value", try reader.get("first"));
    try std.testing.expectEqualStrings("value", try reader.get("second"));
}

test "memory backend failed snapshot writer creation releases its single writer claim" {
    const Check = struct {
        fn run(allocator: Allocator) !void {
            var backend = Backend.init(allocator, .{});
            defer backend.close();
            var writer = backend.beginWrite() catch |cause| {
                try std.testing.expect(!backend.writer_open);
                return cause;
            };
            writer.abort();
            try std.testing.expect(!backend.writer_open);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "memory backend read-only admission applies to namespace-bound writers" {
    var backend = Backend.init(std.testing.allocator, .{ .backend = .{ .read_only = true } });
    defer backend.close();
    var bound = try backend.runtimeStore(std.testing.allocator, .{});
    defer bound.deinit();
    try std.testing.expectError(error.ReadOnly, bound.beginWrite());
    try std.testing.expectError(error.ReadOnly, bound.beginBatchWithOptions(.{}));
    try std.testing.expectError(error.ReadOnly, backend.beginWrite());
    var reader = try bound.beginRead();
    reader.abort();
}
