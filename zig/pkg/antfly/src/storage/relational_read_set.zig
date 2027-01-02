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

//! A bounded streaming union of already coordinated immutable owner views.
//! Coordination happens before construction; this module never acquires a
//! mutation fence or reopens an owner between pages.
const std = @import("std");
const View = @import("antfly_local_sources").storage_relational_read_view.View;
const types = @import("antfly_local_sources").storage_db_types;
const RouteBudget = @import("antfly_local_sources").api_routing_budget.RouteBudget;

pub const Set = struct {
    alloc: std.mem.Allocator,
    owners: []Owner,
    pages: View.Controlled = undefined,
    // A one-shot join owns the request until all cursors have closed.
    // Reusable SQL snapshots never retain their opening request.
    budget: RouteBudget = .{},
    heap: []usize,
    heap_len: usize = 0,
    initialized: bool = false,
    failed: bool = false,
    primary_order: bool,
    current: usize = 0,
    fetch_rows: u32,
    fetched_pages: usize = 0,

    const Owner = struct {
        view: View,
        page: ?View.Page = null,
        position: usize = 0,
        done: bool = false,
        last_after: ?[]const u8 = null,
    };

    /// Ownership of views transfers only on success; the input slice remains
    /// owned by the caller. All allocations use the caller's request budget.
    pub fn create(alloc: std.mem.Allocator, views: []const View, primary_order: bool) !View {
        return createWithCleanup(LocalCleanup, alloc, views, primary_order, .{});
    }

    // The transport owns cleanup policy. Storage owns the row pages and
    // the child views. Hand them back together even after a partial scan.
    pub const max_owners = 256;
    pub fn createWithCleanup(comptime Cleanup: type, alloc: std.mem.Allocator, views: []const View, primary_order: bool, budget: RouteBudget) !View {
        try budget.check();
        if (views.len == 0 or views.len > max_owners) return error.SqlProgramLimitExceeded;
        const required_indexes_digest = views[0].required_indexes_digest;
        for (views) |view| if (!std.meta.eql(required_indexes_digest, view.required_indexes_digest)) return error.UnsupportedSqlExecution;
        const text_digest = views[0].text_filter_digest;
        for (views) |view| if (!std.meta.eql(text_digest, view.text_filter_digest)) return error.UnsupportedSqlExecution;
        if (text_digest != null and primary_order) return error.UnsupportedSqlExecution;
        const self = try alloc.create(Set);
        errdefer alloc.destroy(self);
        const owners = try alloc.alloc(Owner, views.len);
        errdefer alloc.free(owners);
        const heap = try alloc.alloc(usize, views.len);
        for (owners, views) |*owner, view| owner.* = .{ .view = view };
        self.* = .{ .alloc = alloc, .budget = budget, .owners = owners, .heap = heap, .primary_order = primary_order, .fetch_rows = @intCast(@max(1, 256 / views.len)) };
        var view = self.pages.bind(self, &Disposal(Cleanup).methods, text_digest, required_indexes_digest);
        view.groups_queried = views.len;
        return view;
    }

    fn countRows(ptr: *anyopaque) !?u64 {
        const self: *Set = @ptrCast(@alignCast(ptr));
        if (self.failed or self.initialized) return null;
        // Ordered merges validate that owners do not overlap as keys are
        // pulled. Counts alone cannot establish this routing invariant.
        if (self.primary_order and self.owners.len > 1) return null;
        var total: u64 = 0;
        for (self.owners) |owner| {
            const count = try owner.view.countRows() orelse return null;
            total = std.math.add(u64, total, count) catch return error.SqlNumericOutOfRange;
        }
        return total;
    }

    fn ensure(self: *Set, index: usize, request: *const View.RequestContext) !bool {
        const owner = &self.owners[index];
        while (true) {
            if (owner.page) |*page| {
                if (owner.position < page.rows.len) return true;
                owner.done = page.after == null;
                const next_after = if (page.after) |after| try self.alloc.dupe(u8, after) else null;
                if (owner.last_after) |after| self.alloc.free(after);
                owner.last_after = next_after;
                page.deinit();
                owner.page = null;
            }
            if (owner.done) return false;
            self.fetched_pages += 1;
            if (self.fetched_pages > 4096) return error.SqlProgramLimitExceeded;
            try self.budget.check();
            owner.page = try owner.view.nextControlled(self.alloc, self.fetch_rows, request);
            owner.position = 0;
            if (owner.page.?.rows.len > self.fetch_rows) return error.InvalidSqlBackendResponse;
            // RLS/TTL filtering can produce an empty page with a physical
            // continuation. Keep advancing it, but reject a stalled cursor
            // and charge every native fetch to the statement's page budget.
            if (owner.last_after) |previous| if (owner.page.?.after) |after| if (std.mem.eql(u8, previous, after)) return error.InvalidSqlBackendResponse;
        }
    }

    fn row(self: *const Set, index: usize) View.Row {
        const owner = self.owners[index];
        return owner.page.?.rows[owner.position];
    }

    fn less(self: *const Set, left: usize, right: usize) bool {
        return std.mem.order(u8, self.row(left).id, self.row(right).id) == .lt;
    }

    fn siftDown(self: *Set, initial: usize) void {
        var index = initial;
        while (index * 2 + 1 < self.heap_len) {
            var child = index * 2 + 1;
            if (child + 1 < self.heap_len and self.less(self.heap[child + 1], self.heap[child])) child += 1;
            if (!self.less(self.heap[child], self.heap[index])) break;
            std.mem.swap(usize, &self.heap[child], &self.heap[index]);
            index = child;
        }
    }

    fn initialize(self: *Set, request: *const View.RequestContext) !void {
        if (self.initialized) return;
        self.initialized = true;
        if (!self.primary_order) return;
        for (self.owners, 0..) |_, index| if (try self.ensure(index, request)) {
            self.heap[self.heap_len] = index;
            self.heap_len += 1;
        };
        var index = self.heap_len / 2;
        while (index != 0) {
            index -= 1;
            self.siftDown(index);
        }
    }

    fn selected(self: *Set, request: *const View.RequestContext) !?usize {
        if (self.primary_order) return if (self.heap_len == 0) null else self.heap[0];
        while (self.current < self.owners.len) : (self.current += 1) {
            if (try self.ensure(self.current, request)) return self.current;
        }
        return null;
    }

    fn advance(self: *Set, index: usize, prior_key: []const u8, request: *const View.RequestContext) !void {
        self.owners[index].position += 1;
        if (!self.primary_order) return;
        if (try self.ensure(index, request)) {
            if (std.mem.order(u8, prior_key, self.row(index).id) != .lt) return error.InvalidSqlBackendResponse;
        } else {
            self.heap_len -= 1;
            if (self.heap_len == 0) return;
            self.heap[0] = self.heap[self.heap_len];
        }
        self.siftDown(0);
        // Overlapping owners are a routing integrity error, not duplicate
        // user rows to silently drop. Check across page boundaries as well.
        if (self.heap_len != 0 and std.mem.order(u8, prior_key, self.row(self.heap[0]).id) != .lt) return error.InvalidSqlBackendResponse;
    }

    fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32, request: *const View.RequestContext) !View.Page {
        const self: *Set = @ptrCast(@alignCast(ptr));
        if (self.failed) return error.InvalidSqlCursor;
        try self.budget.check();
        if (limit == 0 or limit > 4096) return error.InvalidSqlLimit;
        // An error after consumption poisons the cursor; retrying must never
        // silently skip rows whose previous output page was discarded.
        self.failed = true;
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        var rows: std.ArrayList(View.Row) = .empty;
        var retained: std.ArrayList(View.Page) = .empty;
        errdefer for (retained.items) |*page| page.deinit();
        var retained_leases: std.AutoHashMapUnmanaged(usize, void) = .empty;
        try self.initialize(request);
        while (rows.items.len < limit) {
            const index = (try self.selected(request)) orelse break;
            const source = self.row(index);
            // Pin a source page once per delivery page. Rows, column blocks,
            // directories and large arrays remain borrowed instead of cloned.
            const page = &self.owners[index].page.?;
            const lease_id = if (page.lease) |lease| @intFromPtr(lease) else 0;
            if (lease_id == 0 or !retained_leases.contains(lease_id)) {
                try retained.ensureUnusedCapacity(owned, 1);
                try retained_leases.ensureUnusedCapacity(owned, 1);
                const held = try page.retain(self.alloc);
                retained.appendAssumeCapacity(held);
                retained_leases.putAssumeCapacity(@intFromPtr(held.lease.?), {});
            }
            try rows.append(owned, source);
            const id = source.id;
            try self.advance(index, id, request);
        }
        const more = (try self.selected(request)) != null;
        try self.budget.check();
        self.failed = false;
        return .{ .arena = arena, .rows = rows.items, .retained_pages = retained.items, .after = if (more) rows.items[rows.items.len - 1].id else null };
    }

    fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const types.BatchWrite) ![]types.BatchWrite {
        const self: *Set = @ptrCast(@alignCast(ptr));
        if (self.failed) return error.InvalidSqlCursor;
        // Each owner was opened with the same expected immutable schema.
        return self.owners[0].view.normalize(alloc, writes);
    }

    const LocalCleanup = struct {
        pub fn collectViews(_: *@This(), views: []const View) void {
            for (views) |view| view.deinit();
        }
        pub fn finishLeases(_: *@This(), _: ?u64, _: ?types.CancellationToken) void {}
    };

    fn Disposal(comptime Cleanup: type) type {
        return struct {
            const methods = View.Controlled.Methods{ .count_rows = countRows, .next = next, .close = close, .normalize = normalize };

            fn close(ptr: *anyopaque) void {
                // Capture controls in the creating runtime before draining frees
                // the set. The foreign caller needs only the ordinary close ABI.
                const self: *Set = @ptrCast(@alignCast(ptr));
                const budget = self.budget;
                var cleanup = Cleanup{};
                drain(ptr, &cleanup);
                cleanup.finishLeases(budget.clock.deadline_ns, budget.cancellation);
            }

            fn drain(ptr: *anyopaque, cleanup: *Cleanup) void {
                const self: *Set = @ptrCast(@alignCast(ptr));
                for (self.owners) |*owner| {
                    if (owner.page) |*page| page.deinit();
                    if (owner.last_after) |after| self.alloc.free(after);
                    cleanup.collectViews(&.{owner.view});
                }
                self.alloc.free(self.owners);
                self.alloc.free(self.heap);
                self.alloc.destroy(self);
            }
        };
    }

    /// Flatten sets from the same owner so every relation shares the
    /// statement's cleanup deadline. A foreign ABI always closes itself.
    pub fn collectIfOwned(view: View, cleanup: anytype) bool {
        const D = Disposal(@TypeOf(cleanup.*));
        const owner = View.Controlled.ownerFor(view, &D.methods) orelse return false;
        const owned: *Set = @ptrCast(@alignCast(owner));
        // Never absorb a request-bound set into an unbounded parent cleanup.
        if (owned.budget.clock.deadline_ns != null or owned.budget.cancellation != null) return false;
        D.drain(owner, cleanup);
        return true;
    }
};

const Fixture = struct {
    ids: []const []const u8,
    digest: ?[32]u8 = null,
    document: ?std.json.Value = null,
    position: usize = 0,
    closed: bool = false,
    fetches: usize = 0,
    empty_pages: u8 = 0,
    native_array: bool = false,
    exact_count: ?u64 = null,

    fn countRows(ptr: *anyopaque) !?u64 {
        const self: *Fixture = @ptrCast(@alignCast(ptr));
        return self.exact_count;
    }
    fn view(self: *Fixture) View {
        return .{ .ptr = self, .vtable = &.{ .count_rows = countRows, .next = next, .close = close } };
    }
    fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !View.Page {
        const self: *Fixture = @ptrCast(@alignCast(ptr));
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        if (self.empty_pages != 0) {
            self.empty_pages -= 1;
            const after = try std.fmt.allocPrint(owned, "filtered-{d}", .{self.empty_pages});
            return .{ .arena = arena, .rows = &.{}, .after = after };
        }
        // Deliberately return one row per page to exercise boundary ordering,
        // refills and source-page release, not just a merge of two arrays.
        const count = @min(@min(limit, 1), self.ids.len - self.position);
        const result = try owned.alloc(View.Row, count);
        for (result, 0..) |*out, offset| out.* = .{ .id = try owned.dupe(u8, self.ids[self.position + offset]), .version = 9, .schema_version = 4, .value = .{ .number_string = try owned.dupe(u8, "9007199254740993") }, .expected_content_digest = self.digest, .document = self.document };
        if (self.native_array) for (result) |*out| {
            const src = @import("antfly_local_sources");
            const names = try owned.alloc([]const u8, 2);
            names[0] = try owned.dupe(u8, "a");
            names[1] = try owned.dupe(u8, "missing");
            const elements = try owned.alloc(src.sql_catalog.Row.Cell, 1);
            elements[0] = .json(.{ .string = try owned.dupe(u8, out.id) });
            const array = try owned.create(src.sql_array_value.Value);
            array.* = try src.sql_array_value.Value.init(.text, &.{.{ .length = 1, .lower = 0 }}, elements, .{});
            const values = try owned.alloc(src.sql_catalog.Row.Cell, 2);
            values[0] = .typedArray(array);
            values[1] = .{};
            out.value = .null;
            out.typed_cells = .{ .layout = try src.sql_catalog.Row.TypedLayout.init(owned, names), .values = values, .presence = &.{ true, false } };
        };
        self.position += count;
        self.fetches += 1;
        return .{ .arena = arena, .rows = result, .after = if (self.position < self.ids.len) result[count - 1].id else null };
    }
    fn close(ptr: *anyopaque) void {
        const self: *Fixture = @ptrCast(@alignCast(ptr));
        std.debug.assert(!self.closed);
        self.closed = true;
    }
};

test "relational index system coordinated read set retains mutation digest and document preimage across page release" {
    var source: Fixture = .{ .ids = &.{"row"}, .digest = @splat(9), .document = .{ .string = "before" } };
    const merged = try Set.create(std.testing.allocator, &.{source.view()}, false);
    defer merged.deinit();
    var page = try merged.next(std.testing.allocator, 1);
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 1), page.rows.len);
    try std.testing.expectEqual(@as(?[32]u8, @splat(9)), page.rows[0].expected_content_digest);
    try std.testing.expectEqualStrings("before", page.rows[0].document.?.string);
}

fn mergeFixture(alloc: std.mem.Allocator) !void {
    var left: Fixture = .{ .ids = &.{ "a", "c", "e" } };
    var right: Fixture = .{ .ids = &.{ "b", "d", "f" } };
    const merged = try Set.create(alloc, &.{ left.view(), right.view() }, true);
    defer merged.deinit();
    for ([_][]const []const u8{ &.{ "a", "b" }, &.{ "c", "d" }, &.{ "e", "f" } }, 0..) |expected, index| {
        var page = try merged.next(alloc, 2);
        defer page.deinit();
        try std.testing.expectEqual(expected.len, page.rows.len);
        for (page.rows, expected) |actual, id| {
            try std.testing.expectEqualStrings(id, actual.id);
            try std.testing.expectEqualStrings("9007199254740993", actual.value.number_string);
        }
        try std.testing.expectEqual(index != 2, page.after != null);
    }
}

test "relational index system coordinated read set merges bounded exact typed pages" {
    try mergeFixture(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, mergeFixture, .{});
}

test "relational index system coordinated read set rejects overlapping or unordered owners" {
    const alloc = std.testing.allocator;
    var left: Fixture = .{ .exact_count = 2, .ids = &.{ "a", "c" } };
    var right: Fixture = .{ .exact_count = 2, .ids = &.{ "b", "c" } };
    const overlap = try Set.create(alloc, &.{ left.view(), right.view() }, true);
    defer overlap.deinit();
    try std.testing.expectEqual(@as(?u64, null), try overlap.countRows());
    try std.testing.expectEqual(@as(usize, 0), left.fetches + right.fetches);
    try std.testing.expectError(error.InvalidSqlBackendResponse, overlap.next(alloc, 10));
    try std.testing.expectError(error.InvalidSqlCursor, overlap.next(alloc, 10));
    var descending: Fixture = .{ .ids = &.{ "b", "a" } };
    const wrong_order = try Set.create(alloc, &.{descending.view()}, true);
    defer wrong_order.deinit();
    try std.testing.expectError(error.InvalidSqlBackendResponse, wrong_order.next(alloc, 10));
}

test "relational index system coordinated read set count requires exact metadata from every owner" {
    const a = std.testing.allocator;
    var first: Fixture = .{ .ids = &.{"a"}, .exact_count = 1 };
    var second: Fixture = .{ .ids = &.{ "b", "c" }, .exact_count = 2 };
    const merged = try Set.create(a, &.{ first.view(), second.view() }, false);
    defer merged.deinit();
    try std.testing.expectEqual(@as(?u64, 3), try merged.countRows());
    second.exact_count = std.math.maxInt(u64);
    try std.testing.expectError(error.SqlNumericOutOfRange, merged.countRows());
    second.exact_count = null;
    try std.testing.expectEqual(@as(?u64, null), try merged.countRows());
    try std.testing.expectEqual(@as(usize, 0), first.fetches + second.fetches);
    var page = try merged.next(a, 1);
    defer page.deinit();
    try std.testing.expectEqualStrings("a", page.rows[0].id);
}

test "relational index system coordinated unordered scans retain index access without fanout reads" {
    const alloc = std.testing.allocator;
    var first: Fixture = .{ .ids = &.{ "c", "b", "a" } };
    var second: Fixture = .{ .ids = &.{ "d", "e" } };
    const merged = try Set.create(alloc, &.{ first.view(), second.view() }, false);
    defer merged.deinit();
    var page = try merged.next(alloc, 1);
    defer page.deinit();
    try std.testing.expectEqualStrings("c", page.rows[0].id);
    try std.testing.expectEqual(@as(usize, 0), second.fetches);
}

test "relational index system coordinated read set follows empty filtered continuations" {
    const alloc = std.testing.allocator;
    var filtered: Fixture = .{ .ids = &.{ "a", "c" }, .empty_pages = 3 };
    var visible: Fixture = .{ .ids = &.{"b"} };
    const merged = try Set.create(alloc, &.{ filtered.view(), visible.view() }, true);
    try std.testing.expectEqual(@as(usize, 2), merged.groups_queried);
    defer merged.deinit();
    var page = try merged.next(alloc, 3);
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 3), page.rows.len);
    try std.testing.expectEqualStrings("a", page.rows[0].id);
    try std.testing.expectEqualStrings("b", page.rows[1].id);
    try std.testing.expectEqualStrings("c", page.rows[2].id);
    try std.testing.expect(page.after == null);
}

test "relational index system coordinated read set borrows each Execute across empty refills and merge prefetch" {
    const Source = struct {
        rows: Fixture = .{ .ids = &.{ "a", "b", "c", "d" }, .empty_pages = 1 },
        pages: View.Controlled = undefined,
        cutoff: u64 = std.math.maxInt(u64),
        calls: usize = 0,
        abort: ?*std.atomic.Value(bool) = null,

        fn next(raw: *anyopaque, a: std.mem.Allocator, n: u32, request: *const View.RequestContext) !View.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.cutoff, request.deadline_ns.?);
            try request.ensureActive();
            self.calls += 1;
            if (self.abort) |signal| signal.store(true, .release);
            return Fixture.next(&self.rows, a, n);
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            Fixture.close(&self.rows);
        }
    };
    const a = std.testing.allocator;
    for ([_]bool{ true, false }) |ordered| {
        var source: Source = .{};
        const view = source.pages.bind(&source, &.{ .next = Source.next, .close = Source.close }, null, null);
        const merged = try Set.create(a, &.{view}, ordered);
        defer merged.deinit();
        var first = std.atomic.Value(bool).init(false);
        var second = std.atomic.Value(bool).init(false);
        const Token = @import("antfly_local_sources").api_operation.CancellationToken;
        var page = try merged.nextControlled(a, 1, &.{ .cancellation = Token.fromAtomic(&first), .deadline_ns = source.cutoff });
        defer page.deinit();
        try std.testing.expectEqualStrings("a", page.rows[0].id);
        // The empty physical continuation and the lookahead both belong to
        // the first call. Its signal and cutoff must not govern the next.
        try std.testing.expectEqual(3, source.calls);
        first.store(true, .release);
        source.cutoff -= 1;
        const resumed: View.RequestContext = .{ .cancellation = Token.fromAtomic(&second), .deadline_ns = source.cutoff };
        var another = try merged.nextControlled(a, 1, &resumed);
        defer another.deinit();
        try std.testing.expectEqualStrings("b", another.rows[0].id);
        source.abort = &second;
        try std.testing.expectError(error.Canceled, merged.nextControlled(a, 1, &resumed));
        try std.testing.expectError(error.InvalidSqlCursor, merged.next(a, 1));
        try std.testing.expectEqual(5, source.calls);
        try std.testing.expectEqualStrings("a", page.rows[0].id);
    }
}

test "relational index system coordinated read set checks older page owners on error and releases late EOF" {
    const Legacy = struct {
        calls: usize = 0,
        releases: usize = 0,
        cancel: std.atomic.Value(bool) = .init(false),
        fn next(raw: *anyopaque, a: std.mem.Allocator, _: u32) !View.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            self.cancel.store(true, .release);
            if (self.calls == 1) return error.ReadUnavailable;
            if (self.calls == 2) return error.Forbidden;
            return .{ .owner_release = .{ .context = self, .release = release }, .arena = .init(a), .rows = &.{}, .after = null };
        }
        fn release(raw: *anyopaque) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.releases += 1;
        }
        fn close(_: *anyopaque) void {}
    };
    const a = std.testing.allocator;
    var source: Legacy = .{};
    const view: View = .{ .ptr = &source, .vtable = &.{ .next = Legacy.next, .close = Legacy.close } };
    defer view.deinit();
    const active: View.RequestContext = .{ .cancellation = @import("antfly_local_sources").api_operation.CancellationToken.fromAtomic(&source.cancel) };
    try std.testing.expectError(error.DeadlineExceeded, view.nextControlled(a, 1, &.{ .deadline_ns = 0 }));
    try std.testing.expectEqual(0, source.calls);
    try std.testing.expectError(error.Canceled, view.nextControlled(a, 1, &active));
    source.cancel.store(false, .release);
    try std.testing.expectError(error.Forbidden, view.nextControlled(a, 1, &active));
    source.cancel.store(false, .release);
    try std.testing.expectError(error.Canceled, view.nextControlled(a, 1, &active));
    try std.testing.expectEqual(3, source.calls);
    try std.testing.expectEqual(1, source.releases);
}

fn nativeMergeFixture(alloc: std.mem.Allocator) !void {
    var left: Fixture = .{ .ids = &.{ "a", "c" }, .native_array = true };
    var right: Fixture = .{ .ids = &.{ "b", "d" }, .native_array = true };
    const merged = try Set.create(alloc, &.{ left.view(), right.view() }, true);
    var live = true;
    defer if (live) merged.deinit();
    var first = try merged.next(alloc, 2);
    defer first.deinit();
    var second = try merged.next(alloc, 2);
    defer second.deinit();
    merged.deinit();
    live = false;
    try std.testing.expect(left.closed and right.closed);
    for ([_]View.Page{ first, second }) |page| {
        try std.testing.expectEqual(@as(usize, 2), page.rows.len);
        try std.testing.expect(page.retained_pages.len != 0);
        // The output pins source payloads; it does not deep-copy array cells.
        try std.testing.expect(page.rows[0].typed_cells.?.values.ptr == page.retained_pages[0].rows[0].typed_cells.?.values.ptr);
        for (page.rows) |out| {
            const row = out.sqlRow();
            try std.testing.expect(!try row.hasField("missing"));
            const array = (try row.cell("a")).array.?;
            try std.testing.expectEqual(@as(i32, 0), array.dimensions[0].lower);
            try std.testing.expectEqualStrings(out.id, array.elements[0].value.string);
        }
    }
}

test "relational index system coordinated read set owns native arrays after source pages and cursors close" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, nativeMergeFixture, .{});
}

test "relational index system indexed document read sets reject mixed capabilities before rows" {
    var source: Fixture = .{ .ids = &.{"row"} };
    var exact = source.view();
    exact.text_filter_digest = @splat(1);
    try std.testing.expectError(error.UnsupportedSqlExecution, Set.create(std.testing.allocator, &.{ exact, source.view() }, false));
    var different = source.view();
    different.text_filter_digest = @splat(2);
    try std.testing.expectError(error.UnsupportedSqlExecution, Set.create(std.testing.allocator, &.{ exact, different }, false));
    try std.testing.expectError(error.UnsupportedSqlExecution, Set.create(std.testing.allocator, &.{exact}, true));
    try std.testing.expectEqual(@as(usize, 0), source.fetches);
    try std.testing.expect(!source.closed);
    const result = try Set.create(std.testing.allocator, &.{exact}, false);
    defer result.deinit();
    try std.testing.expectEqual(exact.text_filter_digest, result.text_filter_digest);
}
