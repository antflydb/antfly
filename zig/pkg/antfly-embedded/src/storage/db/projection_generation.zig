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

//! One immutable projection per owner. Queries supply a current read cut
//! and authorized keys. A miss never proves absence or eligibility.
const std = @import("std");
const A = std.mem.Allocator;

pub const Cut = struct {
    owner: u64,
    primary: u64,
    replay: u64,
    revision: u64,
    schema: u64,
    catalog: u64,
};

pub const Budget = struct {
    limit: usize,
    used: std.atomic.Value(usize) = .init(0),

    fn reserve(self: *Budget, n: usize) bool {
        var old = self.used.load(.monotonic);
        while (n <= self.limit -| old) {
            old = self.used.cmpxchgWeak(old, old + n, .monotonic, .monotonic) orelse return true;
        }
        return false;
    }
};

pub const Image = struct {
    const Row = struct { key: []const u8, value: []const u8 };
    refs: std.atomic.Value(usize) = .init(1),
    alloc: A,
    budget: *Budget,
    charge: usize,
    cut: Cut,
    field: []const u8,
    rows: []Row,
    bytes: []u8,

    pub fn create(a: A, budget: *Budget, cut: Cut, field: []const u8, keys: []const []const u8, values: []const ?[]const u8) !*Image {
        if (keys.len == 0 or keys.len != values.len or field.len == 0) return error.InvalidProjection;
        var n = field.len;
        for (keys, values) |key, value| {
            if (key.len == 0 or value == null) return error.IncompleteProjection;
            n = try std.math.add(usize, n, key.len);
            n = try std.math.add(usize, n, value.?.len);
        }
        // The page allocator rounds each allocation separately. Include
        // those tails for small generations in large multi-owner deployments.
        const page = if (a.vtable == std.heap.page_allocator.vtable) std.heap.pageSize() else 1;
        const row_bytes = try std.math.mul(usize, keys.len, @sizeOf(Row));
        var charge: usize = 0;
        for ([_]usize{ @sizeOf(Image), row_bytes, n }) |len| {
            const rounded = (try std.math.add(usize, len, page - 1)) & ~(page - 1);
            charge = try std.math.add(usize, charge, rounded);
        }
        if (!budget.reserve(charge)) return error.ProjectionBudgetExceeded;
        errdefer _ = budget.used.fetchSub(charge, .monotonic);
        const image = try a.create(Image);
        errdefer a.destroy(image);
        const rows = try a.alloc(Row, keys.len);
        errdefer a.free(rows);
        const data = try a.alloc(u8, n);
        errdefer a.free(data);
        @memcpy(data[0..field.len], field);
        var rest = data[field.len..];
        for (keys, values, rows) |key, value, *row| {
            row.key = rest[0..key.len];
            @memcpy(rest[0..key.len], key);
            rest = rest[key.len..];
            row.value = rest[0..value.?.len];
            @memcpy(rest[0..value.?.len], value.?);
            rest = rest[value.?.len..];
        }
        std.mem.sort(Row, rows, {}, struct {
            fn less(_: void, l: Row, r: Row) bool {
                return std.mem.lessThan(u8, l.key, r.key);
            }
        }.less);
        for (rows[1..], rows[0 .. rows.len - 1]) |row, prior| if (std.mem.eql(u8, row.key, prior.key)) return error.DuplicateProjection;
        image.* = .{ .alloc = a, .budget = budget, .charge = charge, .cut = cut, .field = data[0..field.len], .rows = rows, .bytes = data };
        return image;
    }

    pub fn release(self: *Image) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const budget = self.budget;
        const charge = self.charge;
        const a = self.alloc;
        a.free(self.rows);
        a.free(self.bytes);
        a.destroy(self);
        _ = budget.used.fetchSub(charge, .monotonic);
    }

    pub fn lookup(self: *const Image, key: []const u8) ?[]const u8 {
        var lo: usize = 0;
        var hi = self.rows.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            switch (std.mem.order(u8, key, self.rows[mid].key)) {
                .eq => return self.rows[mid].value,
                .lt => hi = mid,
                .gt => lo = mid + 1,
            }
        }
        return null;
    }
};

pub const Owner = struct {
    hits: std.atomic.Value(usize) = .init(0),
    mutex: std.atomic.Mutex = .unlocked,
    current: ?*Image = null,

    // Caller holds the publication fence for current_cut. Transfer ownership
    // only on success. Readers revalidate the cut independently.
    pub fn publish(self: *Owner, image: *Image, current_cut: Cut) bool {
        if (!std.meta.eql(image.cut, current_cut) or !self.mutex.tryLock()) return false;
        const old = self.current;
        self.current = image;
        self.mutex.unlock();
        if (old) |previous| previous.release();
        return true;
    }

    pub fn pin(self: *Owner, cut: Cut, field: []const u8) ?*Image {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        const image = self.current orelse return null;
        if (!std.meta.eql(cut, image.cut) or !std.mem.eql(u8, field, image.field)) return null;
        _ = image.refs.fetchAdd(1, .monotonic);
        return image;
    }

    // Only after the owner has stopped admitting builders and new queries.
    pub fn deinit(self: *Owner) void {
        if (self.current) |image| image.release();
        self.current = null;
    }
};

test "old projection remains pinned through updates, deletion, schema change and owner retirement" {
    const a = std.testing.allocator;
    var budget = Budget{ .limit = 4096 };
    var owner = Owner{};
    defer owner.deinit();
    const cut = Cut{ .owner = 1, .primary = 2, .revision = 3, .replay = 4, .schema = 5, .catalog = 6 };
    const first = try Image.create(a, &budget, cut, "page", &.{ "a2", "a1" }, &.{ "two", "one" });
    try std.testing.expect(owner.publish(first, cut));
    const reader = owner.pin(cut, "page").?;
    try std.testing.expect(owner.pin(cut, "tenant") == null);
    try std.testing.expect(reader.lookup("b1") == null);
    inline for (.{ "owner", "primary", "replay", "revision", "schema", "catalog" }) |f| {
        var other = cut;
        @field(other, f) += 1;
        try std.testing.expect(owner.pin(other, "page") == null);
    }
    var next = cut;
    next.primary += 1;
    const second = try Image.create(a, &budget, next, "page", &.{"a1"}, &.{"new"});
    try std.testing.expect(!owner.publish(second, cut));
    try std.testing.expect(owner.publish(second, next));
    const fresh = owner.pin(next, "page").?;
    try std.testing.expectEqualStrings("new", fresh.lookup("a1").?);
    try std.testing.expect(fresh.lookup("a2") == null);
    fresh.release();
    owner.deinit();
    try std.testing.expectEqualStrings("two", reader.lookup("a2").?);
    try std.testing.expectEqualStrings("one", reader.lookup("a1").?);
    try std.testing.expect(budget.used.load(.acquire) != 0);
    reader.release();
    try std.testing.expectEqual(0, budget.used.load(.acquire));
    try std.testing.expectError(error.DuplicateProjection, Image.create(a, &budget, cut, "page", &.{ "a", "a" }, &.{ "x", "y" }));
    try std.testing.expectEqual(0, budget.used.load(.acquire));
    budget.limit = 3 * std.heap.pageSize() - 1;
    try std.testing.expectError(error.ProjectionBudgetExceeded, Image.create(std.heap.page_allocator, &budget, cut, "page", &.{"a"}, &.{"x"}));
    budget.limit = 1;
    try std.testing.expectError(error.ProjectionBudgetExceeded, Image.create(a, &budget, cut, "page", &.{"a"}, &.{"x"}));
}
