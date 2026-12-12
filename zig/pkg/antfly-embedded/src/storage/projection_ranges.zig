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
const platform = @import("antfly_platform");
const builtin = @import("builtin");

pub const supported = builtin.is_test and builtin.link_libc and builtin.os.tag == .linux;
const max_keys = 128;
const cap = 256 * 1024;
const Identity = struct {
    backend: usize,
    generation: u64,
    run: u64,
    file: u64,
};
const Block = struct { start: u64, end: u64 };
const Batch = struct {
    id: Identity,
    blocks: [max_keys]Block = undefined,
    count: usize = 0,
    cursor: usize = 0,
};

// Only the issuing thread owns key slices. Registry entries point to
// numeric offsets and are removed before the corresponding scope exits.
const Registry = struct {
    mutex: std.atomic.Mutex = .unlocked,
    entries: [16]?*Batch = @splat(null),

    fn join(self: *Registry, batch: *Batch) bool {
        if (!self.mutex.tryLock()) return false;
        defer self.mutex.unlock();
        for (&self.entries) |*slot| if (slot.* == null) {
            slot.* = batch;
            return true;
        };
        return false;
    }

    fn leave(self: *Registry, batch: *Batch) void {
        platform.sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        for (&self.entries) |*slot| if (slot.* == batch) {
            slot.* = null;
            return;
        };
        unreachable;
    }

    // Claim each forward hint once. The kernel page cache provides reuse.
    // No caller depends on a hint succeeding, even after cancellation.
    fn span(self: *Registry, owner: *Batch, start: u64, len: usize, gap: usize) usize {
        if (len >= cap or !self.mutex.tryLock()) return len;
        defer self.mutex.unlock();
        if (owner.cursor == owner.count or owner.blocks[owner.cursor].start > start) return len;
        while (owner.cursor < owner.count and owner.blocks[owner.cursor].start < start) owner.cursor += 1;
        if (owner.cursor == owner.count or owner.blocks[owner.cursor].start != start) return len;
        var end = start + len;
        while (true) {
            var more = false;
            for (self.entries) |entry| {
                const b = entry orelse continue;
                if (!std.meta.eql(b.id, owner.id)) continue;
                // Other callers can lag behind us. Never drop their demand.
                while (b.cursor < b.count) {
                    const block = b.blocks[b.cursor];
                    if (block.start < start or block.start -| end > gap or block.end - start > cap) break;
                    b.cursor += 1;
                    if (block.end > end) {
                        more = true;
                        end = block.end;
                    }
                }
            }
            if (!more) break;
        }
        return @intCast(end - start);
    }
};

var registry: Registry = .{};
threadlocal var active: ?*Scope = null;
pub const Scope = struct {
    keys: []const []const u8 = &.{},
    batches: [2]Batch = undefined,
    joined: [2]bool = @splat(false),
    selected: ?*Batch = null,
    slow: bool = false,
    gap: usize = 0,
    registrations: usize = 0,
    calls: usize = 0,
    extra: usize = 0,
    previous: ?*Scope = null,

    pub fn begin(self: *Scope, keys: []const []const u8) void {
        if (!supported) return;
        self.previous = active;
        active = null;
        if (keys.len < 16 or keys.len > max_keys) return;
        const raw = std.c.getenv("ANTFLY_BENCH_PROJECTION_GAP_KIB") orelse return;
        const kib = std.fmt.parseInt(usize, std.mem.span(raw), 10) catch return;
        if (kib > 128) return;
        self.gap = kib * 1024;
        self.keys = keys;
        active = self;
    }

    // Interleaved L0 and lower-level probes must keep both frontiers.
    // A third run falls back without evicting either registered file.
    fn select(self: *Scope, id: Identity) ?*Batch {
        self.selected = null;
        for (self.batches[0..self.registrations], 0..) |*batch, i| {
            if (!std.meta.eql(batch.id, id)) continue;
            if (self.joined[i]) self.selected = batch;
            return null;
        }
        if (self.registrations == self.batches.len) return null;
        const batch = &self.batches[self.registrations];
        self.registrations += 1;
        batch.* = .{ .id = id };
        return batch;
    }

    fn publish(self: *Scope, batch: *Batch) void {
        if (batch.count >= 2 and registry.join(batch)) {
            self.joined[self.registrations - 1] = true;
            self.selected = batch;
        }
    }

    fn detach(self: *Scope) void {
        for (&self.batches, self.joined) |*batch, joined| if (joined) registry.leave(batch);
    }

    pub fn end(self: *Scope) void {
        if (!supported) return;
        self.detach();
        if (active == self) std.debug.print("projection_group registrations={d} calls={d} extra={d}\n", .{ self.registrations, self.calls, self.extra });
        active = self.previous;
    }
};

pub fn observe(backend: anytype, run: anytype, index: anytype, namespace: ?[]const u8) void {
    if (!supported or comptime !@hasField(@TypeOf(backend.*), "root_generation")) return;
    const s = active orelse return;
    if (!s.slow) return;
    const path = run.path orelse return;
    const id = Identity{ .backend = @intFromPtr(backend), .generation = backend.root_generation, .run = run.id, .file = std.hash.Wyhash.hash(0, path) };
    const batch = s.select(id) orelse return;
    for (s.keys) |key| {
        const i = index.findBlockIndex(namespace, key) orelse continue;
        const meta = index.blocks[i];
        if (!meta.mayContainKeyByBounds(namespace, key) or !meta.maybeContains(namespace, key)) continue;
        const window = index.blockWindow(i);
        const offset = @as(u64, @intCast(index.entry_data_start)) + window.physicalRelativeOffset();
        if (batch.count > 0 and offset <= batch.blocks[batch.count - 1].start) continue;
        batch.blocks[batch.count] = .{ .start = offset, .end = offset + window.physicalLen() };
        batch.count += 1;
    }
    s.publish(batch);
}

pub fn read(backend: anytype, allocator: std.mem.Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
    const s = active orelse return backend.readRunRangeAlloc(allocator, path, offset, len);
    if (!s.slow) {
        const start = platform.time.monotonicNs();
        const bytes = try backend.readRunRangeAlloc(allocator, path, offset, len);
        s.slow = platform.time.monotonicNs() -| start >= std.time.ns_per_ms;
        return bytes;
    }
    const batch = s.selected orelse return backend.readRunRangeAlloc(allocator, path, offset, len);
    if (batch.id.backend == @intFromPtr(backend) and batch.id.file == std.hash.Wyhash.hash(0, path)) {
        const size = registry.span(batch, offset, len, s.gap);
        if (size > len) {
            // Preserve the ordinary caller's allocator and exact block
            // checksum path. Never pass another request our returned bytes.
            const buf = backend.readRunRangeAlloc(std.heap.c_allocator, path, offset, size) catch return backend.readRunRangeAlloc(allocator, path, offset, len);
            defer std.heap.c_allocator.free(buf);
            s.calls += 1;
            s.extra += size - len;
            return allocator.dupe(u8, buf[0..len]);
        }
    }
    return backend.readRunRangeAlloc(allocator, path, offset, len);
}

test "projection ranges share forward work only for matching identities" {
    var r: Registry = .{};
    const id: Identity = .{ .backend = 1, .generation = 2, .run = 3, .file = 4 };
    var a: Batch = .{ .id = id, .count = 2 };
    a.blocks[0] = .{ .start = 0, .end = 4096 };
    a.blocks[1] = .{ .start = 16384, .end = 20480 };
    var b: Batch = .{ .id = id, .count = 1 };
    b.blocks[0] = .{ .start = 8192, .end = 12288 };
    try std.testing.expect(r.join(&a));
    defer r.leave(&a);
    try std.testing.expect(r.join(&b));
    defer r.leave(&b);
    inline for (.{ "backend", "generation", "run", "file" }) |field| {
        @field(b.id, field) += 1;
        try std.testing.expectEqual(@as(usize, 4096), r.span(&a, 0, 4096, 4096));
        @field(b.id, field) -= 1;
        a.cursor = 0;
    }
    try std.testing.expectEqual(@as(usize, 20480), r.span(&a, 0, 4096, 4096));
    try std.testing.expectEqual(@as(usize, 4096), r.span(&b, 8192, 4096, 4096));
    try std.testing.expectEqual(b.count, b.cursor);
}

test "projection ranges respect cap, retiring readers and lock contention" {
    var r: Registry = .{};
    const id: Identity = .{ .backend = 1, .generation = 2, .run = 3, .file = 4 };
    var a: Batch = .{ .id = id, .count = 3 };
    a.blocks[0] = .{ .start = 0, .end = 4096 };
    a.blocks[1] = .{ .start = 4096, .end = cap };
    a.blocks[2] = .{ .start = cap, .end = cap + 1 };
    try std.testing.expect(r.join(&a));
    try std.testing.expect(r.mutex.tryLock());
    try std.testing.expectEqual(@as(usize, 4096), r.span(&a, 0, 4096, 0));
    r.mutex.unlock();
    try std.testing.expectEqual(cap, r.span(&a, 0, 4096, 0));
    try std.testing.expectEqual(@as(usize, 2), a.cursor);
    r.leave(&a);
    for (r.entries) |ptr| try std.testing.expect(ptr == null);
}

test "projection ranges fall back to exact reads after wider failure" {
    if (!builtin.link_libc) return error.SkipZigTest;
    const Backend = struct {
        calls: usize = 0,
        fail_wide: bool = true,
        pub fn readRunRangeAlloc(self: *@This(), alloc: std.mem.Allocator, _: []const u8, _: u64, len: usize) ![]u8 {
            self.calls += 1;
            if (len > 4) {
                if (self.fail_wide) return error.EndOfStream;
                return alloc.dupe(u8, "datamore");
            }
            return alloc.dupe(u8, "data");
        }
    };
    var backend: Backend = .{};
    var scope: Scope = .{ .previous = active, .slow = true };
    const batch = scope.select(.{ .backend = @intFromPtr(&backend), .generation = 1, .run = 2, .file = std.hash.Wyhash.hash(0, "test") }).?;
    batch.count = 2;
    batch.blocks[0] = .{ .start = 0, .end = 4 };
    batch.blocks[1] = .{ .start = 4, .end = 8 };
    scope.publish(batch);
    try std.testing.expect(scope.selected == batch);
    active = &scope;
    defer {
        active = scope.previous;
        scope.detach();
    }
    const got = try read(&backend, std.testing.allocator, "test", 0, 4);
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualStrings("data", got);
    try std.testing.expectEqual(@as(usize, 2), backend.calls);

    // No caller owns the speculative tail, even on a successful combined read.
    batch.cursor = 0;
    backend.fail_wide = false;
    const widened = try read(&backend, std.testing.allocator, "test", 0, 4);
    defer std.testing.allocator.free(widened);
    try std.testing.expectEqualStrings("data", widened);
    try std.testing.expectEqual(@as(usize, 3), backend.calls);
    try std.testing.expectEqual(@as(usize, 4), scope.extra);
}

test "projection ranges retain both interleaved tables and discard a third" {
    var scope: Scope = .{};
    defer scope.detach();
    const first: Identity = .{ .backend = 1, .generation = 2, .run = 3, .file = 4 };
    var second = first;
    second.file += 1;
    for ([_]Identity{ first, second }) |id| {
        const batch = scope.select(id).?;
        batch.count = 2;
        batch.blocks[0] = .{ .start = 0, .end = 1 };
        batch.blocks[1] = .{ .start = 2, .end = 3 };
        scope.publish(batch);
    }
    for (0..100) |i| {
        try std.testing.expect(scope.select(if (i % 2 == 0) first else second) == null);
        try std.testing.expect(scope.selected == &scope.batches[i % 2]);
    }
    var third = first;
    third.generation += 1;
    try std.testing.expect(scope.select(third) == null and scope.selected == null);
    try std.testing.expect(scope.select(first) == null and scope.selected == &scope.batches[0]);
}
