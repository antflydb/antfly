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
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;
const lock = @import("antfly_platform").sync.lockYielding;

/// Opportunistic reuse of large transient allocations in native graph runs.
/// Never wrap a caller's arena, observer or quota allocator. Each outstanding
/// allocation pins the adapter, including results released after session teardown.
/// Only free blocks are pooled. No ownership changes on resize or remap.
pub const DenseWorkspace = struct {
    const Self = @This();
    const Block = struct { bytes: []u8, alignment: Alignment };
    const min = 32 * 1024;
    const max = 8 * 1024 * 1024;
    const limit = 32 * 1024 * 1024;
    const capacity = 48;
    backing: Allocator,
    refs: std.atomic.Value(usize) = .init(1),
    mutex: std.atomic.Mutex = .unlocked,
    active: usize = 0,
    blocks: [capacity]Block = undefined,
    count: usize = 0,
    bytes: usize = 0,

    pub fn forBackend(a: Allocator, native: bool) ?*Self {
        if (!native) return null;
        // Both the CLI's libc allocator and the threaded embedded fallback
        // have process lifetime. Never unwrap a caller-defined allocator.
        const process = @import("antfly_platform").allocator.processAllocator(std.heap.smp_allocator);
        if (a.vtable != std.heap.smp_allocator.vtable and a.vtable != process.vtable) return null;
        return create(a) catch null;
    }

    fn create(backing: Allocator) !*Self {
        const self = try backing.create(Self);
        self.* = .{ .backing = backing };
        return self;
    }

    pub fn allocator(self: *Self) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .free = free, .resize = resize, .remap = remap } };
    }

    pub fn release(self: *Self) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            std.debug.assert(self.active == 0 and self.bytes == 0);
            self.backing.destroy(self);
        }
    }

    pub fn begin(self: *Self) void {
        lock(&self.mutex);
        self.active += 1;
        self.mutex.unlock();
    }

    pub fn end(self: *Self) void {
        var retired: [capacity]Block = undefined;
        lock(&self.mutex);
        self.active -= 1;
        const count = if (self.active == 0) self.count else 0;
        if (count != 0) {
            @memcpy(retired[0..count], self.blocks[0..count]);
            self.count = 0;
            self.bytes = 0;
        }
        self.mutex.unlock();
        for (retired[0..count]) |block| self.backing.rawFree(block.bytes, block.alignment, @returnAddress());
    }

    fn take(self: *Self, len: usize, alignment: Alignment) ?[*]u8 {
        if (len < min or len > max or !self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        var i = self.count;
        while (i != 0) {
            i -= 1;
            const block = self.blocks[i];
            if (block.bytes.len != len or block.alignment != alignment) continue;
            self.count -= 1;
            self.blocks[i] = self.blocks[self.count];
            self.bytes -= len;
            return block.bytes.ptr;
        }
        return null;
    }

    fn put(self: *Self, bytes: []u8, alignment: Alignment) bool {
        if (bytes.len < min or bytes.len > max or !self.mutex.tryLock()) return false;
        defer self.mutex.unlock();
        if (self.active == 0 or self.count == self.blocks.len or bytes.len > limit - self.bytes) return false;
        self.blocks[self.count] = .{ .bytes = bytes, .alignment = alignment };
        self.count += 1;
        self.bytes += bytes.len;
        return true;
    }

    fn alloc(raw: *anyopaque, len: usize, alignment: Alignment, ra: usize) ?[*]u8 {
        const self: *Self = @ptrCast(@alignCast(raw));
        const ptr = self.take(len, alignment) orelse self.backing.rawAlloc(len, alignment, ra) orelse return null;
        _ = self.refs.fetchAdd(1, .monotonic);
        return ptr;
    }
    fn free(raw: *anyopaque, bytes: []u8, alignment: Alignment, ra: usize) void {
        const self: *Self = @ptrCast(@alignCast(raw));
        if (!self.put(bytes, alignment)) self.backing.rawFree(bytes, alignment, ra);
        self.release();
    }
    fn resize(raw: *anyopaque, bytes: []u8, alignment: Alignment, len: usize, ra: usize) bool {
        const self: *Self = @ptrCast(@alignCast(raw));
        return self.backing.rawResize(bytes, alignment, len, ra);
    }
    fn remap(raw: *anyopaque, bytes: []u8, alignment: Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *Self = @ptrCast(@alignCast(raw));
        return self.backing.rawRemap(bytes, alignment, len, ra);
    }
};

test "native detector dense workspace uses exact geometry, drains on last run and permits escaped outputs" {
    const W = DenseWorkspace;
    try std.testing.expect(W.forBackend(std.testing.allocator, true) == null);
    try std.testing.expect(W.forBackend(std.heap.smp_allocator, false) == null);
    const self = try W.create(std.testing.allocator);
    const a = self.allocator();
    self.begin();
    self.begin();
    const original = try a.alloc(u8, W.min);
    const address = @intFromPtr(original.ptr);
    a.free(original);
    try std.testing.expect(self.take(W.min, .of(f32)) == null);
    try std.testing.expect(self.take(W.min + 1, .of(u8)) == null);
    const output = try a.alloc(u8, W.min);
    try std.testing.expectEqual(address, @intFromPtr(output.ptr));
    const scratch = try a.alloc(u8, W.min);
    a.free(scratch);
    self.end();
    try std.testing.expectEqual(W.min, self.bytes);
    self.end();
    try std.testing.expectEqual(0, self.bytes);
    self.release();
    a.free(output);
}

test "native detector workspace is bounded during concurrent runs and handles allocation failure" {
    const W = DenseWorkspace;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
    const failed = try W.create(failing.allocator());
    try std.testing.expectError(error.OutOfMemory, failed.allocator().alloc(u8, W.min));
    failed.release();
    if (comptime @import("builtin").single_threaded) return;
    const self = try W.create(std.testing.allocator);
    defer self.release();
    const Thread = struct {
        fn use(pool: *W) void {
            pool.begin();
            defer pool.end();
            const a = pool.allocator();
            for (0..32) |_| {
                const x = a.alloc(u8, W.min) catch @panic("workspace test allocation");
                @memset(x, 7);
                a.free(x);
            }
        }
    };
    self.begin();
    defer self.end();
    const worker = try std.Thread.spawn(.{}, Thread.use, .{self});
    Thread.use(self);
    worker.join();
    const a = self.allocator();
    var blocks: [W.capacity + 1][]u8 = undefined;
    var live: usize = 0;
    defer for (blocks[0..live]) |x| a.free(x);
    for (&blocks) |*x| {
        x.* = try a.alloc(u8, W.min);
        live += 1;
    }
    while (live > 0) {
        live -= 1;
        a.free(blocks[live]);
    }
    try std.testing.expectEqual(W.capacity, self.count);
    try std.testing.expect(self.bytes <= W.limit);
}
