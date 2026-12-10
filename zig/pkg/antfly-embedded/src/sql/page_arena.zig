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

//! A bump arena for budgeted statement memory. `std.heap.ArenaAllocator`
//! asks its child for each new node at 1.5x everything it already holds, so
//! under a statement budget it fails while most of the budget is still free.
//! Chunks here double from a small first step up to a fixed cap, or are
//! exactly the request when larger, and a step that does not fit falls back
//! to the exact request, so the arena's footprint tracks what it holds even
//! when many short-lived arenas share one budget.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;

pub const PageArena = struct {
    child: Allocator,
    head: ?*Chunk = null,
    next_step: usize = first_step,

    const first_step: usize = 1024;
    const max_step: usize = 16 * 1024;

    const Chunk = struct {
        next: ?*Chunk,
        capacity: usize,
        used: usize,

        fn bytes(self: *Chunk) [*]u8 {
            return @as([*]u8, @ptrCast(self)) + @sizeOf(Chunk);
        }

        fn backing(self: *Chunk) []align(@alignOf(Chunk)) u8 {
            const base: [*]align(@alignOf(Chunk)) u8 = @ptrCast(self);
            return base[0 .. @sizeOf(Chunk) + self.capacity];
        }
    };

    pub fn init(child: Allocator) PageArena {
        return .{ .child = child };
    }

    pub fn deinit(self: *PageArena) void {
        var chunk = self.head;
        while (chunk) |current| {
            chunk = current.next;
            self.child.rawFree(current.backing(), .of(Chunk), @returnAddress());
        }
        self.* = undefined;
    }

    /// Frees everything allocated so far but keeps the newest chunk, the
    /// largest one a page needed, so the next page of similar size allocates
    /// nothing from the child.
    pub fn reset(self: *PageArena) void {
        const keep = self.head orelse return;
        var chunk = keep.next;
        while (chunk) |current| {
            chunk = current.next;
            self.child.rawFree(current.backing(), .of(Chunk), @returnAddress());
        }
        keep.next = null;
        keep.used = 0;
    }

    pub fn allocator(self: *PageArena) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn fitInto(chunk: *Chunk, len: usize, alignment: Alignment) ?[*]u8 {
        const base = @intFromPtr(chunk.bytes());
        const start = alignment.forward(base + chunk.used) - base;
        if (start > chunk.capacity or len > chunk.capacity - start) return null;
        chunk.used = start + len;
        return chunk.bytes() + start;
    }

    fn newChunk(self: *PageArena, capacity: usize) ?*Chunk {
        const size = std.math.add(usize, @sizeOf(Chunk), capacity) catch return null;
        const raw = self.child.rawAlloc(size, .of(Chunk), @returnAddress()) orelse return null;
        const chunk: *Chunk = @ptrCast(@alignCast(raw));
        chunk.* = .{ .next = self.head, .capacity = capacity, .used = 0 };
        self.head = chunk;
        return chunk;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, _: usize) ?[*]u8 {
        const self: *PageArena = @ptrCast(@alignCast(ctx));
        if (self.head) |chunk| if (fitInto(chunk, len, alignment)) |ptr| return ptr;
        const exact = std.math.add(usize, len, alignment.toByteUnits() - 1) catch return null;
        const step = self.next_step;
        const chunk = (if (exact < step) self.newChunk(step) else null) orelse self.newChunk(exact) orelse return null;
        self.next_step = @min(max_step, step * 2);
        return fitInto(chunk, len, alignment);
    }

    /// Only the newest allocation of the current chunk can change size.
    fn isLast(self: *PageArena, memory: []u8) ?*Chunk {
        const chunk = self.head orelse return null;
        const end = @intFromPtr(memory.ptr) + memory.len;
        return if (end == @intFromPtr(chunk.bytes()) + chunk.used) chunk else null;
    }

    fn resize(ctx: *anyopaque, memory: []u8, _: Alignment, new_len: usize, _: usize) bool {
        const self: *PageArena = @ptrCast(@alignCast(ctx));
        if (new_len <= memory.len) {
            if (self.isLast(memory)) |chunk| chunk.used -= memory.len - new_len;
            return true;
        }
        const chunk = self.isLast(memory) orelse return false;
        if (new_len - memory.len > chunk.capacity - chunk.used) return false;
        chunk.used = chunk.used - memory.len + new_len;
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        return if (resize(ctx, memory, alignment, new_len, ret_addr)) memory.ptr else null;
    }

    fn free(ctx: *anyopaque, memory: []u8, _: Alignment, _: usize) void {
        const self: *PageArena = @ptrCast(@alignCast(ctx));
        if (self.isLast(memory)) |chunk| chunk.used -= memory.len;
    }
};

test "page arena grows from a small step and falls back to the exact request under a tight parent" {
    var budget = std.heap.FixedBufferAllocator.init(blk: {
        const S = struct {
            var buffer: [40 * 1024]u8 align(16) = undefined;
        };
        break :blk &S.buffer;
    });
    var arena = PageArena.init(budget.allocator());
    defer arena.deinit();
    const a = arena.allocator();
    // Large requests take exact chunks; a small one still fits beside them.
    _ = try a.alloc(u8, 15 * 1024);
    _ = try a.alloc(u8, 15 * 1024);
    _ = try a.alloc(u8, 4 * 1024);
    var list: std.ArrayList(u32) = .empty;
    for (0..64) |i| try list.append(a, @intCast(i));
    try std.testing.expectEqual(@as(u32, 63), list.items[63]);
}

test "page arena reset keeps one chunk for the next page" {
    var counting = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var arena = PageArena.init(counting.allocator());
    defer arena.deinit();
    for (0..8) |_| {
        const a = arena.allocator();
        for (0..4) |_| _ = try a.alloc(u8, 900);
        arena.reset();
    }
    const after_warmup = counting.allocations;
    for (0..32) |_| {
        _ = try arena.allocator().alloc(u8, 900);
        arena.reset();
    }
    try std.testing.expectEqual(after_warmup, counting.allocations);
}

test "page arena rejects unrepresentable allocations and growth" {
    var arena = PageArena.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, std.math.maxInt(usize)));
    _ = try a.alloc(u8, 1);
    const last = try a.alloc(u8, 2);
    try std.testing.expect(!a.resize(last, std.math.maxInt(usize)));
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, std.math.maxInt(usize)));
}
