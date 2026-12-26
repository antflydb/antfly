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

// Keep small allocations out of process-lifetime SMP slabs, while returning
// large, short-lived rebuild and merge buffers directly to the OS.
const cutoff = 32 * 1024;

pub const allocator: Allocator = .{
    .ptr = undefined,
    .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free },
};

fn owner(len: usize) Allocator {
    return if (len <= cutoff) std.heap.c_allocator else std.heap.page_allocator;
}

fn alloc(_: *anyopaque, len: usize, alignment: Alignment, ra: usize) ?[*]u8 {
    return owner(len).rawAlloc(len, alignment, ra);
}

// A successful in-place size change must preserve allocator ownership.
// Let realloc copy across the threshold and release through the old owner.
fn resize(_: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ra: usize) bool {
    const current = owner(memory.len);
    if (current.vtable != owner(len).vtable) return false;
    return current.rawResize(memory, alignment, len, ra);
}

fn remap(_: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ra: usize) ?[*]u8 {
    const current = owner(memory.len);
    if (current.vtable != owner(len).vtable) return null;
    return current.rawRemap(memory, alignment, len, ra);
}

fn free(_: *anyopaque, memory: []u8, alignment: Alignment, ra: usize) void {
    owner(memory.len).rawFree(memory, alignment, ra);
}

test "lite portable restore allocator preserves bytes and alignment across owners" {
    if (comptime !@import("builtin").link_libc) return error.SkipZigTest;
    var memory = try allocator.alignedAlloc(u8, .@"64", cutoff);
    defer allocator.free(memory);
    @memset(memory, 0xa5);
    try std.testing.expect(!allocator.resize(memory, cutoff + 1));
    try std.testing.expect(allocator.remap(memory, cutoff + 1) == null);
    for ([_]usize{ cutoff + 1, cutoff * 3, cutoff, cutoff - 1 }) |len| {
        if (memory.len > cutoff and len <= cutoff) {
            try std.testing.expect(!allocator.resize(memory, len));
            try std.testing.expect(allocator.remap(memory, len) == null);
        }
        memory = try allocator.realloc(memory, len);
        try std.testing.expectEqual(0, @intFromPtr(memory.ptr) % 64);
        try std.testing.expect(std.mem.allEqual(u8, memory[0..@min(len, cutoff)], 0xa5));
    }
}
