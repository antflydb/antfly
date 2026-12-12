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

//! Allocator that packs model weights into large blocks while they load.

const std = @import("std");

/// Packs weight payloads into 64 MiB blocks while a model loads.
///
/// The wasm allocator adds a header to each allocation and rounds large ones
/// up to a power of two, so the exact power-of-two matrices of a Parakeet
/// encoder would each occupy twice their size. Packed blocks are released
/// together when the model unloads; frees of them are ignored. Small
/// allocations, and every allocation after `finalize`, go to the backing
/// allocator.
pub const WeightPool = struct {
    backing: std.mem.Allocator,
    chunks: std.ArrayListUnmanaged([]align(64) u8) = .empty,
    used: usize = 0,
    packing: bool = true,

    /// Fills exactly 1024 wasm big pages including the allocator's header.
    pub const chunk_len = 64 * 1024 * 1024 - 64;
    pub const min_packed = 64 * 1024;

    pub fn allocator(self: *WeightPool) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn deinit(self: *WeightPool) void {
        for (self.chunks.items) |chunk| self.backing.free(chunk);
        self.chunks.deinit(self.backing);
        self.* = .{ .backing = self.backing };
    }

    pub fn packedBytes(self: *const WeightPool) usize {
        return self.chunks.items.len * chunk_len;
    }

    const vtable = std.mem.Allocator.VTable{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };

    fn owns(self: *const WeightPool, memory: []const u8) bool {
        const address = @intFromPtr(memory.ptr);
        for (self.chunks.items) |chunk| {
            const start = @intFromPtr(chunk.ptr);
            if (address >= start and address < start + chunk.len) return true;
        }
        return false;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *WeightPool = @ptrCast(@alignCast(ctx));
        if (!self.packing or len < min_packed or len > chunk_len or alignment.toByteUnits() > 64)
            return self.backing.rawAlloc(len, alignment, ret_addr);
        if (self.chunks.items.len > 0) {
            const chunk = self.chunks.items[self.chunks.items.len - 1];
            const start = alignment.forward(self.used);
            if (start + len <= chunk.len) {
                self.used = start + len;
                return chunk.ptr + start;
            }
        }
        self.chunks.ensureUnusedCapacity(self.backing, 1) catch return null;
        const chunk = self.backing.alignedAlloc(u8, .@"64", chunk_len) catch return null;
        self.chunks.appendAssumeCapacity(chunk);
        self.used = len;
        return chunk.ptr;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *WeightPool = @ptrCast(@alignCast(ctx));
        if (self.owns(memory)) return new_len <= memory.len;
        return self.backing.rawResize(memory, alignment, new_len, ret_addr);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *WeightPool = @ptrCast(@alignCast(ctx));
        if (self.owns(memory)) return if (new_len <= memory.len) memory.ptr else null;
        return self.backing.rawRemap(memory, alignment, new_len, ret_addr);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *WeightPool = @ptrCast(@alignCast(ctx));
        if (self.owns(memory)) return;
        self.backing.rawFree(memory, alignment, ret_addr);
    }
};

test "weight pool packs large blocks and releases them together" {
    var pool = WeightPool{ .backing = std.testing.allocator };
    defer pool.deinit();
    const a = pool.allocator();
    const first = try a.alloc(u8, 8 * 1024 * 1024);
    const second = try a.alloc(u8, 8 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 1), pool.chunks.items.len);
    try std.testing.expectEqual(@intFromPtr(first.ptr) + first.len, @intFromPtr(second.ptr));
    a.free(first);
    const small = try a.alloc(u8, 16);
    defer a.free(small);
    try std.testing.expect(!pool.owns(small));
    pool.packing = false;
    const later = try a.alloc(u8, 1024 * 1024);
    defer a.free(later);
    try std.testing.expect(!pool.owns(later));
}
