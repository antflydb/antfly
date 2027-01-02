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
const lexer = @import("sql_parser").lexer;

comptime {
    @import("sql/native_compile.zig").provide();
}

/// One parser builds the tree synchronously. Allocate common nodes from
/// one arena-owned block without a shared-arena atomic operation per node.
/// Any overflow and the block itself have the same lifetime as the result.
pub const SqlSyntaxBuffer = struct {
    first: std.heap.FixedBufferAllocator,
    arena: std.mem.Allocator,

    pub fn init(self: *SqlSyntaxBuffer, arena: *std.heap.ArenaAllocator, tokens: []const lexer.Token, scalar: bool) std.mem.Allocator.Error!std.mem.Allocator {
        const allocator = arena.allocator();
        if (tokens.len < 3 or (!scalar and !tokens[0].isKeyword(.select))) return allocator;
        // The small paths cover a five-node arithmetic expression and a
        // point predicate. Cap the reservation even for very large inputs.
        const bytes: usize = if (tokens.len > 12) 2048 else if (scalar) 912 else 768;
        self.* = .{
            .first = .init(try allocator.alignedAlloc(u8, .@"8", bytes)),
            .arena = allocator,
        };
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *SqlSyntaxBuffer = @ptrCast(@alignCast(raw));
        return std.heap.FixedBufferAllocator.alloc(&self.first, len, alignment, ra) orelse self.arena.rawAlloc(len, alignment, ra);
    }

    fn owner(raw: *anyopaque, buf: []u8) std.mem.Allocator {
        const self: *SqlSyntaxBuffer = @ptrCast(@alignCast(raw));
        return if (self.first.ownsPtr(buf.ptr)) self.first.allocator() else self.arena;
    }

    fn resize(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        return owner(raw, buf).rawResize(buf, alignment, len, ra);
    }

    fn remap(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        return owner(raw, buf).rawRemap(buf, alignment, len, ra);
    }

    fn free(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        owner(raw, buf).rawFree(buf, alignment, ra);
    }
};
