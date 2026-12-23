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
const Atomic = @import("antfly_platform").atomic.Value(u64);
const Allocator = std.mem.Allocator;

/// The manager shares one hard limit across both directions and every index.
/// Reserve new tables before releasing old storage, including rehash peaks.
/// No calls into eviction or resource admission while holding a map stripe.
pub const Budget = struct {
    limit: u64 = 128 << 20,
    total: Atomic = .init(0),
    forward: Atomic = .init(0),
    reverse: Atomic = .init(0),
    bypasses: Atomic = .init(0),

    pub fn init(hard: u64) Budget {
        const automatic = if (hard == 0) 128 << 20 else @min(hard / 32, 128 << 20);
        const mib = @import("antfly_platform").env.getenvU64("ANTFLY_DENSE_ORDINAL_MAP_MIB") orelse return .{ .limit = automatic };
        return .{ .limit = @as(u64, @min(mib, 4096)) << 20 };
    }

    fn reserve(self: *Budget, len: usize) bool {
        var used = self.total.load(.monotonic);
        while (len <= self.limit -| used) {
            used = self.total.cmpxchgWeak(used, used + len, .monotonic, .monotonic) orelse return true;
        }
        _ = self.bypasses.fetchAdd(1, .monotonic);
        return false;
    }
};

/// Stack adapter used only on table growth and destruction. Hash maps
/// never retain this allocator. A budget miss is distinct from a heap OOM.
pub const TableAllocator = struct {
    backing: Allocator,
    budget: *Budget,
    forward: bool,
    refused: bool = false,

    pub fn allocator(self: *TableAllocator) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = Allocator.noResize, .remap = Allocator.noRemap, .free = free } };
    }

    fn counter(self: *TableAllocator) *Atomic {
        return if (self.forward) &self.budget.forward else &self.budget.reverse;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *TableAllocator = @ptrCast(@alignCast(ctx));
        if (!self.budget.reserve(len)) {
            self.refused = true;
            return null;
        }
        const ptr = self.backing.rawAlloc(len, alignment, ra) orelse {
            _ = self.budget.total.fetchSub(len, .monotonic);
            return null;
        };
        _ = self.counter().fetchAdd(len, .monotonic);
        return ptr;
    }

    fn free(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *TableAllocator = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(buf, alignment, ra);
        _ = self.counter().fetchSub(buf.len, .monotonic);
        _ = self.budget.total.fetchSub(buf.len, .monotonic);
    }
};
