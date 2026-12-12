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
// Linux-only experiment. The single immutable reader owns all page locks.
// Repeated block accesses may populate the remaining budget, never the first
// access. Page-rounded charges conservatively count shared boundary pages twice.
pub const Budget = struct {
    limit: usize,
    used: usize = 0,
    ranges: []?[]const u8,
    mutex: std.Io.Mutex = .init,
    failures: usize = 0,

    pub fn init(a: std.mem.Allocator, count: usize, limit: usize) !Budget {
        if (limit == 0 or limit > 256 * 1024 * 1024) return error.InvalidPinBudget;
        const ranges = try a.alloc(?[]const u8, count + 2);
        @memset(ranges, null);
        return .{ .ranges = ranges, .limit = limit };
    }
    pub fn pin(self: *Budget, slot: usize, data: []const u8) !void {
        if (@import("builtin").os.tag != .linux) return error.RequiresLinux;
        if (data.len == 0) return;
        const page = std.heap.pageSize();
        const start = std.mem.alignBackward(usize, @intFromPtr(data.ptr), page);
        const charge = std.mem.alignForward(usize, @intFromPtr(data.ptr) + data.len, page) - start;
        self.mutex.lockUncancelable(std.testing.io);
        if (self.ranges[slot] != null or charge > self.limit - self.used) {
            self.mutex.unlock(std.testing.io);
            return;
        }
        self.ranges[slot] = data;
        self.used += charge;
        self.mutex.unlock(std.testing.io);
        // No lock across page faults. The reader's generation is pinned by
        // the caller until this returns, even on concurrent accesses.
        if (std.os.linux.mlock(data.ptr, data.len) != 0) {
            self.mutex.lockUncancelable(std.testing.io);
            self.used -= charge;
            self.ranges[slot] = null;
            self.failures += 1;
            self.mutex.unlock(std.testing.io);
            return error.PinFailed;
        }
    }
    pub fn deinit(self: *Budget, a: std.mem.Allocator) void {
        if (@import("builtin").os.tag == .linux) for (self.ranges) |range| {
            if (range) |bytes| _ = std.os.linux.munlock(bytes.ptr, bytes.len);
        };
        a.free(self.ranges);
    }
};
test "generation pin budget rounds partial pages, deduplicates slots and refuses overflow" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const page = std.heap.pageSize();
    const mapping = try std.posix.mmap(null, 3 * page, .{ .READ = true }, .{ .TYPE = .PRIVATE, .ANONYMOUS = true }, -1, 0);
    defer std.posix.munmap(mapping);
    var budget = try Budget.init(std.testing.allocator, 2, page);
    defer budget.deinit(std.testing.allocator);
    try budget.pin(0, mapping[1 .. page + 1]);
    try std.testing.expectEqual(0, budget.used);
    try budget.pin(1, mapping[1..page]);
    try budget.pin(1, mapping[1..page]);
    try budget.pin(2, mapping[page..]);
    try std.testing.expectEqual(page, budget.used);
    try std.testing.expect(budget.ranges[2] == null);
}
