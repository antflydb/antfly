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

// Inject loss of the sync acknowledgment after the WAL accepted an append.
pub const MemoryWal = struct {
    allocator: std.mem.Allocator,
    rows: std.ArrayList([]u8) = .empty,
    reads: usize = 0,
    cancel_read: bool = false,
    fail_sync: bool = false,
    hole: ?u64 = null,

    pub fn lastLsn(self: *MemoryWal) u64 {
        return self.rows.items.len;
    }
    pub fn readAt(self: *MemoryWal, a: std.mem.Allocator, lsn: u64) !?struct { lsn: u64, data: []u8 } {
        self.reads += 1;
        if (self.cancel_read) return error.Canceled;
        if (self.hole == lsn) return null;
        return .{ .lsn = lsn, .data = try a.dupe(u8, self.rows.items[lsn - 1]) };
    }
    pub fn appendAt(self: *MemoryWal, lsn: u64, data: []const u8) !u64 {
        if (lsn != 1 or self.rows.items.len != 0) return error.WalLsnMismatch;
        return self.append(data);
    }
    pub fn append(self: *MemoryWal, data: []const u8) !u64 {
        const a = self.allocator;
        const owned = try a.dupe(u8, data);
        errdefer a.free(owned);
        try self.rows.append(a, owned);
        return self.rows.items.len;
    }
    pub fn sync(self: *MemoryWal, _: bool) !void {
        if (self.fail_sync) return error.SyncFailure;
    }
    pub fn deinit(self: *MemoryWal) void {
        for (self.rows.items) |r| self.allocator.free(r);
        self.rows.deinit(self.allocator);
    }
};
