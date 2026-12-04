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

//! Per-connection allocation cap shared by messages, prepared statements,
//! portals and backend response arenas. Parallel SQL workers share this cap;
//! admission, child allocation and reclamation are serialized together.
//! The budget must keep its address until all workers and response leases close.
const std = @import("std");

/// The ordinary part of a listener budget is shared across connections. Each
/// admitted connection also has a private allowance for protocol cleanup.
pub const Shared = struct {
    limit: usize,
    used: std.atomic.Value(usize) = .init(0),
    control_used: std.atomic.Value(usize) = .init(0),

    pub fn reserve(self: *Shared, bytes: usize) bool {
        var current = self.used.load(.monotonic);
        while (bytes <= self.limit - current) {
            current = self.used.cmpxchgWeak(current, current + bytes, .monotonic, .monotonic) orelse return true;
        }
        return false;
    }

    pub fn release(self: *Shared, bytes: usize) void {
        const previous = self.used.fetchSub(bytes, .monotonic);
        std.debug.assert(previous >= bytes);
    }
};

pub const Budget = struct {
    child: std.mem.Allocator,
    limit: usize,
    used: usize = 0,
    shared: ?*Shared = null,
    control_limit: usize = 0,
    control_used: usize = 0,
    control: std.atomic.Value(bool) = .init(false),
    mutex: std.atomic.Mutex = .unlocked,

    fn lock(self: *Budget) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    pub fn allocator(self: *Budget) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    // Called under the connection lock. Cleanup credit is fungible within
    // this connection and is returned first when any backing memory retires.
    fn charge(self: *Budget, bytes: usize) bool {
        const control = self.control.load(.acquire);
        const limit = if (control) self.limit else self.limit - self.control_limit;
        if (bytes > limit -| self.used) return false;
        if (self.shared) |shared| {
            if (!shared.reserve(bytes)) {
                if (!control or bytes > self.control_limit - self.control_used) return false;
                self.control_used += bytes;
                _ = shared.control_used.fetchAdd(bytes, .monotonic);
            }
        }
        self.used += bytes;
        return true;
    }

    fn refund(self: *Budget, bytes: usize) void {
        if (self.shared) |shared| {
            const protected = @min(bytes, self.control_used);
            if (protected != 0) {
                self.control_used -= protected;
                _ = shared.control_used.fetchSub(protected, .monotonic);
            }
            shared.release(bytes - protected);
        }
        self.used -= bytes;
    }

    fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Budget = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        if (!self.charge(len)) return null;
        return self.child.rawAlloc(len, alignment, ret_addr) orelse {
            self.refund(len);
            return null;
        };
    }

    fn resize(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *Budget = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        const growth = new_len -| memory.len;
        if (growth != 0 and !self.charge(growth)) return false;
        if (!self.child.rawResize(memory, alignment, new_len, ret_addr)) {
            self.refund(growth);
            return false;
        }
        if (new_len < memory.len) self.refund(memory.len - new_len);
        return true;
    }

    fn remap(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *Budget = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        const growth = new_len -| memory.len;
        if (growth != 0 and !self.charge(growth)) return null;
        const result = self.child.rawRemap(memory, alignment, new_len, ret_addr) orelse {
            self.refund(growth);
            return null;
        };
        if (new_len < memory.len) self.refund(memory.len - new_len);
        return result;
    }

    fn free(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *Budget = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        self.child.rawFree(memory, alignment, ret_addr);
        self.refund(memory.len);
    }
};

test "pgwire memory admission bounds and reclaims connection storage" {
    var budget = Budget{ .child = std.testing.allocator, .limit = 16 };
    const alloc = budget.allocator();
    const first = try alloc.alloc(u8, 12);
    try std.testing.expectError(error.OutOfMemory, alloc.alloc(u8, 5));
    alloc.free(first);
    const second = try alloc.alloc(u8, 16);
    alloc.free(second);
    try std.testing.expectEqual(@as(usize, 0), budget.used);
}

test "pgwire nested connection budgets serialize concurrent allocation and reclamation" {
    var parent: Budget = .{ .child = std.testing.allocator, .limit = 2048 };
    var budget: Budget = .{ .child = parent.allocator(), .limit = 1024 };
    const Worker = struct {
        a: std.mem.Allocator,
        failure: std.atomic.Value(bool) = .init(false),
        fn run(self: *@This()) void {
            for (0..1024) |_| {
                const initial = self.a.alloc(u8, 64) catch {
                    self.failure.store(true, .release);
                    return;
                };
                const grown = self.a.realloc(initial, 128) catch {
                    self.a.free(initial);
                    self.failure.store(true, .release);
                    return;
                };
                const shrunk = self.a.realloc(grown, 32) catch {
                    self.a.free(grown);
                    self.failure.store(true, .release);
                    return;
                };
                self.a.free(shrunk);
                if (self.a.alloc(u8, 2049)) |invalid| {
                    self.a.free(invalid);
                    self.failure.store(true, .release);
                    return;
                } else |err| {
                    if (err != error.OutOfMemory) {
                        self.failure.store(true, .release);
                        return;
                    }
                }
            }
        }
    };
    var worker: Worker = .{ .a = budget.allocator() };
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    {
        defer for (threads[0..started]) |thread| thread.join();
        for (&threads) |*thread| {
            thread.* = try std.Thread.spawn(.{}, Worker.run, .{&worker});
            started += 1;
        }
    }
    try std.testing.expect(!worker.failure.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), budget.used);
    try std.testing.expectEqual(@as(usize, 0), parent.used);
}

test "pgwire cleanup can borrow private credit at the shared session limit" {
    var shared = Shared{ .limit = 16 };
    var a = Budget{ .child = std.testing.allocator, .limit = 24, .control_limit = 8, .shared = &shared };
    var b = Budget{ .child = std.testing.allocator, .limit = 24, .control_limit = 8, .shared = &shared };
    const held = try a.allocator().alloc(u8, 16);
    try std.testing.expectError(error.OutOfMemory, b.allocator().alloc(u8, 1));
    a.control.store(true, .release);
    const cleanup = try a.allocator().alloc(u8, 8);
    try std.testing.expectEqual(@as(usize, 8), shared.control_used.load(.monotonic));
    try std.testing.expectError(error.OutOfMemory, a.allocator().alloc(u8, 1));
    a.allocator().free(held);
    a.allocator().free(cleanup);
    const reused = try b.allocator().alloc(u8, 16);
    b.allocator().free(reused);
    try std.testing.expectEqual(@as(usize, 0), shared.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), shared.control_used.load(.monotonic));
}
