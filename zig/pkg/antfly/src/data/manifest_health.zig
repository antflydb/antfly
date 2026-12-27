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

//! Only the startup inspector advances a pass. Warmup can report a failure
//! concurrently, so an older observation must never clear a newer failure.
//! Retain only unreadable local groups and retry them alongside targeted work.
const std = @import("std");
const Health = @This();

const Failure = struct { failed: u64, seen: u64 };
groups: std.array_hash_map.Auto(u64, Failure) = .empty,
mutex: std.atomic.Mutex = .unlocked,
pass: u64 = 0,
untracked: ?u64 = null,
unhealthy: std.atomic.Value(bool) = .init(false),

pub fn deinit(self: *Health, alloc: std.mem.Allocator) void {
    self.groups.deinit(alloc);
}

fn lock(self: *Health) void {
    while (!self.mutex.tryLock()) std.Thread.yield() catch {};
}

pub fn degraded(self: *const Health) bool {
    return self.unhealthy.load(.acquire);
}

pub fn record(self: *Health, alloc: std.mem.Allocator, group: u64) void {
    self.lock();
    defer self.mutex.unlock();
    self.unhealthy.store(true, .release);
    self.groups.put(alloc, group, .{ .failed = self.pass, .seen = self.pass }) catch {
        // A failed allocation loses the identity, never the failure. Only
        // another complete, uncontended inspection can discharge it.
        self.untracked = self.pass;
    };
}

pub fn begin(self: *Health) bool {
    self.lock();
    defer self.mutex.unlock();
    self.pass +%= 1;
    return self.untracked != null;
}

/// Called for each current local route, including scheduled schema work.
pub fn needsRetry(self: *Health, group: u64) bool {
    if (!self.degraded()) return false;
    self.lock();
    defer self.mutex.unlock();
    const failure = self.groups.getPtr(group) orelse return false;
    failure.seen = self.pass;
    return true;
}

pub fn resolved(self: *Health, group: u64) void {
    if (!self.degraded()) return;
    self.lock();
    defer self.mutex.unlock();
    const failure = self.groups.get(group) orelse return;
    if (failure.failed != self.pass) _ = self.groups.swapRemove(group);
}

/// Only finish after an authoritative placement scan. Dropped or relocated
/// groups no longer affect this server. Incomplete scans never prune.
pub fn finish(self: *Health, complete: bool) void {
    self.lock();
    defer self.mutex.unlock();
    var i = self.groups.count();
    while (i != 0) {
        i -= 1;
        if (self.groups.values()[i].seen != self.pass) self.groups.swapRemoveAt(i);
    }
    if (complete and self.untracked != self.pass) self.untracked = null;
    self.unhealthy.store(self.groups.count() != 0 or self.untracked != null, .release);
}

test "manifest health resolves only inspected groups and fences racing failures" {
    const a = std.testing.allocator;
    var h: Health = .{};
    defer h.deinit(a);
    h.record(a, 1);
    h.record(a, 2);
    try std.testing.expect(!h.begin());
    try std.testing.expect(h.needsRetry(1));
    try std.testing.expect(h.needsRetry(2));
    try std.testing.expect(!h.needsRetry(3));
    h.resolved(1);
    // A failed warmup races this inspection of group 2.
    h.record(a, 2);
    h.resolved(2);
    h.finish(true);
    try std.testing.expect(h.degraded());
    _ = h.begin();
    try std.testing.expect(!h.needsRetry(1));
    try std.testing.expect(h.needsRetry(2));
    h.finish(false); // Group 2 was busy.
    try std.testing.expect(h.degraded());
    _ = h.begin();
    try std.testing.expect(h.needsRetry(2));
    h.resolved(2);
    h.finish(false); // An unrelated group was busy.
    try std.testing.expect(!h.degraded());
    h.record(a, 4);
    _ = h.begin();
    h.finish(true); // Group 4 was dropped.
    try std.testing.expect(!h.degraded());
}

test "manifest health fails closed on allocation failure until a clean full scan" {
    var h: Health = .{};
    defer h.deinit(std.testing.allocator);
    _ = h.begin();
    h.record(std.testing.failing_allocator, 4);
    h.finish(true);
    try std.testing.expect(h.degraded());
    try std.testing.expect(h.begin());
    h.finish(false);
    try std.testing.expect(h.begin());
    h.finish(true);
    try std.testing.expect(!h.degraded());
}
