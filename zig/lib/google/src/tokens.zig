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

//! Access tokens shared by short-lived credential sources in one process.

const std = @import("std");
const builtin = @import("builtin");
const platform = @import("antfly_platform");

const Allocator = std.mem.Allocator;

pub const AccessToken = struct {
    value: []u8,
    expires_at_s: u64,

    pub fn deinit(self: *AccessToken, alloc: Allocator) void {
        alloc.free(self.value);
        self.* = undefined;
    }
};

/// One identity's token and refresh ownership.
pub const TokenSlot = struct {
    alloc: Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    cached: ?AccessToken = null,
    refreshing: bool = false,

    pub fn lock(self: *TokenSlot) void {
        while (!self.mutex.tryLock()) platform.time.yieldNow();
    }

    pub fn clear(self: *TokenSlot) void {
        if (self.cached) |*token| token.deinit(self.alloc);
        self.cached = null;
    }
};

/// Tokens keyed by a digest of the whole identity, so short-lived clients (one
/// per fetched document) do not each request a token. Idle slots are kept until
/// another identity needs the space.
pub const SharedTokens = struct {
    pub const Key = [std.crypto.hash.sha2.Sha256.digest_length]u8;
    const Entry = struct {
        key: Key = undefined,
        used: bool = false,
        references: usize = 0,
        slot: TokenSlot = .{ .alloc = shared_allocator },
    };

    mutex: std.atomic.Mutex = .unlocked,
    entries: [64]Entry = @splat(.{}),

    fn lock(self: *SharedTokens) void {
        while (!self.mutex.tryLock()) platform.time.yieldNow();
    }

    /// Null when every slot belongs to a live source.
    pub fn acquire(self: *SharedTokens, key: Key) ?*TokenSlot {
        self.lock();
        defer self.mutex.unlock();
        var free: ?*Entry = null;
        for (&self.entries) |*entry| {
            if (entry.used and std.mem.eql(u8, &entry.key, &key)) {
                entry.references += 1;
                return &entry.slot;
            }
            if (entry.references != 0) continue;
            if (free == null or expiry(entry) < expiry(free.?)) free = entry;
        }
        const entry = free orelse return null;
        entry.slot.clear();
        entry.key = key;
        entry.used = true;
        entry.references = 1;
        return &entry.slot;
    }

    pub fn release(self: *SharedTokens, slot: *TokenSlot) void {
        const entry: *Entry = @fieldParentPtr("slot", slot);
        self.lock();
        defer self.mutex.unlock();
        entry.references -= 1;
    }

    fn expiry(entry: *const Entry) u64 {
        return if (entry.slot.cached) |token| token.expires_at_s else 0;
    }

    /// Free every token. Only for a table that no source uses.
    pub fn deinit(self: *SharedTokens) void {
        for (&self.entries) |*entry| entry.slot.clear();
        self.* = undefined;
    }
};

const shared_allocator = if (builtin.single_threaded) std.heap.page_allocator else std.heap.smp_allocator;
pub var process: SharedTokens = .{};

/// Length-prefixed, so adjacent fields cannot run together.
pub fn updateField(hasher: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    var length: [8]u8 = undefined;
    std.mem.writeInt(u64, &length, value.len, .little);
    hasher.update(&length);
    hasher.update(value);
}

test "full token tables evict only idle identities" {
    var table: SharedTokens = .{};
    defer table.deinit();
    var key: SharedTokens.Key = @splat(0);
    const first = table.acquire(key).?;
    first.cached = .{ .value = try first.alloc.dupe(u8, "token"), .expires_at_s = 100 };
    for (1..table.entries.len) |index| {
        key[0] = @intCast(index);
        try std.testing.expect(table.acquire(key).? != first);
    }
    key[0] = 200;
    try std.testing.expect(table.acquire(key) == null);
    table.release(first);
    const reused = table.acquire(key).?;
    try std.testing.expect(reused == first and reused.cached == null);
}
