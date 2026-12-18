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

//! Operator-approved publication identities. Names are reusable, table IDs
//! and immutable serving generations are the authorization boundary.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Profile = struct {
    max_concurrent_requests: u16 = 8,
    tables: []const Table,

    pub const Table = struct {
        table_id: u64,
        // Exactly one classification is required. A tenant table must pin
        // both components of a publication that the operator has verified.
        shared_reference: bool = false,
        policy_generation: ?u64 = null,
        catalog_epoch: ?u64 = null,
        tenant_keys: bool = false,

        pub fn requireServing(self: Table, generation: ?u64, epoch: ?u64) !void {
            if (self.policy_generation != generation or self.catalog_epoch != epoch)
                return error.Forbidden;
        }
    };

    pub fn validate(self: Profile) !void {
        if (self.max_concurrent_requests == 0 or self.tables.len > 4096) return error.InvalidConfig;
        for (self.tables, 0..) |entry, i| {
            if (entry.table_id == 0) return error.InvalidConfig;
            for (self.tables[0..i]) |other| if (other.table_id == entry.table_id) return error.InvalidConfig;
            if (entry.shared_reference) {
                if (entry.tenant_keys or entry.policy_generation != null or entry.catalog_epoch != null) return error.InvalidConfig;
            } else if ((entry.policy_generation orelse 0) == 0 or (entry.catalog_epoch orelse 0) == 0) return error.InvalidConfig;
        }
    }

    pub fn lookup(self: Profile, id: u64) !Table {
        for (self.tables) |entry| if (entry.table_id == id) return entry;
        return error.Forbidden;
    }
};

/// Track only in-flight tenants. The slot is held across all statement work,
/// including forwarding, publication checks, and error paths.
pub const Admission = struct {
    mutex: std.Io.Mutex = .init,
    active: std.AutoHashMapUnmanaged([32]u8, u16) = .empty,

    pub const Lease = struct {
        owner: *Admission,
        key: [32]u8,
        pub fn release(self: Lease) void {
            self.owner.mutex.lockUncancelable(std.Options.debug_io);
            defer self.owner.mutex.unlock(std.Options.debug_io);
            const count = self.owner.active.getPtr(self.key).?;
            count.* -= 1;
            if (count.* == 0) _ = self.owner.active.remove(self.key);
        }
    };

    pub fn acquire(self: *Admission, a: Allocator, tenant: []const u8, limit: u16) !Lease {
        if (tenant.len == 0 or limit == 0) return error.Forbidden;
        var key: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(tenant, &key, .{});
        self.mutex.lockUncancelable(std.Options.debug_io);
        defer self.mutex.unlock(std.Options.debug_io);
        const slot = try self.active.getOrPut(a, key);
        if (!slot.found_existing) slot.value_ptr.* = 0;
        if (slot.value_ptr.* >= limit) return error.TenantOverloaded;
        slot.value_ptr.* += 1;
        return .{ .owner = self, .key = key };
    }

    pub fn deinit(self: *Admission, a: Allocator) void {
        std.debug.assert(self.active.count() == 0);
        self.active.deinit(a);
    }
};

test "profile refuses ambiguous, missing, stale and deactivated table generations" {
    const boundary: Profile.Table = .{ .table_id = 1, .policy_generation = 4, .catalog_epoch = 9 };
    const shared: Profile.Table = .{ .table_id = 2, .shared_reference = true };
    const profile: Profile = .{ .tables = &.{ boundary, shared } };
    try profile.validate();
    try std.testing.expectError(error.Forbidden, profile.lookup(3));
    try (try profile.lookup(1)).requireServing(4, 9);
    try std.testing.expectError(error.Forbidden, boundary.requireServing(null, null));
    try std.testing.expectError(error.Forbidden, boundary.requireServing(5, 9));
    try std.testing.expectError(error.Forbidden, boundary.requireServing(4, 10));
    try std.testing.expectError(error.Forbidden, shared.requireServing(4, 9));
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = &.{ shared, shared } }).validate());
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = &.{.{ .table_id = 1 }} }).validate());
    try std.testing.expectError(error.InvalidConfig, (Profile{ .tables = &.{.{ .table_id = 2, .shared_reference = true, .tenant_keys = true }} }).validate());
}

test "a saturated tenant cannot consume another tenant's concurrency budget" {
    var admission: Admission = .{};
    const a = std.testing.allocator;
    defer admission.deinit(a);
    const first = try admission.acquire(a, "busy", 1);
    try std.testing.expectError(error.TenantOverloaded, admission.acquire(a, "busy", 1));
    const second = try admission.acquire(a, "quiet", 1);
    defer second.release();
    first.release();
    const retry = try admission.acquire(a, "busy", 1);
    defer retry.release();
}
