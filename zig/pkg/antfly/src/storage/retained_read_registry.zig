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

//! Bounded owner-side lifetime authority for retained read RPC capabilities.
//! Scope must be computed from authenticated ingress, not copied from the body.
//! Capture and paging callbacks run outside the registry lock. An exclusive
//! borrow serializes cursor advancement; revocation defers destruction until
//! that borrow ends. The transport must cancel in-flight work on disconnect.
const std = @import("std");

pub const Scope = struct {
    principal: [32]u8,
    authorization_revision: u64,
    table_id: u64,
    group_id: u64,
    topology_revision: u64,
    schema_version: u32,
};
pub const Token = struct { incarnation: u128, sequence: u64, slot: u32 };
pub const Kind = enum { capture, snapshot, cursor, graph_snapshot, ranked };
pub const Resource = struct {
    ptr: *anyopaque,
    close: *const fn (*anyopaque) void,
    kind: Kind,
    /// Optional owner-owned cancellation signal whose lifetime extends through
    /// close. Native page/capture work must use this rather than an RPC stack
    /// token. Revocation sets it even when destruction waits for a borrower.
    cancellation: ?*std.atomic.Value(bool) = null,
};

pub const Registry = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    incarnation: u128,
    slots: []Slot,
    max_per_principal: usize,
    max_lease_ns: u64,
    mutex: std.Io.Mutex = .init,
    sequence: u64 = 0,
    sweep_position: usize = 0,

    const Slot = struct {
        entry: ?Entry = null,
    };
    const Entry = struct {
        token: Token,
        scope: Scope,
        connection: u128,
        expires_ns: u64,
        resource: Resource,
        borrowed: bool = false,
        revoked: bool = false,
    };
    pub const Borrow = struct {
        registry: ?*Registry,
        slot: usize,
        resource: Resource,

        /// Check after native work and before publishing its result. Expiry or
        /// disconnect may race a running page/capture even though destruction
        /// is safely deferred. A transport must discard that result on error.
        pub fn validate(self: *const Borrow, now_ns: u64) !void {
            const registry = self.registry orelse return error.RetainedReadExpired;
            registry.mutex.lockUncancelable(registry.io);
            defer registry.mutex.unlock(registry.io);
            std.debug.assert(registry.slots[self.slot].entry.?.borrowed);
            var retired: ?Resource = null;
            defer std.debug.assert(retired == null);
            try registry.requireLive(self.slot, now_ns, &retired);
        }

        pub fn deinit(self: *Borrow) void {
            const registry = self.registry orelse return;
            self.registry = null;
            registry.mutex.lockUncancelable(registry.io);
            const slot = &registry.slots[self.slot];
            const entry = &slot.entry.?;
            std.debug.assert(entry.borrowed);
            entry.borrowed = false;
            const retired = if (entry.revoked) entry.resource else null;
            if (retired != null) slot.entry = null;
            registry.unlockAndRelease(retired);
        }
    };

    /// Incarnation is a fresh process-start nonce, never reused after restart.
    /// The token is not authentication; every request must also match Scope.
    pub fn init(alloc: std.mem.Allocator, io: std.Io, incarnation: u128, capacity: usize, max_per_principal: usize, max_lease_ns: u64) !Registry {
        if (incarnation == 0 or capacity == 0 or capacity > 4096 or max_per_principal == 0 or max_per_principal > capacity or max_lease_ns == 0) return error.InvalidRetainedReadLimits;
        const slots = try alloc.alloc(Slot, capacity);
        @memset(slots, .{});
        return .{ .alloc = alloc, .io = io, .incarnation = incarnation, .slots = slots, .max_per_principal = max_per_principal, .max_lease_ns = max_lease_ns };
    }

    /// Shutdown must join all request tasks before destroying the registry.
    pub fn deinit(self: *Registry) void {
        for (self.slots) |slot| if (slot.entry) |entry| {
            std.debug.assert(!entry.borrowed);
            entry.resource.close(entry.resource.ptr);
        };
        self.alloc.free(self.slots);
        self.* = undefined;
    }

    /// Ownership transfers only on success; failure leaves cleanup to caller.
    /// All times use the same owner monotonic clock, never client wall time.
    pub fn insert(self: *Registry, scope: Scope, connection: u128, now_ns: u64, expires_ns: u64, resource: Resource) !Token {
        if (expires_ns <= now_ns or expires_ns - now_ns > self.max_lease_ns) return error.InvalidRetainedReadLease;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        var available: ?usize = null;
        var principal_count: usize = 0;
        for (self.slots, 0..) |slot, i| {
            if (slot.entry) |entry| {
                if (std.mem.eql(u8, &entry.scope.principal, &scope.principal)) principal_count += 1;
            } else if (available == null) available = i;
        }
        if (principal_count >= self.max_per_principal) return error.RetainedReadAdmissionExceeded;
        const index = available orelse return error.RetainedReadAdmissionExceeded;
        self.sequence = std.math.add(u64, self.sequence, 1) catch return error.RetainedReadTokenExhausted;
        const token = Token{ .incarnation = self.incarnation, .sequence = self.sequence, .slot = @intCast(index) };
        self.slots[index].entry = .{ .token = token, .scope = scope, .connection = connection, .expires_ns = expires_ns, .resource = resource };
        return token;
    }

    pub fn borrow(self: *Registry, token: Token, scope: Scope, kind: Kind, now_ns: u64) !Borrow {
        self.mutex.lockUncancelable(self.io);
        var retired: ?Resource = null;
        defer self.unlockAndRelease(retired);
        const index = self.find(token) orelse return error.RetainedReadNotFound;
        const entry = &self.slots[index].entry.?;
        if (!std.meta.eql(entry.scope, scope)) return error.RetainedReadScopeChanged;
        try self.requireLive(index, now_ns, &retired);
        if (entry.resource.kind != kind) return error.InvalidRetainedReadKind;
        if (entry.borrowed) return error.RetainedReadBusy;
        entry.borrowed = true;
        return .{ .registry = self, .slot = index, .resource = entry.resource };
    }

    pub fn close(self: *Registry, token: Token, scope: Scope) !void {
        self.mutex.lockUncancelable(self.io);
        const index = self.find(token) orelse {
            self.mutex.unlock(self.io);
            return; // idempotent cleanup, including response loss
        };
        if (!std.meta.eql(self.slots[index].entry.?.scope, scope)) {
            self.mutex.unlock(self.io);
            return error.RetainedReadScopeChanged;
        }
        self.unlockAndRelease(self.revoke(index));
    }

    /// Extend only an existing immutable cut, never its mutation capture or a
    /// stateful cursor. The authenticated scope AND original connection must
    /// match. Expired/revoked cuts cannot be revived even before the sweeper
    /// reaches them. Renewal is O(1), does not allocate or borrow the resource,
    /// and can run while a reader holds it without changing that reader's cut.
    pub fn renewSnapshot(self: *Registry, token: Token, scope: Scope, connection: u128, now_ns: u64, expires_ns: u64) !void {
        if (expires_ns <= now_ns or expires_ns - now_ns > self.max_lease_ns) return error.InvalidRetainedReadLease;
        self.mutex.lockUncancelable(self.io);
        var retired: ?Resource = null;
        defer self.unlockAndRelease(retired);
        const index = self.find(token) orelse return error.RetainedReadNotFound;
        const entry = &self.slots[index].entry.?;
        if (!std.meta.eql(entry.scope, scope) or connection == 0 or entry.connection != connection) return error.RetainedReadScopeChanged;
        try self.requireLive(index, now_ns, &retired);
        if (entry.resource.kind != .snapshot) return error.InvalidRetainedReadKind;
        // Delayed duplicate heartbeats must not shorten a newer lease.
        entry.expires_ns = @max(entry.expires_ns, expires_ns);
    }

    /// Bounded maintenance: at most budget slots and callbacks per invocation.
    /// A periodic owner task must call this even when no new RPCs arrive.
    pub fn expire(self: *Registry, now_ns: u64, budget: usize) void {
        for (0..@min(budget, self.slots.len)) |_| {
            self.mutex.lockUncancelable(self.io);
            const index = self.sweep_position;
            self.sweep_position = (index + 1) % self.slots.len;
            const resource = if (self.slots[index].entry) |entry|
                if (now_ns >= entry.expires_ns) self.revoke(index) else null
            else
                null;
            self.unlockAndRelease(resource);
        }
    }

    pub fn disconnect(self: *Registry, connection: u128) void {
        for (0..self.slots.len) |index| {
            self.mutex.lockUncancelable(self.io);
            const resource = if (self.slots[index].entry) |entry|
                if (entry.connection == connection) self.revoke(index) else null
            else
                null;
            self.unlockAndRelease(resource);
        }
    }

    /// RPC cleanup after a response was lost before the caller learned its
    /// token. Unlike local transport shutdown this must match current scope;
    /// a caller-chosen connection identifier is never cross-principal authority.
    pub fn disconnectScoped(self: *Registry, scope: Scope, connection: u128) void {
        for (0..self.slots.len) |index| {
            self.mutex.lockUncancelable(self.io);
            const resource = if (self.slots[index].entry) |entry|
                if (entry.connection == connection and std.meta.eql(entry.scope, scope)) self.revoke(index) else null
            else
                null;
            self.unlockAndRelease(resource);
        }
    }

    // Look up and authenticate first. The first observation of expiry is
    // terminal even if a later request sampled an earlier clock value.
    // A live borrow defers physical teardown, never cancellation.
    fn requireLive(self: *Registry, index: usize, now_ns: u64, retired: *?Resource) !void {
        const entry = &self.slots[index].entry.?;
        if (entry.revoked) return error.RetainedReadExpired;
        if (now_ns < entry.expires_ns) return;
        retired.* = self.revoke(index);
        return error.RetainedReadExpired;
    }

    fn unlockAndRelease(self: *Registry, retired: ?Resource) void {
        self.mutex.unlock(self.io);
        if (retired) |resource| resource.close(resource.ptr);
    }

    fn find(self: *Registry, token: Token) ?usize {
        if (token.incarnation != self.incarnation or token.slot >= self.slots.len) return null;
        if (self.slots[token.slot].entry) |entry| {
            if (entry.token.sequence == token.sequence) return token.slot;
        }
        return null;
    }
    fn revoke(self: *Registry, index: usize) ?Resource {
        const entry = &self.slots[index].entry.?;
        entry.revoked = true;
        if (entry.resource.cancellation) |signal| signal.store(true, .release);
        if (entry.borrowed) return null;
        const resource = entry.resource;
        self.slots[index].entry = null;
        return resource;
    }
};

test "retained read registry fences identity, bounds admission and defers close while borrowed" {
    const Counter = struct {
        closed: usize = 0,
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closed += 1;
        }
    };
    var counter: Counter = .{};
    var cancelled = std.atomic.Value(bool).init(false);
    var registry = try Registry.init(std.testing.allocator, std.testing.io, 5, 2, 1, 100);
    defer registry.deinit();
    const scope = Scope{ .principal = @splat(7), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
    const resource = Resource{ .ptr = &counter, .close = Counter.close, .kind = .cursor, .cancellation = &cancelled };
    const token = try registry.insert(scope, 10, 1, 100, resource);
    try std.testing.expectError(error.RetainedReadAdmissionExceeded, registry.insert(scope, 10, 1, 100, resource));
    var changed = scope;
    changed.authorization_revision += 1;
    try std.testing.expectError(error.RetainedReadScopeChanged, registry.borrow(token, changed, .cursor, 2));
    var borrow = try registry.borrow(token, scope, .cursor, 2);
    try std.testing.expectError(error.RetainedReadBusy, registry.borrow(token, scope, .cursor, 2));
    registry.disconnect(10);
    try std.testing.expect(cancelled.load(.acquire));
    try std.testing.expectEqual(0, counter.closed);
    try std.testing.expectError(error.RetainedReadExpired, borrow.validate(2));
    try std.testing.expectError(error.RetainedReadExpired, registry.borrow(token, scope, .cursor, 2));
    borrow.deinit();
    borrow.deinit();
    try std.testing.expectEqual(1, counter.closed);
    try registry.close(token, scope);
    const second = try registry.insert(scope, 10, 1, 100, resource);
    try std.testing.expect(second.sequence != token.sequence);
    try std.testing.expectError(error.RetainedReadNotFound, registry.borrow(token, scope, .cursor, 2));
    registry.expire(100, 2);
    try std.testing.expectEqual(2, counter.closed);
    try std.testing.expectError(error.RetainedReadNotFound, registry.borrow(second, scope, .cursor, 100));
}

test "retained read snapshot renewal preserves borrowed cuts and never shortens leases" {
    const Counter = struct {
        closed: usize = 0,
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closed += 1;
        }
    };
    var counter: Counter = .{};
    var cancelled = std.atomic.Value(bool).init(false);
    var registry = try Registry.init(std.testing.allocator, std.testing.io, 7, 1, 1, 100);
    defer registry.deinit();
    const scope = Scope{ .principal = @splat(7), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
    const token = try registry.insert(scope, 10, 1, 50, .{ .ptr = &counter, .close = Counter.close, .kind = .snapshot, .cancellation = &cancelled });
    var active = try registry.borrow(token, scope, .snapshot, 40);
    defer active.deinit();
    try registry.renewSnapshot(token, scope, 10, 40, 140);
    try registry.renewSnapshot(token, scope, 10, 41, 70);
    registry.expire(50, 1);
    try active.validate(139);
    try std.testing.expect(!cancelled.load(.acquire));
    try std.testing.expectEqual(0, counter.closed);
    // Revocation wins over a later renewal, even while destruction waits for
    // the borrower. It cannot clear cancellation or resurrect the resource.
    registry.disconnectScoped(scope, 10);
    try std.testing.expectError(error.RetainedReadExpired, registry.renewSnapshot(token, scope, 10, 139, 239));
    try std.testing.expect(cancelled.load(.acquire));
    active.deinit();
    try std.testing.expectEqual(1, counter.closed);
    try std.testing.expectError(error.RetainedReadNotFound, registry.renewSnapshot(token, scope, 10, 139, 239));
}

test "retained read snapshot renewal rejects changed authority stale tokens and mutable resources" {
    const Cleanup = struct {
        fn close(_: *anyopaque) void {}
    };
    var context: u8 = 0;
    var registry = try Registry.init(std.testing.allocator, std.testing.io, 7, 1, 1, 100);
    defer registry.deinit();
    const scope = Scope{ .principal = @splat(7), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
    const token = try registry.insert(scope, 10, 1, 50, .{ .ptr = &context, .close = Cleanup.close, .kind = .snapshot });
    inline for (comptime std.meta.fieldNames(Scope)) |name| {
        var changed = scope;
        if (comptime std.mem.eql(u8, name, "principal")) changed.principal[0] += 1 else @field(changed, name) += 1;
        try std.testing.expectError(error.RetainedReadScopeChanged, registry.renewSnapshot(token, changed, 10, 2, 100));
    }
    for ([_]u128{ 0, 11 }) |connection| try std.testing.expectError(error.RetainedReadScopeChanged, registry.renewSnapshot(token, scope, connection, 2, 100));
    var stale = token;
    stale.incarnation -= 1;
    try std.testing.expectError(error.RetainedReadNotFound, registry.renewSnapshot(stale, scope, 10, 2, 100));
    stale = token;
    stale.sequence += 1;
    try std.testing.expectError(error.RetainedReadNotFound, registry.renewSnapshot(stale, scope, 10, 2, 100));
    try std.testing.expectError(error.InvalidRetainedReadLease, registry.renewSnapshot(token, scope, 10, 2, 2));
    try std.testing.expectError(error.InvalidRetainedReadLease, registry.renewSnapshot(token, scope, 10, 2, 103));
    // Expiry is authoritative even when periodic collection has not run.
    try std.testing.expectError(error.RetainedReadExpired, registry.renewSnapshot(token, scope, 10, 50, 150));
    try registry.close(token, scope);
    inline for (.{ Kind.capture, Kind.cursor }) |kind| {
        const mutable = try registry.insert(scope, 10, 100, 150, .{ .ptr = &context, .close = Cleanup.close, .kind = kind });
        try std.testing.expectError(error.InvalidRetainedReadKind, registry.renewSnapshot(mutable, scope, 10, 101, 200));
        try registry.close(mutable, scope);
    }
    const replacement = try registry.insert(scope, 10, 100, 150, .{ .ptr = &context, .close = Cleanup.close, .kind = .snapshot });
    try std.testing.expectError(error.RetainedReadNotFound, registry.renewSnapshot(token, scope, 10, 101, 200));
    try registry.renewSnapshot(replacement, scope, 10, 101, 200);
    registry.expire(200, 1);
    try std.testing.expectError(error.RetainedReadNotFound, registry.renewSnapshot(replacement, scope, 10, 201, 300));
}

test "retained read registry lost-response cleanup cannot revoke another principal" {
    const Fixture = struct {
        closed: usize = 0,
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closed += 1;
        }
    };
    var registry = try Registry.init(std.testing.allocator, std.testing.io, 1, 4, 4, 100);
    defer registry.deinit();
    var first: Fixture = .{};
    var other: Fixture = .{};
    const scope = Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
    var other_scope = scope;
    other_scope.principal = @splat(2);
    _ = try registry.insert(scope, 99, 1, 100, .{ .ptr = &first, .kind = .capture, .close = Fixture.close });
    const foreign = try registry.insert(other_scope, 99, 1, 100, .{ .ptr = &other, .kind = .capture, .close = Fixture.close });
    registry.disconnectScoped(scope, 99);
    try std.testing.expectEqual(@as(usize, 1), first.closed);
    try std.testing.expectEqual(@as(usize, 0), other.closed);
    var borrow = try registry.borrow(foreign, other_scope, .capture, 2);
    borrow.deinit();
}

test "retained read registry expires in bounded slices without destroying active callbacks" {
    const Counter = struct {
        closed: usize = 0,
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closed += 1;
        }
    };
    var counter: Counter = .{};
    var registry = try Registry.init(std.testing.allocator, std.testing.io, 7, 2, 2, 100);
    defer registry.deinit();
    const scope = Scope{ .principal = @splat(7), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
    const resource = Resource{ .ptr = &counter, .close = Counter.close, .kind = .capture };
    try std.testing.expectError(error.InvalidRetainedReadLease, registry.insert(scope, 1, 100, 100, resource));
    try std.testing.expectError(error.InvalidRetainedReadLease, registry.insert(scope, 1, 100, 201, resource));
    const first = try registry.insert(scope, 1, 100, 200, resource);
    const second = try registry.insert(scope, 2, 100, 200, resource);
    var active = try registry.borrow(first, scope, .capture, 199);
    defer active.deinit();
    registry.expire(200, 1);
    try std.testing.expectEqual(0, counter.closed);
    try std.testing.expectError(error.RetainedReadExpired, active.validate(200));
    registry.expire(200, 1);
    try std.testing.expectEqual(1, counter.closed);
    try std.testing.expectError(error.RetainedReadNotFound, registry.borrow(second, scope, .capture, 200));
    active.deinit();
    try std.testing.expectEqual(2, counter.closed);
    try std.testing.expectError(error.RetainedReadExpired, active.validate(200));
}

test "retained read registry rejects every changed scope dimension and stale process tokens" {
    const Cleanup = struct {
        fn close(_: *anyopaque) void {}
    };
    var context: u8 = 0;
    var registry = try Registry.init(std.testing.allocator, std.testing.io, 7, 1, 1, 100);
    defer registry.deinit();
    const scope = Scope{ .principal = @splat(7), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
    const token = try registry.insert(scope, 1, 1, 100, .{ .ptr = &context, .close = Cleanup.close, .kind = .cursor });
    inline for (comptime std.meta.fieldNames(Scope)) |reflected_name| {
        var changed = scope;
        if (comptime std.mem.eql(u8, reflected_name, "principal")) changed.principal[0] += 1 else @field(changed, reflected_name) += 1;
        try std.testing.expectError(error.RetainedReadScopeChanged, registry.borrow(token, changed, .cursor, 2));
        try std.testing.expectError(error.RetainedReadScopeChanged, registry.close(token, changed));
    }
    var previous_process = token;
    previous_process.incarnation -= 1;
    try std.testing.expectError(error.RetainedReadNotFound, registry.borrow(previous_process, scope, .cursor, 2));
    try std.testing.expectError(error.InvalidRetainedReadKind, registry.borrow(token, scope, .capture, 2));
    var live = try registry.borrow(token, scope, .cursor, 2);
    defer live.deinit();
    try live.validate(2);
}

test "retained read registry observed expiry cancels and retires without a sweep" {
    const t = std.testing;
    const ResourceOwner = struct {
        closed: usize = 0,
        cancelled: std.atomic.Value(bool) = .init(false),

        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closed += 1;
        }
    };
    var registry = try Registry.init(t.allocator, t.io, 4, 1, 1, 50);
    defer registry.deinit();
    const scope = Scope{ .principal = @splat(7), .authorization_revision = 3, .table_id = 8, .group_id = 12, .topology_revision = 8, .schema_version = 1 };
    inline for (.{ Kind.capture, Kind.cursor, Kind.snapshot, Kind.graph_snapshot, Kind.ranked }) |kind| {
        var owner: ResourceOwner = .{};
        const resource = Resource{ .ptr = &owner, .kind = kind, .close = ResourceOwner.close, .cancellation = &owner.cancelled };
        const token = try registry.insert(scope, 1, 1, 21, resource);
        {
            var running = try registry.borrow(token, scope, kind, 20);
            defer running.deinit();
            try t.expectError(error.RetainedReadExpired, running.validate(21));
            try t.expect(owner.cancelled.load(.acquire));
            try t.expectEqual(0, owner.closed);
            try t.expectError(error.RetainedReadExpired, running.validate(20));
            try t.expectError(error.RetainedReadExpired, registry.borrow(token, scope, kind, 20));
            try t.expectError(error.RetainedReadAdmissionExceeded, registry.insert(scope, 1, 22, 27, resource));
        }
        try t.expectEqual(1, owner.closed);
        try registry.close(token, scope);
        owner.cancelled.store(false, .release);
        const next = try registry.insert(scope, 1, 22, 27, resource);
        if (kind == .snapshot) {
            try t.expectError(error.RetainedReadScopeChanged, registry.renewSnapshot(next, scope, 7, 27, 50));
            try t.expect(!owner.cancelled.load(.acquire));
            try t.expectError(error.RetainedReadExpired, registry.renewSnapshot(next, scope, 1, 27, 50));
        } else {
            try t.expectError(error.RetainedReadExpired, registry.borrow(next, scope, kind, 27));
        }
        try t.expect(owner.cancelled.load(.acquire));
        try t.expectEqual(2, owner.closed);
        try t.expectError(error.RetainedReadNotFound, registry.borrow(next, scope, kind, 26));
    }
}
