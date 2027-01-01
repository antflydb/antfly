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

//! Shared by the encrypted voter replacement and standalone promotion tests.
//! Keep the manager and its adapters in place while a cursor is borrowed.
const std = @import("std");
const t = std.testing;
const users = @import("antfly_local_sources").usermgr_user_manager;
const casbin = @import("antfly_casbin");
const retained = @import("retained_read_registry.zig");
const View = @import("antfly_local_sources").storage_relational_read_view.View;

pub const expires_ns: u64 = 3;

/// Materialize a page just before expiry. The sweeper must cancel delivery
/// even if the request sampled its clock before the sweep. Keep the borrow
/// alive so the owner can check its physical snapshot count on both sides
/// of the final release.
pub fn expireCursor(registry: *retained.Registry, token: retained.Token, scope: retained.Scope, view: View) !retained.Registry.Borrow {
    const before = expires_ns - 1;
    var pending = try registry.borrow(token, scope, .cursor, before);
    errdefer pending.deinit();
    const cancelled = pending.resource.cancellation orelse return error.MissingCursorCancellation;
    const request: View.RequestContext = .{ .cancellation = @import("antfly_local_sources").api_operation.CancellationToken.fromAtomic(cancelled) };
    registry.expire(before, registry.slots.len);
    var page = try view.nextControlled(t.allocator, 1, &request);
    defer page.deinit();
    try t.expectEqual(1, page.rows.len);
    try pending.validate(before);
    try t.expect(!cancelled.load(.acquire));
    registry.expire(expires_ns, registry.slots.len);
    try t.expect(cancelled.load(.acquire));
    try t.expectError(error.RetainedReadExpired, pending.validate(before));
    try t.expectError(error.RetainedReadExpired, registry.borrow(token, scope, .cursor, expires_ns));
    try t.expectError(error.Canceled, view.nextControlled(t.allocator, 1, &request));
    return pending;
}

pub const Mode = enum {
    document,
    relational,

    pub fn schema(self: Mode) []const u8 {
        const document_schema =
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"}}}}}}
        ;
        const relational_schema =
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"body":{"type":"string"}},"required":["body"],"additionalProperties":false}}}}
        ;
        return switch (self) {
            .document => document_schema,
            .relational => relational_schema,
        };
    }
};

pub const Grant = struct {
    store: users.MemoryStore,
    policies: casbin.MemoryAdapter,
    manager: users.UserManager,
    admitted: retained.Scope,
    instance: [16]u8,

    pub fn init(self: *Grant, table: u64, group: u64, topology: u64, schema_version: u32) !void {
        const a = t.allocator;
        self.store = users.MemoryStore.init(a);
        errdefer self.store.deinit();
        self.policies = casbin.MemoryAdapter.init(a);
        errdefer self.policies.deinit();
        self.manager = try users.UserManager.init(a, self.store.iface(), try users.initDefaultEnforcer(a, self.policies.iface()));
        errdefer self.manager.deinit();
        var read = try users.Permission.initOwned(a, .table, "docs", .read);
        defer read.deinit(a);
        var user = try self.manager.createUser("reader", "test-secret", &.{read});
        defer user.deinit(a);
        self.instance = user.instance_id;
        self.admitted = .{
            .principal = std.fmt.bytesToHex(self.instance, .lower),
            .authorization_revision = self.manager.authorization_revision.load(.acquire),
            .table_id = table,
            .group_id = group,
            .topology_revision = topology,
            .schema_version = schema_version,
        };
        try t.expect(try self.allowed());
        try self.confirm();
    }

    pub fn deinit(self: *Grant) void {
        self.manager.deinit();
        self.policies.deinit();
        self.store.deinit();
    }

    fn allowed(self: *Grant) !bool {
        return self.manager.readPolicyCurrent("reader", "basic:reader", self.instance, .{
            .table = "docs",
            .filters = &.{},
            .metadata = "{}",
            .roles = &.{},
        });
    }

    fn confirm(self: *Grant) !void {
        try self.manager.confirmReadRevision(self.admitted.authorization_revision, "reader", self.instance, "basic:reader");
    }

    pub fn revokePending(self: *Grant, registry: *retained.Registry, token: retained.Token, pending: *const retained.Registry.Borrow) !void {
        try pending.validate(3);
        try self.confirm();
        try self.manager.removePermissionFromUser("reader", "docs", .table);
        try t.expect(!try self.allowed());
        try t.expectError(error.Forbidden, self.confirm());
        var current = self.admitted;
        current.authorization_revision = self.manager.authorization_revision.load(.acquire);
        try t.expect(current.authorization_revision > self.admitted.authorization_revision);
        try t.expectError(error.RetainedReadScopeChanged, registry.borrow(token, current, .cursor, 3));

        // Close against the original binding. The in-flight borrow must
        // still own the physical generation through the denied delivery.
        try registry.close(token, self.admitted);
        try t.expectError(error.RetainedReadExpired, pending.validate(3));

        // Restoring the identical table permission admits a fresh read.
        // Neither its revision nor the original one can resume this cursor.
        var read = try users.Permission.initOwned(t.allocator, .table, "docs", .read);
        defer read.deinit(t.allocator);
        try self.manager.addPermissionToUser("reader", read);
        try t.expect(try self.allowed());
        const denied_revision = current.authorization_revision;
        current.authorization_revision = self.manager.authorization_revision.load(.acquire);
        try t.expect(current.authorization_revision > denied_revision);
        try self.manager.confirmReadRevision(current.authorization_revision, "reader", self.instance, "basic:reader");
        try t.expectError(error.Forbidden, self.confirm());
        try t.expectError(error.RetainedReadScopeChanged, registry.borrow(token, current, .cursor, 3));
        try t.expectError(error.RetainedReadExpired, registry.borrow(token, self.admitted, .cursor, 3));
    }
};
