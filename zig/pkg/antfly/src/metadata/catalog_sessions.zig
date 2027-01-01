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

//! Keep the erased store and durable session registry at stable addresses
//! for the lifetime of a metadata API issuer, across ownership changes.
const std = @import("std");
const Adapter = @import("transaction_session_store.zig");
const Remote = @import("remote_transaction_sessions.zig").Runtime;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const Erased = @import("antfly_local_sources").storage_backend_erased;
const Catalog = @import("../api/status_source.zig").StatusSource;
const Work = @import("../api/group_work_ownership.zig").Source;

pub const Owned = struct {
    adapter: @import("transaction_session_store.zig").Store,
    store: @import("antfly_local_sources").storage_backend_erased.Store,
    durable: @import("../api/transactions.zig").DurableSessionStore,
    routed: Remote,
    catalog: Catalog,
    work: Work,

    pub fn create(alloc: std.mem.Allocator, group: u64, host: Adapter.Host, catalog: Catalog, work: Work) !*@This() {
        const self = try alloc.create(@This());
        self.adapter = .{ .host = host, .group = group };
        self.catalog = catalog;
        self.work = work;
        self.routed.init(alloc, .{ .ptr = self, .call = call });
        self.store = self.adapter.runtime(alloc);
        self.durable = @import("../api/transactions.zig").DurableSessionStore.initRuntime(alloc, &self.store);
        self.durable.routing_access = .{ .ptr = self, .vtable = &.{ .read = read, .write = write, .get_owned = getOwned } };
        return self;
    }

    // An issuer can outlive the metadata worker on the same process. Select
    // the journal at transaction open only. Once a local transaction exists
    // its original term/generation is binding, even if the worker changes.
    // Local maintenance keeps the unconditionally local backend above.
    fn journal(self: *@This(), context: Context) !*Adapter.Store {
        try context.ensureActive();
        if (context.metadata_work != null) {
            var checked = context;
            if (!try self.work.bindMetadataWork(self.adapter.group, &checked)) return error.NotLeader;
            return &self.adapter;
        }
        if (self.work.isLocalLeader(self.adapter.group)) return &self.adapter;
        return &self.routed.adapter_store;
    }

    // A scheduler hint may outlive local authority. Only a refusal while
    // opening a fresh transaction (or a read) can change its destination.
    // Explicit worker assignments and all commit outcomes stay with the
    // originally selected journal.
    fn redirect(self: *@This(), selected: *Adapter.Store, context: Context, err: anyerror) bool {
        return err == error.NotLeader and selected == &self.adapter and context.metadata_work == null;
    }

    fn getOwned(raw: *anyopaque, a: std.mem.Allocator, context: Context, key: []const u8) !?[]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const selected = try self.journal(context);
        // A single-key read can carry its own quorum cut in one RPC.
        if (selected == &self.routed.adapter_store) return self.routed.durable.routing_access.?.getOwned(a, context, key);
        const local: @import("../api/transactions.zig").DurableSessionStore.RoutingAccess = .{
            .ptr = selected,
            .vtable = &.{ .read = Adapter.Store.readControlled, .write = Adapter.Store.writeControlled },
        };
        return local.getOwned(a, context, key) catch |err| {
            if (!self.redirect(selected, context, err)) return err;
            return self.routed.durable.routing_access.?.getOwned(a, context, key);
        };
    }

    fn read(raw: *anyopaque, a: std.mem.Allocator, context: Context, keys: []const []const u8) !Erased.ReadTxn {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const selected = try self.journal(context);
        return Adapter.Store.readControlled(selected, a, context, keys) catch |err| {
            if (!self.redirect(selected, context, err)) return err;
            return Adapter.Store.readControlled(&self.routed.adapter_store, a, context, keys);
        };
    }

    fn write(raw: *anyopaque, a: std.mem.Allocator, context: Context, keys: []const []const u8) !Erased.WriteTxn {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const selected = try self.journal(context);
        return self.adapter.writeThrough(selected, a, context, keys) catch |err| {
            if (!self.redirect(selected, context, err)) return err;
            return self.adapter.writeThrough(&self.routed.adapter_store, a, context, keys);
        };
    }

    fn call(raw: *anyopaque, a: std.mem.Allocator, context: Context, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (context.metadata_work != null or input.policy().protocol != .replicated_session_journal) return error.Forbidden;
        return self.catalog.systemCatalog(a, context, input);
    }

    pub fn destroy(self: *@This(), alloc: std.mem.Allocator) void {
        self.routed.deinit();
        self.store.deinit();
        alloc.destroy(self);
    }

    pub fn attach(self: *@This(), cfg: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServerConfig) void {
        cfg.session_store = &self.durable;
        cfg.session_store_scope = .cluster_shared;
        if (cfg.session_owner_lease_ttl_ns == null) cfg.session_owner_lease_ttl_ns = 15 * std.time.ns_per_s;
    }
};

test "hosted SQL issuer routes fresh transactions after handoff without delegating an open fence" {
    const wire = @import("transaction_session_wire.zig");
    const records = @import("transaction_session_record.zig");
    const Fixture = struct {
        store: *Erased.Store,
        generation: ?u64 = 1,
        proposals: usize = 0,
        reassign_after_capture: bool = false,
        stale_hint: bool = false,
        const identity: wire.Identity = .{ .group = 7, .incarnation = @splat(3) };

        fn cast(raw: *anyopaque) *@This() {
            return @ptrCast(@alignCast(raw));
        }
        fn owns(raw: *anyopaque, group: u64) bool {
            return group == identity.group and (cast(raw).generation != null or cast(raw).stale_hint);
        }
        fn capture(raw: *anyopaque, group: u64, _: Context) !@import("antfly_local_sources").api_operation.GroupWorkToken {
            const self = cast(raw);
            const generation = self.generation orelse return error.NotLeader;
            if (self.reassign_after_capture) self.generation = generation + 2;
            return .{
                .engine = .raft,
                .group = group,
                .incarnation = identity.incarnation,
                .node = 1,
                .generation = generation,
            };
        }
        fn term(raw: *anyopaque, _: Context) !?u64 {
            return cast(raw).generation;
        }
        fn localRead(raw: *anyopaque, _: std.mem.Allocator) !Erased.ReadTxn {
            if (cast(raw).generation == null) return error.NotLeader;
            return cast(raw).store.beginRead();
        }
        fn status(_: *anyopaque) !@import("api.zig").MetadataStatus {
            return error.TestUnexpectedResult;
        }
        fn catalogCall(raw: *anyopaque, a: std.mem.Allocator, context: Context, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const self = cast(raw);
            try std.testing.expect(context.setting_admin and context.metadata_work == null);
            try std.testing.expect(self.generation == null);
            switch (input) {
                .transaction_session_read => |query| {
                    var txn = try self.store.beginRead();
                    defer txn.abort();
                    return wire.read(a, &txn, identity, query);
                },
                .transaction_session_compare => |compare| {
                    try std.testing.expectEqualDeep(identity, compare.identity);
                    const frame = try wire.decodeBytes(a, compare.frame, wire.max_compare_bytes);
                    defer a.free(frame);
                    self.proposals += 1;
                    {
                        var txn = try self.store.beginWrite();
                        errdefer txn.abort();
                        try std.testing.expect(try records.apply(&txn, a, identity.group, frame));
                        try txn.commit();
                    }
                    return error.MetadataMutationOutcomeUnknown;
                },
                else => return error.TestUnexpectedResult,
            }
        }
    };
    const a = std.testing.allocator;
    var backend = @import("antfly_local_sources").storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "metadata" });
    defer physical.deinit();
    var fixture: Fixture = .{ .store = &physical };
    const owner = try Owned.create(a, Fixture.identity.group, .{
        .ptr = &fixture,
        .read = Fixture.localRead,
        .term = Fixture.term,
    }, .{
        .ptr = &fixture,
        .vtable = &.{ .status = Fixture.status, .system_catalog = Fixture.catalogCall },
    }, .{
        .ptr = &fixture,
        .vtable = &.{ .is_local_leader = Fixture.owns, .capture_metadata = Fixture.capture },
    });
    defer owner.destroy(a);
    const scheduled: Context = .{ .metadata_work = try Fixture.capture(&fixture, Fixture.identity.group, .{}) };
    {
        var paused = try owner.durable.beginRoutingWrite(&owner.store, .{});
        defer paused.abort();
        try paused.put("receipt", "stale");
        fixture.generation = null;
        try std.testing.expectError(error.SessionWriteNotLeaderBeforeProposal, paused.commit());
    }
    try std.testing.expectError(error.NotLeader, owner.store.beginWrite());
    try std.testing.expectError(error.NotLeader, owner.durable.beginRoutingWrite(&owner.store, scheduled));
    try std.testing.expectEqual(0, fixture.proposals);
    fixture.stale_hint = true;
    try std.testing.expectError(error.NotLeader, owner.durable.beginRoutingWrite(&owner.store, scheduled));
    try std.testing.expectError(error.NotLeader, owner.durable.beginRoutingRead(&owner.store, scheduled));
    {
        var routed = try owner.durable.beginRoutingWrite(&owner.store, .{});
        defer routed.abort();
        try std.testing.expectEqual(owner.store.write_gate, routed.write_gate);
        try std.testing.expectError(error.DeadlineExceeded, owner.durable.beginRoutingWrite(&owner.store, .{ .deadline_ns = 1 }));
        try routed.put("receipt", "committed");
        // Pending lease hints share the journal with ordinary command state.
        try routed.put("\x00sql-command-producer-work-v1/" ++ @as([32]u8, @splat(1)), "");
        try routed.put("\x00sql-command-producer-work-v1/" ++ @as([32]u8, @splat(2)), "");
        try std.testing.expectError(error.SessionWriteOutcomeUnknown, routed.commit());
    }
    for ([_]?u64{ null, null, 3 }, 0..) |generation, index| {
        fixture.stale_hint = index == 0;
        fixture.generation = generation;
        const receipt = (try owner.durable.routing_access.?.getOwned(a, .{}, "receipt")).?;
        defer a.free(receipt);
        try std.testing.expectEqualStrings("committed", receipt);
        var txn = try owner.durable.beginRoutingRead(&owner.store, .{});
        defer txn.abort();
        try std.testing.expectEqualStrings("committed", try txn.get("receipt"));
        const commands = @import("../api/sql/session/command_producer.zig");
        if (generation == null) try std.testing.expectError(error.NotLeader, commands.scanWork(&owner.durable, a, null, 2));
        try std.testing.expectError(error.DeadlineExceeded, commands.scanUpkeep(&owner.durable, a, null, 1, .{ .deadline_ns = 1 }));
        if (generation == null) try std.testing.expectError(error.NotLeader, commands.scanUpkeep(&owner.durable, a, null, 1, scheduled));
        const first = try commands.scanUpkeep(&owner.durable, a, null, 1, .{});
        defer a.free(first.ids);
        try std.testing.expectEqual(@as(usize, 1), first.ids.len);
        try std.testing.expectEqual(@as([32]u8, @splat(1)), first.ids[0]);
        try std.testing.expectEqual(first.ids[0], first.next_after.?);
        const rest = try commands.scanUpkeep(&owner.durable, a, first.next_after, 2, .{});
        defer a.free(rest.ids);
        try std.testing.expectEqual(@as(usize, 1), rest.ids.len);
        try std.testing.expectEqual(@as([32]u8, @splat(2)), rest.ids[0]);
        try std.testing.expect(rest.next_after == null);
    }
    try std.testing.expectError(error.NotLeader, owner.durable.beginRoutingWrite(&owner.store, scheduled));
    // Return to the issuer again, this time between matching the entire
    // token and acquiring the conditional write transaction.
    const current: Context = .{ .metadata_work = try Fixture.capture(&fixture, Fixture.identity.group, .{}) };
    fixture.reassign_after_capture = true;
    try std.testing.expectError(error.NotLeader, owner.durable.beginRoutingWrite(&owner.store, current));
    try std.testing.expectEqual(@as(?u64, 5), fixture.generation);
    try std.testing.expectEqual(1, fixture.proposals);
}
