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

//! Notifications are owned SQL intents, never a request-side delivery effect.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const execution = @import("../execution/execution.zig");
const producer = @import("../session/command_producer.zig");
const authority = @import("../../../system_catalog/lock_authority.zig");
const Frame = @import("../session/advisory_execution.zig").Frame;

const WireBinding = struct {
    frame: Frame,
    registration: authority.scopes.Registration,
    port: producer.Port,

    /// A journal receipt alone cannot prove that a PID still belongs to a live
    /// command. Observe the original source registration, lease and binding together.
    fn current(self: WireBinding, a: std.mem.Allocator, generation: u64, pid: i32, after_head: ?u64) !bool {
        const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        var observed = try self.frame.observe(a, self.port, null, now);
        defer observed.deinit();
        const cut = observed.value;
        if (!cut.notification_capable or !std.meta.eql(cut.scope.?.registration, self.registration)) return false;
        if (after_head) |head| if (cut.head <= head) return false;
        const binding = cut.notification_binding orelse return false;
        return binding.backend.eql(self.frame.fence.backend) and std.mem.eql(u8, &binding.connection, &self.frame.connection) and
            binding.generation == generation and binding.sender_pid == pid and
            self.registration.lease.expires_at_ms > @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    }

    fn confirmed(self: WireBinding, a: std.mem.Allocator, request: authority.Request) !bool {
        if (!try self.port.notificationBindCommitted(a, request)) return false;
        const bind = request.operation.notification_bind;
        return self.current(a, bind.generation, bind.sender_pid, request.admission.head);
    }

    fn submit(self: WireBinding, a: std.mem.Allocator, request: authority.Request) !void {
        _ = self.port.submit(a, request) catch |err| {
            if (err != error.MetadataMutationOutcomeUnknown) return err;
            if (!@import("../session/connections.zig").observeWireReceipt(self.port.journalContext(), confirmed, .{ self, a, request })) return err;
            return;
        };
    }
};

pub fn bindWireIdentity(root: *execution.Adapter, a: std.mem.Allocator) !?i32 {
    if (root.backend_pid <= 0) return error.InvalidSqlConnection;
    return bindIdentityMode(root, a, true);
}

/// A native PID lease is shared across API nodes. Wire backends reserve their
/// advertised identity at startup; HTTP identities can retry collisions before
/// any user notification intent has been staged.
pub fn bindIdentity(root: *execution.Adapter, a: std.mem.Allocator) !?i32 {
    return bindIdentityMode(root, a, false);
}

fn bindIdentityMode(root: *execution.Adapter, a: std.mem.Allocator, comptime wire_startup: bool) !?i32 {
    try root.context.ensureActive();
    const frame = try root.lockingFrame();
    const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    const bound = try @import("../session/connections.zig").loadExecuting(&frame, a, root.server.localSessionNodeId(), now, root.context);
    var connection = bound.connection;
    defer connection.deinit();
    var native: producer.NativePort = .{ .server = root.server, .context = root.context };
    const port = native.port();
    const wire: WireBinding = .{ .frame = frame, .registration = bound.registration, .port = port };
    const bytes = try port.call(port.ptr, a, .{ .sql_lock_read = .{ .incarnation = frame.fence.backend.incarnation, .standalone = frame.fence.standalone, .actor = frame.actor, .database = frame.fence.database, .backend = frame.fence.backend } });
    defer a.free(bytes);
    var cut = try record_reader.parseFromSlice(authority.Snapshot, a, bytes, .{});
    defer cut.deinit();
    if (!cut.value.notification_capable) return null;
    if (cut.value.group != frame.fence.group or !std.mem.eql(u8, &cut.value.incarnation, &frame.fence.backend.incarnation) or cut.value.standalone != frame.fence.standalone) return error.CatalogGenerationChanged;
    try root.context.ensureActive();
    const checked_at = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
    if (bound.registration.lease.expires_at_ms <= checked_at) return error.SqlConnectionBusy;
    if (wire_startup and (!std.meta.eql(connection.value.wire_epoch, @as(?[16]u8, frame.instance)) or connection.value.notification_pid != null)) return error.SqlConnectionChanged;
    var pid: ?i32 = null;
    if (cut.value.notification_binding) |binding| {
        if (!binding.backend.eql(frame.fence.backend) or !std.mem.eql(u8, &binding.connection, &frame.connection) or binding.generation != connection.value.generation) return error.CatalogGenerationChanged;
        pid = binding.sender_pid;
    } else {
        for (0..8) |_| {
            var nonce: [16]u8 = undefined;
            try root.server.embedding_provider_runtime.io.randomSecure(&nonce);
            const candidate = connection.value.notification_pid orelse if (root.backend_pid > 0) root.backend_pid else @as(i32, @intCast(1 + std.mem.readInt(u32, nonce[0..4], .little) % std.math.maxInt(i32)));
            const request: authority.Request = .{ .admission = .{ .head = cut.value.head, .nonce = nonce }, .incarnation = frame.fence.backend.incarnation, .standalone = frame.fence.standalone, .actor = frame.actor, .database = frame.fence.database, .backend = frame.fence.backend, .operation = .{ .notification_bind = .{ .command = frame.fence.command, .connection = frame.connection, .generation = connection.value.generation, .sender_pid = candidate } } };
            if (wire_startup) {
                try wire.submit(a, request);
            } else {
                _ = port.submit(a, request) catch |err| {
                    if (err == error.SqlBackendPidInUse and root.backend_pid == 0 and connection.value.notification_pid == null) continue;
                    return err;
                };
            }
            pid = candidate;
            break;
        }
    }
    const accepted = pid orelse return error.SqlBackendPidInUse;
    if (root.backend_pid > 0 and accepted != root.backend_pid) return error.SqlBackendPidInUse;
    const connections = @import("../session/connections.zig");
    if (wire_startup) {
        const recovered = try connections.bindWireNotification(frame.source, connection.value, accepted, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, root.context);
        if (recovered and !connections.observeWireReceipt(root.context, WireBinding.current, .{ wire, a, connection.value.generation, accepted, null }))
            return error.SessionWriteOutcomeUnknown;
        try root.context.ensureActive();
    } else {
        _ = try connections.mutateWithCommand(frame.source, .{ .notification_identity = .{ .id = frame.connection, .generation = connection.value.generation, .sender_pid = accepted } }, frame.principal, root.server.localSessionNodeId(), @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, root.context.sql_command_fence);
    }
    return accepted;
}
pub fn stage(raw: *anyopaque, a: std.mem.Allocator, command: local.sql_ast.notifications.Command) anyerror!void {
    const root: *execution.Adapter = @ptrCast(@alignCast(raw));
    root.notePopulationTransactionalEffect();
    if (try bindIdentity(root, a) == null) return error.TableTopologyProtocolUpgradeRequired;
    const frame = try root.lockingFrame();
    if (command == .unlisten or command == .unlisten_all) {
        var connection = try @import("../session/connections.zig").loadControlled(frame.source, a, frame.connection, frame.principal, root.server.localSessionNodeId(), @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, root.context.sql_command_fence, root.context);
        defer connection.deinit();
        if (!connection.value.notification_listen_seen) {
            var has_registration = false;
            if (root.effectTransaction()) |active| {
                var state = (try root.server.txn_sessions.getSqlState(a, active)) orelse return error.SqlTransactionNotActive;
                defer state.deinit(a);
                for (state.metadata.notifications.commands.items) |pending| if (pending != .notify) {
                    has_registration = true;
                    break;
                };
            }
            if (!has_registration) return;
        }
    }
    const id = try root.lockingReadTransaction();
    try root.server.txn_sessions.stageSqlNotification(root.server.alloc, id, frame.principal, command);
    if (command == .listen) if (root.notification_interest) |interest| {
        interest.* = true;
    };
}

test "pgwire notification bind resolves lost replies only from a matching receipt and live native command" {
    const a = std.testing.allocator;
    const Case = enum { acknowledged, committed, lost_receipt_read, lost_binding_read, absent, rejected, unreadable, canceled, stale, unbound, pid, backend, generation, connection, command, registration, owner };
    const Ledger = struct {
        scenario: Case,
        snapshot: authority.Snapshot,
        digest: ?[32]u8 = null,
        proposals: usize = 0,
        lookups: usize = 0,
        reads: usize = 0,
        fn call(ptr: *anyopaque, alloc: std.mem.Allocator, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const success: authority.outcomes.Outcome = .{ .success = .{ .revision = 1, .identity = null, .removed = 0 } };
            switch (input) {
                .sql_lock_mutate => |request| {
                    self.proposals += 1;
                    self.digest = try authority.commandDigest(alloc, request);
                    if (self.scenario == .acknowledged) return std.json.Stringify.valueAlloc(alloc, success, .{});
                    return error.MetadataMutationOutcomeUnknown;
                },
                .sql_lock_outcome => |request| {
                    self.lookups += 1;
                    try std.testing.expectEqual(self.digest.?, try authority.commandDigest(alloc, request));
                    if (self.scenario == .absent) return alloc.dupe(u8, "null");
                    if (self.scenario == .unreadable or (self.scenario == .lost_receipt_read and self.lookups == 1)) return error.NotLeader;
                    if (self.scenario == .canceled) return error.Canceled;
                    const result: authority.outcomes.Outcome = if (self.scenario == .rejected) .{ .rejected = .SqlBackendPidInUse } else success;
                    return std.json.Stringify.valueAlloc(alloc, result, .{});
                },
                .sql_lock_read => {
                    self.reads += 1;
                    if (self.scenario == .lost_binding_read and self.reads == 1) return error.MetadataSnapshotUnavailable;
                    return std.json.Stringify.valueAlloc(alloc, self.snapshot, .{});
                },
                else => return error.UnexpectedCall,
            }
        }
    };
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "wire-binding" });
    defer physical.deinit();
    var store = @import("../../transactions.zig").DurableSessionStore.initRuntime(a, &physical);
    const registration: authority.scopes.Registration = .{
        .connection = @splat('a'),
        .nonce = @splat(2),
        .standalone = false,
        .lease = .{ .backend = .{ .incarnation = @splat(3), .id = @splat(4), .fence = 1 }, .node = 7, .database = 1, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = std.math.maxInt(u64) },
    };
    const lease = registration.lease;
    const command: authority.scopes.Command = .{ .sequence = 1, .nonce = @splat(5), .executor = @splat(6) };
    const frame: Frame = .{
        .source = &store,
        .connection = registration.connection,
        .principal = "alice",
        .instance = command.executor,
        .fence = .{ .backend = lease.backend, .command = command, .database = lease.database, .principal = lease.principal, .standalone = false },
        .actor = .{ .session_user = .bootstrap, .credential = "" },
    };
    const request: authority.Request = .{
        .admission = .{ .head = 5, .nonce = @splat(7) },
        .incarnation = lease.backend.incarnation,
        .standalone = false,
        .actor = frame.actor,
        .database = lease.database,
        .backend = lease.backend,
        .operation = .{ .notification_bind = .{ .command = command, .connection = frame.connection, .generation = 1, .sender_pid = 42 } },
    };
    for (std.enums.values(Case)) |scenario| {
        var ledger: Ledger = .{ .scenario = scenario, .snapshot = .{
            .incarnation = lease.backend.incarnation,
            .standalone = false,
            .head = 6,
            .scope = .{ .registration = registration, .command = command },
            .owner = .{ .lease = lease },
            .notification_capable = true,
            .notification_binding = .{ .backend = lease.backend, .connection = frame.connection, .generation = 1, .sender_pid = 42 },
            .next_work = null,
        } };
        switch (scenario) {
            .stale => ledger.snapshot.head = request.admission.head,
            .unbound => ledger.snapshot.notification_binding = null,
            .pid => ledger.snapshot.notification_binding.?.sender_pid += 1,
            .backend => ledger.snapshot.notification_binding.?.backend.fence += 1,
            .connection => ledger.snapshot.notification_binding.?.connection = @splat('b'),
            .generation => ledger.snapshot.notification_binding.?.generation += 1,
            .command => ledger.snapshot.scope.?.command.?.nonce = @splat(9),
            .registration => ledger.snapshot.scope.?.registration.nonce = @splat(10),
            .owner => ledger.snapshot.owner = null,
            else => {},
        }
        const wire: WireBinding = .{ .frame = frame, .registration = registration, .port = .{ .ptr = &ledger, .call = Ledger.call } };
        const result = wire.submit(a, request);
        switch (scenario) {
            .acknowledged, .committed, .lost_receipt_read, .lost_binding_read => try result,
            else => try std.testing.expectError(error.MetadataMutationOutcomeUnknown, result),
        }
        try std.testing.expectEqual(@as(usize, 1), ledger.proposals);
        const expected_lookups: usize = switch (scenario) {
            .acknowledged => 0,
            .lost_receipt_read, .lost_binding_read => 2,
            .unreadable => 8,
            else => 1,
        };
        try std.testing.expectEqual(expected_lookups, ledger.lookups);
        const expected_reads: usize = switch (scenario) {
            .acknowledged, .absent, .rejected, .unreadable, .canceled => 0,
            .lost_binding_read => 2,
            else => 1,
        };
        try std.testing.expectEqual(expected_reads, ledger.reads);
    }
}
