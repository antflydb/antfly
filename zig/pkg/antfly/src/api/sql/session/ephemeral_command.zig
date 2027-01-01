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

//! Stateless mutations can borrow a durable command scope for one statement.
//! Recovery may finish control delivery, never execute the body again.
const std = @import("std");
const local = @import("antfly_local_sources");
const execution = @import("../execution/execution.zig");
const commands = @import("command_execution.zig");
const connections = @import("connections.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;

pub fn needed(root: *const execution.Adapter, statement: local.sql_ast.Statement) bool {
    return local.sql_ast.returningWriteVersion(statement) and eligible(root);
}

pub fn eligible(root: *const execution.Adapter) bool {
    return root.connection_id == null and root.session_id == null and root.active_transaction == null and root.context.sql_command_fence == null and
        root.server.source.supports(.sql_command_ownership);
}

pub fn execute(root: *execution.Adapter, a: std.mem.Allocator, compiled: *const local.sql_compiler.Compiled, parameters: []const std.json.Value, limits: local.sql_runtime.Limits, backend: ?local.sql_catalog.Backend) anyerror!local.sql_runtime.Result {
    var scope: Scope = .{};
    defer scope.deinit();
    try scope.start(root, a, compiled.statement, parameters);
    const binding = scope.attach(root);
    defer binding.restore(root);

    var result = root.execute(a, compiled, parameters, limits, backend) catch |err| {
        scope.failed(root.identity.*, err);
        return err;
    };
    errdefer result.deinit();
    try scope.finish();
    return result;
}

/// Owns the registered connection and the borrowed command permit. The
/// adapter borrows this stack frame until statement evaluation is complete.
pub const Scope = struct {
    native: commands.Native = undefined,
    controller: ?commands.Controller = null,
    admission: ?@import("connection_admission.zig").Lease = null,
    io: std.Io = undefined,
    command: commands.Request = .{},
    connection: ?connections.Owned = null,
    finished: bool = false,

    pub fn start(self: *Scope, root: *execution.Adapter, a: std.mem.Allocator, statement: local.sql_ast.Statement, parameters: []const std.json.Value) !void {
        try root.context.ensureActive();
        const server = root.server;
        const store = server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
        const io = server.sharedApiIo() orelse return error.SqlConnectionUnavailable;
        const principal = http.transactionPrincipal(root.identity.*) orelse "";
        const node = server.localSessionNodeId();
        const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        var random: [16]u8 = undefined;
        try io.randomSecure(&random);
        const id = @import("../execution/resource_routing.zig").encode(node, random);
        const instance = try server.sql_connection_admission.executionInstance(io);
        try connections.createControlled(store, &server.txn_sessions, .{
            .id = id,
            .wire_epoch = instance,
            .principal = principal,
            .owner_node_id = node,
            .expires_at_ms = now +| @import("connection_record.zig").ttl_ms,
            .database = root.database,
            .namespace = root.namespace,
            .baseline = root.setting_baseline orelse &.{},
            .principal_instance = try http.sqlPrincipalInstance(server, root.identity.*),
        }, now, root.context);
        self.native = .{ .server = server, .context = root.context };
        self.controller = self.native.controller(id, root.identity.*) catch |err| {
            _ = connections.mutateControlled(store, .{ .close = id }, principal, node, now, @import("session.zig").cleanupContext(.{})) catch {};
            return err;
        };
        self.io = io;
        self.admission = try server.sql_connection_admission.acquire(server.alloc, io, .init(id, principal));
        if (!try self.command.start(server, root.context, root.identity.*, &self.admission.?, .{ .execution_nonce = random, .statement_kind = @tagName(statement), .parameters = parameters, .database = root.database, .namespace = root.namespace })) return error.SqlConnectionUnavailable;
        self.connection = try connections.loadControlled(store, a, id, principal, node, now, null, root.context);
    }

    pub const Binding = struct {
        context: @FieldType(execution.Adapter, "context"),
        id: @FieldType(execution.Adapter, "connection_id"),
        generation: @FieldType(execution.Adapter, "connection_generation"),
        revision: @FieldType(execution.Adapter, "connection_revision"),
        baseline: @FieldType(execution.Adapter, "setting_baseline"),

        pub fn restore(self: Binding, root: *execution.Adapter) void {
            root.context = self.context;
            root.connection_id = self.id;
            root.connection_generation = self.generation;
            root.connection_revision = self.revision;
            root.setting_baseline = self.baseline;
        }
    };

    pub fn attach(self: *Scope, root: *execution.Adapter) Binding {
        const previous: Binding = .{
            .context = root.context,
            .id = root.connection_id,
            .generation = root.connection_generation,
            .revision = root.connection_revision,
            .baseline = root.setting_baseline,
        };
        const connection = self.connection.?.value;
        root.context = self.command.attach(root.context);
        root.connection_id = connection.id;
        root.connection_generation = connection.generation;
        root.connection_revision = connection.revision;
        root.setting_baseline = connection.baseline;
        return previous;
    }

    pub fn failed(self: *Scope, identity: ?http.AuthenticatedIdentity, err: anyerror) void {
        _ = self.command.failed(identity, err) catch {};
    }

    pub fn finish(self: *Scope) !void {
        try self.command.finish();
        self.finished = true;
    }

    pub fn deinit(self: *Scope) void {
        if (!self.finished) self.command.finish() catch {};
        if (self.connection) |*connection| connection.deinit();
        if (self.admission) |*admission| admission.release(self.io);
        // Exact native retirement precedes deleting its connection. Cancellation
        // or uncertain decisions leave both durable owners for existing upkeep.
        if (self.controller) |controller| {
            // Both the controller and its journal port borrow native.context.
            // Cleanup needs one bounded budget even if the statement timed out.
            self.native.context = @import("session.zig").cleanupContext(.{});
            retire(self.native.server, controller);
        }
    }
};

fn retire(server: *http.ApiHttpServer, controller: commands.Controller) void {
    const cleanup = controller.port.journalContext();
    var enrolled = @import("command_producer.zig").loadControlled(controller.store, server.alloc, controller.connection, cleanup) catch return;
    defer if (enrolled) |*owned| owned.deinit();
    if (enrolled != null) {
        controller.retire(server.alloc) catch return;
        controller.retireAndWait(server.alloc) catch return;
    }
    _ = connections.mutateControlled(controller.store, .{ .close = controller.connection }, controller.principal, controller.node, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, cleanup) catch {};
}
