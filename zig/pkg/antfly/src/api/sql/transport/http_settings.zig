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

//! Durable HTTP SQL setting commands. One attached session owns each overlay;
//! the current scoped catalog remains the authority for every read and write.
const std = @import("std");
const execution = @import("../execution/execution.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;
const settings = @import("antfly_local_sources").sql_setting_catalog;
const runtime = @import("antfly_local_sources").sql_runtime;
const commands = @import("../../../pgwire/session_commands.zig");
const distributed = @import("../../distributed_txn.zig");
const connections = @import("../session/connections.zig");
const platform_time = @import("antfly_platform").time;

pub const Command = union(enum) { catalog: commands.CatalogSetting, search_path: commands.SearchPathSetting, reset_all, discard_all, discard_sequences };

pub fn execute(alloc: std.mem.Allocator, adapter: *execution.Adapter, command: Command, parameters: []const std.json.Value) !runtime.Result {
    if (parameters.len != 0) return error.InvalidSqlParameters;
    if (command == .search_path and command.search_path == .show and adapter.connection_id == null and adapter.session_id == null)
        return showPath(alloc, null, adapter.namespace);
    if (command == .discard_all and adapter.session_id != null) return error.ActiveSqlTransaction;
    if (adapter.connection_id != null and adapter.session_id == null)
        return executeConnection(alloc, adapter, command);
    const session_alloc = adapter.server.alloc;
    const encoded = adapter.session_id orelse return error.SqlTransactionNotActive;
    const id = distributed.parseTxnIdHex(encoded) catch return error.SqlTransactionNotActive;
    const principal = http.transactionPrincipal(adapter.identity.*);
    if (try adapter.server.txn_sessions.principalAccess(session_alloc, id, principal) != .allowed) return error.SqlTransactionNotActive;
    const lease = adapter.server.txn_sessions.tryAcquireCommitExecution(id) orelse return error.SqlWriteCapacityUnavailable;
    defer lease.release();
    var state = (try adapter.server.txn_sessions.getSqlState(session_alloc, id)) orelse return error.SqlTransactionNotActive;
    defer state.deinit(session_alloc);
    if (state.terminal_abort) return error.SqlTransactionAborted;
    if (!std.meta.eql(state.connection_id, adapter.connection_id)) return error.SqlConnectionNotFound;
    if (state.metadata.failed) return error.SqlTransactionAborted;
    if (state.owner_node_id != adapter.server.localSessionNodeId()) return error.SessionLeaseLost;
    const guard = try adapter.server.txn_sessions.mutation(session_alloc, id, adapter.server.localSessionNodeId());
    if ((!adapter.inherit_session_database and !std.mem.eql(u8, adapter.database, state.metadata.database)) or
        (!adapter.inherit_session_namespace and !std.mem.eql(u8, adapter.namespace, state.metadata.namespace))) return error.SqlTransactionNotActive;
    const previous_database = adapter.database;
    const previous_namespace = adapter.namespace;
    const previous_overlay = adapter.setting_overlay;
    defer {
        adapter.database = previous_database;
        adapter.namespace = previous_namespace;
        adapter.setting_overlay = previous_overlay;
    }
    adapter.database = state.metadata.database;
    adapter.namespace = state.metadata.namespace;
    adapter.setting_overlay = state.setting_active.items;
    adapter.transaction_status = .in_transaction;
    adapter.result_session_id = std.fmt.bytesToHex(id, .lower);
    if (command == .search_path) {
        const setting = command.search_path;
        if (setting == .show) return showPath(alloc, state.metadata.search_path_active, state.metadata.namespace);
        const path = if (setting == .set) setting.set.path else null;
        try adapter.server.txn_sessions.setSqlSearchPath(session_alloc, id, principal, path, setting == .set and setting.set.local);
        return runtime.Result.empty(alloc, if (setting == .reset) "RESET" else "SET");
    }
    if (command == .discard_sequences) {
        if (adapter.connection_id) |connection| {
            const store = adapter.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
            _ = try connections.mutateWithCommand(store, .{ .discard_sequences = connection }, principal orelse "", adapter.server.localSessionNodeId(), platform_time.realtimeNs() / std.time.ns_per_ms, adapter.context.sql_command_fence);
        } else {
            try adapter.server.txn_sessions.setSqlSequenceState(session_alloc, id, principal, state.owner_node_id, .{}, true);
        }
        return runtime.Result.empty(alloc, "DISCARD SEQUENCES");
    }
    if (command == .reset_all) {
        try adapter.server.txn_sessions.resetAllSqlSettings(session_alloc, guard, principal);
        return runtime.Result.empty(alloc, "RESET");
    }
    if (command == .discard_all) return error.ActiveSqlTransaction;
    const capture = adapter.settingCapture().?;
    return switch (command.catalog) {
        .set => |value| blk: {
            // Parse against the same authoritative catalog capture used for
            // the durable mutation; a preliminary read doubles remote work
            // and can race a definition change before publication.
            try adapter.server.txn_sessions.setSqlSettingRaw(session_alloc, guard, principal, capture.owner, value.name, value.value, value.local);
            break :blk runtime.Result.empty(alloc, "SET");
        },
        .reset => |name| blk: {
            try adapter.server.txn_sessions.resetSqlSetting(session_alloc, guard, principal, capture.owner, name);
            break :blk runtime.Result.empty(alloc, "RESET");
        },
        .reset_local => |name| blk: {
            try adapter.server.txn_sessions.resetLocalSqlSetting(session_alloc, guard, principal, capture.owner, name);
            break :blk runtime.Result.empty(alloc, "SET");
        },
        .show => |name| blk: {
            var view = try settings.View.capture(session_alloc, capture.owner, capture.scope, capture.overlay);
            defer view.deinit();
            const resolved = try view.resolve(name);
            var numeric_buffer: [32]u8 = undefined;
            const rendered = switch (resolved.value) {
                .string => |value| value,
                .integer => |value| try std.fmt.bufPrint(&numeric_buffer, "{d}", .{value}),
                .boolean => |value| if (value) "on" else "off",
            };
            break :blk runtime.Result.singleText(alloc, "SHOW", name, rendered);
        },
    };
}

fn executeConnection(alloc: std.mem.Allocator, adapter: *execution.Adapter, command: Command) !runtime.Result {
    const id = adapter.connection_id.?;
    const expected_revision = adapter.connection_revision orelse return error.SqlConnectionChanged;
    const store = adapter.server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
    const principal = http.transactionPrincipal(adapter.identity.*) orelse "";
    const owner_node_id = adapter.server.localSessionNodeId();
    const now_ms = platform_time.realtimeNs() / std.time.ns_per_ms;
    if (command == .discard_sequences) {
        _ = try connections.mutateWithCommand(store, .{ .discard_sequences = id }, principal, owner_node_id, now_ms, adapter.context.sql_command_fence);
        return runtime.Result.empty(alloc, "DISCARD SEQUENCES");
    }
    if (command == .discard_all) {
        var result = try runtime.Result.empty(alloc, "DISCARD ALL");
        errdefer result.deinit();
        if (adapter.context.sql_command_fence != null) {
            var coordinator: @import("../session/session.zig").Coordinator = .{ .server = adapter.server, .identity = adapter.identity, .context = adapter.context };
            try coordinator.discard(id, expected_revision);
        } else _ = try connections.mutateWithCommand(store, .{ .discard = id }, principal, owner_node_id, now_ms, null);
        return result;
    }
    if (command == .reset_all) {
        _ = try connections.mutateWithCommand(store, .{ .overlay = .{ .id = id, .expected_revision = expected_revision, .entries = &.{}, .reset_search_path = true } }, principal, owner_node_id, now_ms, adapter.context.sql_command_fence);
        return runtime.Result.empty(alloc, "RESET");
    }
    if (command == .search_path) {
        const setting = command.search_path;
        if (setting == .show) return showPath(alloc, if (adapter.ddl_search_path) |path| path.* else null, adapter.namespace);
        // PostgreSQL SET LOCAL outside a transaction is a successful no-op.
        if (setting == .set and setting.set.local) return runtime.Result.empty(alloc, "SET");
        const path = if (setting == .set) setting.set.path else null;
        _ = try connections.mutateWithCommand(store, .{ .search_path = .{ .id = id, .expected_revision = expected_revision, .value = path } }, principal, owner_node_id, now_ms, adapter.context.sql_command_fence);
        return runtime.Result.empty(alloc, if (setting == .reset) "RESET" else "SET");
    }
    const setting = command.catalog;
    const capture = adapter.settingCapture().?;
    var view = try settings.View.capture(alloc, capture.owner, capture.scope, capture.overlay);
    defer view.deinit();
    if (setting == .reset_local or (setting == .set and setting.set.local)) {
        if (setting == .set) {
            const definition = try view.writable(setting.set.name);
            _ = try settings.normalizeDefinedValue(definition, try settings.parseValue(definition.kind, setting.set.value));
        } else _ = try view.writable(setting.reset_local);
        if (adapter.notice_sink) |sink| try sink.emit(sink.ptr, .{ .code = "25P01", .severity = .warning, .message = "SET LOCAL can only be used in transaction blocks" });
        return runtime.Result.empty(alloc, "SET");
    }
    if (setting == .show) {
        const name = setting.show;
        const resolved = try view.resolve(name);
        var numeric_buffer: [32]u8 = undefined;
        const rendered = switch (resolved.value) {
            .string => |value| value,
            .integer => |value| try std.fmt.bufPrint(&numeric_buffer, "{d}", .{value}),
            .boolean => |value| if (value) "on" else "off",
        };
        return runtime.Result.singleText(alloc, "SHOW", name, rendered);
    }
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const old = adapter.setting_overlay;
    if (old.len >= connections.max_overlay_entries and setting == .set) return error.SettingLimitExceeded;
    const entries = try scratch.alloc(settings.OverlayEntry, old.len + 1);
    var count: usize = 0;
    var identity: settings.Identity = undefined;
    var replacement: ?settings.OverlayEntry = null;
    switch (setting) {
        .set => |value| {
            const definition = try view.writable(value.name);
            identity = definition.identity;
            replacement = .{ .identity = identity, .value = try settings.normalizeDefinedValue(definition, try settings.parseValue(definition.kind, value.value)) };
        },
        .reset => |name| identity = (try view.writable(name)).identity,
        .show, .reset_local => unreachable,
    }
    var replaced = false;
    for (old) |entry| {
        if (entry.identity.id == identity.id) {
            if (replacement) |next| {
                entries[count] = next;
                count += 1;
                replaced = true;
            }
        } else {
            entries[count] = entry;
            count += 1;
        }
    }
    if (replacement) |next| if (!replaced) {
        entries[count] = next;
        count += 1;
    };
    _ = try connections.mutateWithCommand(store, .{ .overlay = .{ .id = id, .expected_revision = expected_revision, .entries = entries[0..count] } }, principal, owner_node_id, now_ms, adapter.context.sql_command_fence);
    return runtime.Result.empty(alloc, if (setting == .set) "SET" else "RESET");
}

fn showPath(alloc: std.mem.Allocator, value: ?commands.SearchPath, namespace: []const u8) !runtime.Result {
    var scratch: std.heap.ArenaAllocator = .init(alloc);
    defer scratch.deinit();
    const text = if (value) |path| try path.display(scratch.allocator()) else namespace;
    return runtime.Result.singleText(alloc, "SHOW", "search_path", text);
}
