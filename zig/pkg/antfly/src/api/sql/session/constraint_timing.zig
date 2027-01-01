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

//! SET CONSTRAINTS changes durable session validation timing, never commit
//! authority. Publishing IMMEDIATE atomically validates the pending overlay.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const http = @import("antfly_source_root").antfly_sources.http_server;
const sessions = @import("../../transactions.zig");
const sql = @import("antfly_local_sources").sql_session;
const integrity = @import("antfly_local_sources").api_relational_integrity_commit;
const native = @import("antfly_local_sources").storage_relational_index;
const domain = @import("antfly_local_sources").system_catalog_domain;
const operation = @import("antfly_local_sources").api_operation;

pub fn set(server: *http.ApiHttpServer, alloc: std.mem.Allocator, identity: ?http.AuthenticatedIdentity, context: operation.RequestContext, scope: sql.Scope, lookup_namespace: []const u8, guard: sessions.Mutation, names: []const []const u8, deferred: bool) !void {
    const id = guard.id;
    try context.ensureActive();
    if (names.len > 256) return error.SqlLimitExceeded;
    if (try server.txn_sessions.principalAccess(alloc, id, http.transactionPrincipal(identity)) != .allowed) return error.SqlTransactionNotActive;
    const lease = server.txn_sessions.tryAcquireCommitExecution(id) orelse return error.SqlWriteCapacityUnavailable;
    defer lease.release();
    var state = (try server.txn_sessions.getSqlState(alloc, id)) orelse return error.SqlTransactionNotActive;
    defer state.deinit(alloc);
    if (state.execution_started or state.terminal != null) return error.SqlTransactionOutcomeUnknown;
    if (state.metadata.failed) return error.SqlTransactionAborted;
    if (state.owner_node_id != server.localSessionNodeId()) return error.SessionLeaseLost;
    if (!std.mem.eql(u8, state.metadata.database, scope.database) or !std.mem.eql(u8, state.metadata.namespace, scope.namespace)) return error.SqlTransactionNotActive;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const modes: []const native.ConstraintTiming = if (names.len == 0) &[_]native.ConstraintTiming{.{ .deferred = deferred }} else blk: {
        var tables: std.ArrayList(@import("../../../metadata/table_manager.zig").TableRecord) = .empty;
        var request: domain.TableList = .{ .database = scope.database, .namespace = lookup_namespace, .limit = 128 };
        while (true) {
            try context.ensureActive();
            const bytes = try server.source.systemCatalog(a, context, .{ .list_tables = request });
            const listing = try record_reader.parseFromSliceLeaky(@import("../../../system_catalog/projection.zig").TableListing, a, bytes, .{ .allocate = .alloc_always });
            if (request.revision) |revision| if (revision != listing.revision) return error.CatalogGenerationChanged;
            request.revision = listing.revision;
            request.legacy_membership = listing.legacy_membership;
            for (listing.entries) |entry| {
                const target: domain.Target = .{ .database = scope.database, .namespace = lookup_namespace, .table = entry.name };
                const resource = try target.resourceNameAlloc(a);
                if (identity) |authenticated| if (!http.permissionsAllow(authenticated.permissions, .table, resource, .write)) continue;
                if (tables.items.len >= 4096) return error.SqlLimitExceeded;
                try tables.append(a, entry.table);
            }
            const next = listing.next_after orelse break;
            if (request.after) |previous| if (std.mem.eql(u8, previous, next) and request.after_table_id == listing.next_table_id) return error.InvalidIntegrityContinuation;
            request.after = next;
            request.after_table_id = listing.next_table_id;
        }
        break :blk try integrity.resolveConstraintTiming(a, server.table_reads orelse return error.IntegrityCatalogUnavailable, tables.items, names, deferred, context);
    };
    var validation = Validation{ .server = server, .identity = identity, .context = context, .modes = modes, .immediate = !deferred };
    const empty: sessions.OwnedTransactionCommitRequest = .{};
    _ = (try server.txn_sessions.stageValidated(server.alloc, guard, &empty, .{ .ptr = &validation, .validate = Validation.apply })) orelse return error.SqlTransactionNotActive;
}

const Validation = struct {
    server: *http.ApiHttpServer,
    identity: ?http.AuthenticatedIdentity,
    context: operation.RequestContext,
    modes: []const native.ConstraintTiming,
    immediate: bool,

    fn apply(raw: *anyopaque, alloc: std.mem.Allocator, _: ?*const sessions.OwnedTransactionCommitRequest, candidate: *sessions.OwnedTransactionCommitRequest, _: *const sessions.OwnedTransactionCommitRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        for (self.modes) |mode| try candidate.setConstraintTiming(alloc, mode);
        // A named CHECK is already immediate. Resolution verifies its name,
        // but produces no timing change and must not scan staged rows.
        if (!self.immediate or self.modes.len == 0 or candidate.tables.len == 0) return;
        var authorization = try @import("../execution/authorization_runtime.zig").TransactionScope.init(self.server, self.identity, self.context, alloc, candidate.*);
        defer if (authorization) |*authority_owner| authority_owner.deinit();
        if (!try self.server.transactionRequestAuthorizedWithSql(self.identity, candidate.*, if (authorization) |*scope| scope else null)) return error.Forbidden;
        const request_context = if (authorization) |*scope| scope.context() else self.context;
        const requests_view = try candidate.distributedTables(alloc);
        defer requests_view.deinit();
        const requests = requests_view.tables;
        const selected = (try self.server.selectIntegritySnapshot(alloc, requests, request_context)) orelse return error.IntegrityCatalogUnavailable;
        var snapshot = selected.snapshot;
        defer self.server.source.freeAdminSnapshot(&snapshot);
        if (!selected.coordinated) return;
        var checked = integrity.validateConstraintTiming(alloc, self.server.table_reads orelse return error.IntegrityCatalogUnavailable, snapshot.tables, requests, request_context, candidate.constraint_timing.items) catch |err| refreshed: {
            if (err != error.PreparedGenerationChanged) return err;
            const authoritative = try self.server.authoritativeIntegritySnapshot(request_context);
            self.server.source.freeAdminSnapshot(&snapshot);
            snapshot = authoritative;
            if (!try integrity.metadataRequiresCoordination(alloc, snapshot.tables, requests)) return;
            break :refreshed try integrity.validateConstraintTiming(alloc, self.server.table_reads orelse return error.IntegrityCatalogUnavailable, snapshot.tables, requests, request_context, candidate.constraint_timing.items);
        };
        defer checked.deinit();
        // Retain original row observations discovered by retroactive checks.
        try @import("../../relational_session_statement.zig").retainObservations(alloc, candidate, checked.tables);
    }
};
