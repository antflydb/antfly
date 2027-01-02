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

//! Translate a durable catalog result into visibility guarantees for API
//! consumers. The shared convergence loop owns retries and never resubmits.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const platform_time = @import("antfly_platform").time;
const convergence = @import("../metadata/catalog_convergence.zig");
const manager = @import("../metadata/table_manager.zig");
const Routes = @import("../metadata/http_routes.zig").Routes;
const http = @import("antfly_source_root").antfly_sources.http_server;
const Server = http.ApiHttpServer;
const tables = @import("tables.zig");

pub const Outcome = enum {
    visibility_pending,
    superseded,
    repair_required,
    repair_unavailable,

    pub fn status(self: Outcome) []const u8 {
        return switch (self) {
            .visibility_pending => "committed_visibility_pending",
            .superseded => "committed_superseded",
            .repair_required => "committed_repair_required",
            .repair_unavailable => "committed_repair_unavailable",
        };
    }

    pub fn headerValue(self: Outcome) []const u8 {
        return switch (self) {
            .visibility_pending => Routes.raft_mutation_outcome_committed_visibility_pending,
            .superseded => Routes.raft_mutation_outcome_committed_superseded,
            .repair_required, .repair_unavailable => Routes.raft_mutation_outcome_committed_repair_required,
        };
    }
};

pub const CreateGuarantee = enum { projection, write_quorum };

pub fn afterCreate(
    server: *Server,
    name: []const u8,
    local: Server.CommittedTableCreateLocalOutcome,
    guarantee: CreateGuarantee,
    context: operation.RequestContext,
) ?Outcome {
    switch (local) {
        .repair_required => return .repair_required,
        .repair_unavailable => return .repair_unavailable,
        .applied, .delegated => {},
    }
    const request = convergence.Request{ .name = name, .demand = .{ .lifecycle = .present }, .context = context };
    observeCreate(server, request, local, guarantee) catch |err| {
        std.log.warn("create committed before catalog visibility table={s} err={s}", .{ name, @errorName(err) });
        return .visibility_pending;
    };
    return null;
}

fn observeCreate(server: *Server, request: convergence.Request, local: Server.CommittedTableCreateLocalOutcome, guarantee: CreateGuarantee) !void {
    if (local == .delegated) return wait(server, request);
    if (guarantee == .write_quorum and !server.cfg.deployment_mode.isStandalone()) {
        var quorum = request;
        quorum.demand = .write_quorum;
        return wait(server, quorum);
    }
    // A local writer already created the table. Only the name and its required timeline
    // is needed here, even when the source also offers a routing barrier.
    return observeProjection(server, request, 10 * std.time.ns_per_s);
}

/// A caller losing its observation budget cannot revoke a committed drop.
/// Always offer the exact retirement receipt to storage, even on cancellation.
/// The storage owner journals the intent before checking group ownership.
pub fn afterDrop(
    server: *Server,
    alloc: std.mem.Allocator,
    name: []const u8,
    contract: @import("../metadata/topology_protocol.zig").DropCleanupContract,
    context: operation.RequestContext,
) ?Outcome {
    const demand: convergence.Demand = if (contract.table_id != 0)
        .{ .retired_table = contract.table_id }
    else
        .{ .lifecycle = .absent };
    var outcome: ?Outcome = null;
    wait(server, .{ .name = name, .demand = demand, .context = context }) catch |err| {
        std.log.warn("drop committed before retirement became visible table={s} id={d} err={s}", .{ name, contract.table_id, @errorName(err) });
        outcome = .repair_required;
    };
    if (server.table_writes) |writes| {
        _ = writes.dropTable(alloc, name, contract) catch |err| switch (err) {
            error.TableNotFound => null,
            error.DropCleanupIntentNotDurable => {
                std.log.err("drop committed without durable cleanup intent table={s} id={d}", .{ name, contract.table_id });
                return .repair_unavailable;
            },
            else => {
                std.log.warn("drop committed with pending cleanup table={s} id={d} err={s}", .{ name, contract.table_id, @errorName(err) });
                return .repair_required;
            },
        };
    }
    return outcome;
}

pub fn wait(server: *Server, request: convergence.Request) !void {
    if (try server.source.waitCatalog(request)) return;
    return observeProjection(server, request, if (request.demand == .projection or request.demand == .extension) 10 * std.time.ns_per_s else 30 * std.time.ns_per_s);
}

fn observeProjection(server: *Server, request: convergence.Request, timeout_ns: u64) !void {
    const context = try request.context.platformDeadline();
    return convergence.wait(Projection{ .server = server, .context = context }, request.name, request.demand, .{
        .deadline_ns = context.deadline_ns,
        .timeout_ns = timeout_ns,
        .interval_ns = 50 * std.time.ns_per_ms,
    });
}

/// Unmounted sources may expose a table lookup or projected snapshot only.
/// Losing an advertised read barrier can never select a weaker source.
const Projection = struct {
    server: *Server,
    context: operation.RequestContext,

    pub fn nowNs(_: @This()) u64 {
        return platform_time.monotonicNs();
    }

    pub fn observe(self: @This(), name: []const u8, demand: convergence.Demand, _: bool, deadline: u64) !bool {
        var context = self.context;
        context.deadline_ns = deadline;
        try context.ensureActive();
        const server = self.server;
        var snapshot = (try server.source.linearizableSnapshot(context)) orelse blk: {
            if (demand == .committed_schema) {
                const table = (try server.loadOwnedTableRecord(server.alloc, name)) orelse return false;
                defer manager.freeTable(server.alloc, table);
                return demand.committed_schema.matches(server.alloc, table);
            }
            break :blk (try server.source.adminSnapshot()) orelse return error.UnsupportedOperation;
        };
        defer server.source.freeAdminSnapshot(&snapshot);
        if (demand == .lifecycle) return demand.lifecycle.matchesProjection(tables.findTableByName(&snapshot, name));
        return demand.matches(server.alloc, &snapshot, name, .local);
    }

    pub fn advance(self: @This(), _: []const u8, delay: u64, _: bool) !void {
        try http.sleepNsCancellable(null, delay, self.context.cancellation);
    }
};

test "catalog convergence never restarts a timed out provider through an unguarded snapshot" {
    const api = @import("../metadata/api.zig");
    const Fixture = struct {
        waits: u8 = 0,
        unguarded: u8 = 0,
        authority: u8 = 0,

        fn status(_: *anyopaque) !api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        fn expired(raw: *anyopaque, input: convergence.Request) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.waits += 1;
            try std.testing.expectEqualStrings("docs", input.name);
            return error.TableVisibilityTimeout;
        }

        fn snapshot(raw: *anyopaque) !api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.unguarded += 1;
            return error.UnexpectedRead;
        }

        fn barrier(raw: *anyopaque, context: operation.RequestContext) !?api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.authority += 1;
            try std.testing.expect(context.deadline_ns != null);
            return error.NotLeader;
        }

        fn canceled(_: *const anyopaque) bool {
            return true;
        }
    };
    var fixture: Fixture = .{};
    var server = Server.init(std.testing.allocator, .{}, .{
        .ptr = &fixture,
        .vtable = &.{ .status = Fixture.status, .wait_catalog = Fixture.expired, .admin_snapshot = Fixture.snapshot },
    }, null, null);
    defer server.deinit();
    try std.testing.expectError(error.TableVisibilityTimeout, server.waitForMetadataProjection("docs", "{}", null));
    try std.testing.expectEqual(Outcome.visibility_pending, afterCreate(&server, "docs", .delegated, .write_quorum, .{}).?);
    try std.testing.expectEqual(Outcome.visibility_pending, afterCreate(&server, "docs", .delegated, .projection, .{}).?);
    try std.testing.expectEqual(@as(u8, 3), fixture.waits);
    const canceled: operation.RequestContext = .{ .cancellation = .{ .ptr = &fixture, .is_cancelled_fn = Fixture.canceled } };
    const request = convergence.Request{ .name = "docs", .demand = .{ .lifecycle = .present }, .context = canceled };
    try std.testing.expectError(error.Canceled, wait(&server, request));
    try std.testing.expectEqual(@as(u8, 3), fixture.waits);
    server.source.vtable = &.{ .status = Fixture.status, .linearizable_snapshot = Fixture.barrier, .admin_snapshot = Fixture.snapshot };
    try std.testing.expectError(error.NotLeader, server.waitForMetadataProjection("docs", "{}", null));
    try std.testing.expectEqual(@as(u8, 1), fixture.authority);
    try std.testing.expectEqual(@as(u8, 0), fixture.unguarded);
}
