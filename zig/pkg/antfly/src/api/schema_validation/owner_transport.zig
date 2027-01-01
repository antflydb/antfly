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

//! One borrowed route cut for admission's complete owner cohort. Routing is a
//! delivery hint, never authority; each owner independently signs its real cut.
const std = @import("std");
const local = @import("antfly_local_sources");
const router = @import("../table_router.zig");
const preparation = @import("preparation.zig");

// A route or an optional work hint can be temporarily unavailable while
// the prepared request is still valid. A changed generation, invalid
// signature or authorization failure must escape to the caller.
fn routeUnavailable(err: anyerror) bool {
    return switch (err) {
        error.CatalogRoutingUnavailable,
        error.MetadataSnapshotHeadMismatch,
        error.ConnectionRefused,
        error.Timeout,
        => true,
        else => @import("../sql/catalog/ddl_read.zig").unavailable(err),
    };
}

pub const Transport = struct {
    server: *@import("antfly_source_root").antfly_sources.http_server.ApiHttpServer,
    alloc: std.mem.Allocator,
    groups: []u64 = &.{},
    routes: ?[]router.GroupRoute = null,
    next: usize = 0,
    deadline_ns: ?u64 = null,

    pub fn deinit(self: *@This()) void {
        if (self.routes) |routes| router.freeGroupRoutes(self.alloc, routes);
        self.alloc.free(self.groups);
        self.* = undefined;
    }

    pub fn captureForeignKeys(self: *@This(), a: std.mem.Allocator, before: local.common_topology_records.TableRecord, names: []const []const u8, context: local.api_operation.RequestContext) !local.api_relational_integrity_commit.ForeignKeyValidationSource {
        try context.ensureActive();
        const reader = self.server.table_reads orelse return error.ForeignKeyValidationRequired;
        var snapshot = (try self.server.source.adminSnapshot()) orelse return error.IntegrityCatalogUnavailable;
        defer self.server.source.freeAdminSnapshot(&snapshot);
        const actual = for (snapshot.tables) |table| {
            if (table.table_id == before.table_id) break table;
        } else return error.CatalogGenerationChanged;
        if (!std.mem.eql(u8, actual.name, before.name) or !std.mem.eql(u8, actual.schema_json, before.schema_json)) return error.CatalogGenerationChanged;
        return local.api_relational_integrity_commit.captureForeignKeyValidationSource(a, reader, snapshot.tables, before.name, names, context);
    }

    pub fn prepareCohort(self: *@This(), ranges: []const local.common_topology_records.RangeRecord, caller: local.api_operation.RequestContext) !void {
        const context = try caller.platformDeadline();
        if (self.groups.len != 0) return error.InvalidGenerationPublication;
        // Owners are prepared sequentially. Bound the full cohort by the
        // statement budget even when the caller supplied no deadline.
        const statement_ms = (@import("../../pgwire/protocol.zig").Limits{}).statement_timeout_ms;
        const cohort_ms: u64 = @min(@as(u64, statement_ms), @as(u64, preparation.max_budget_ms) *| ranges.len);
        self.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| cohort_ms * std.time.ns_per_ms);
        self.groups = try self.alloc.alloc(u64, ranges.len);
        for (ranges, self.groups) |range, *group| group.* = range.group_id;
        if (self.server.cfg.deployment_mode == .standalone) return;
        if (self.server.cfg.deployment_mode != .distributed) return error.UnsupportedSqlExecution;
    }

    /// Resolves the complete route cut for `table` before the first owner is
    /// prepared, waiting within the request budget for a cut still being
    /// published. `prepare` calls it; it is public for the transport tests.
    pub fn refreshRoutes(self: *@This(), table: []const u8, caller: local.api_operation.RequestContext) !void {
        const context = try caller.platformDeadline();
        var fallback = router.CatalogBackedGroupRouter.init(self.server.catalogSource(), self.server.localSessionNodeId());
        const io = self.server.sharedApiIo() orelse return error.UnsupportedSqlExecution;
        const platform = @import("antfly_platform");
        const deadline = @min(self.deadline_ns orelse return error.InvalidGenerationPublication, context.deadline_ns orelse std.math.maxInt(u64));
        const hosted = (self.server.cfg.session_router orelse fallback.router()).withBudget(.{ .clock = .{ .deadline_ns = deadline }, .cancellation = context.cancellation });
        var retry_ns: u64 = 20 * std.time.ns_per_ms;
        // This phase is read-only: no owner fence or user command exists yet.
        // A newly published owner cohort may briefly precede its route report.
        // Refresh the complete route cut within the existing request budget;
        // never retry submission or retain a partially resolved cohort.
        while (true) {
            try context.ensureActive();
            const resolved = router.resolveTableGroupRoutes(self.alloc, self.server.catalogSource(), hosted, table, self.groups, .prefer_leader) catch |err|
                if (routeUnavailable(err)) null else return err;
            if (resolved) |routes| {
                if (self.routes) |previous| router.freeGroupRoutes(self.alloc, previous);
                self.routes = routes;
                return;
            }
            const remaining = deadline -| platform.time.monotonicNs();
            if (remaining == 0) return error.CatalogPublicationProofPending;
            io.sleep(.fromNanoseconds(@min(remaining, retry_ns)), .awake) catch return error.Canceled;
            retry_ns = @min(retry_ns * 2, 250 * std.time.ns_per_ms);
        }
    }

    pub fn prepare(self: *@This(), a: std.mem.Allocator, group: u64, table: []const u8, request: preparation.Request, caller: local.api_operation.RequestContext) ![]u8 {
        const context = try caller.platformDeadline();
        if (self.next >= self.groups.len or self.groups[self.next] != group) return error.InvalidGenerationPublication;
        // Freeze the owner's budget before routing so neither a refresh nor
        // a retry can extend it or borrow time from a later owner.
        const deadline = @min(
            self.deadline_ns orelse return error.InvalidGenerationPublication,
            context.deadline_ns orelse std.math.maxInt(u64),
            @import("antfly_platform").time.monotonicNs() +| preparation.max_budget_ms * std.time.ns_per_ms,
        );
        var bounded = context;
        bounded.deadline_ns = deadline;
        if (self.routes == null and self.server.cfg.deployment_mode == .distributed) try self.refreshRoutes(table, bounded);
        const index = self.next;
        self.next += 1;
        const io = self.server.sharedApiIo() orelse return error.UnsupportedSqlExecution;
        // A local quorum reader may not own schema work. Try the applied
        // assignment once, then use the normal route and owner discovery if
        // the hint has gone stale. Only a verified preparation can advance.
        const hinted = self.prepareHint(a, index, group, table, request, bounded) catch |err|
            if (routeUnavailable(err)) null else return err;
        if (hinted) |bytes| return bytes;
        var retry_ns: u64 = 20 * std.time.ns_per_ms;
        while (true) {
            try context.ensureActive();
            if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.CatalogPublicationProofPending;
            return self.prepareOnce(a, index, group, table, request, bounded) catch |err| {
                // Preparation is read-only. An owner can time out before
                // the caller does, including an HTTP 408 or 504. Keep the
                // same identity and cohort deadline across route refreshes.
                if (!routeUnavailable(err) and err != error.GenerationAdmissionPending and
                    err != error.SchemaValidationRuntimeRecoveryRequired and err != error.IndexOwnerReceiptChanged) return err;
                try context.ensureActive();
                const remaining = deadline -| @import("antfly_platform").time.monotonicNs();
                if (remaining == 0) return error.CatalogPublicationProofPending;
                io.sleep(.fromNanoseconds(@min(remaining, retry_ns)), .awake) catch return error.Canceled;
                retry_ns = @min(retry_ns * 2, 250 * std.time.ns_per_ms);
                if (self.server.cfg.deployment_mode == .distributed) try self.refreshRoutes(table, bounded);
                continue;
            };
        }
    }

    fn prepareHint(self: *@This(), a: std.mem.Allocator, index: usize, group: u64, table: []const u8, request: preparation.Request, context: local.api_operation.RequestContext) !?[]u8 {
        const routes = self.routes orelse return null;
        if (routes[index] != .local) return null;
        const hosted = self.server.cfg.session_router orelse return null;
        const budget = router.RouteBudget{ .clock = .{ .deadline_ns = context.deadline_ns }, .cancellation = context.cancellation };
        var hint = (try hosted.withBudget(budget).projectionWorkRoute(a, group)) orelse return null;
        defer hint.deinit(a);
        if (hint != .remote) return null;
        return self.prepareRemote(a, hint.remote.base_uri, group, table, request, context, hint.remote.node_id) catch |err| switch (err) {
            error.GenerationAdmissionPending, error.SchemaValidationRuntimeRecoveryRequired => null,
            else => return err,
        };
    }

    fn prepareOnce(self: *@This(), a: std.mem.Allocator, index: usize, group: u64, table: []const u8, request: preparation.Request, context: local.api_operation.RequestContext) ![]u8 {
        return self.prepareRouted(a, index, group, table, request, context) catch |err| switch (err) {
            error.NotLeader, error.GenerationAdmissionPending => {
                // A serving QuePaxa voter may answer reads while another
                // voter owns the schema workload. Discover the committed
                // assignment before asking that voter to sign its own root.
                return (self.prepareOnAssignedOwner(a, group, table, request, context) catch |route_err| switch (route_err) {
                    error.GroupLeaderUnavailable => return err,
                    else => return route_err,
                }) orelse return err;
            },
            else => return err,
        };
    }

    fn prepareRouted(self: *@This(), a: std.mem.Allocator, index: usize, group: u64, table: []const u8, request: preparation.Request, context: local.api_operation.RequestContext) ![]u8 {
        if (self.routes) |routes| switch (routes[index]) {
            .local => {},
            .remote => |remote| return self.prepareRemote(a, remote.base_uri, group, table, request, context, null),
        };
        return (self.server.cfg.schema_validation_preparation orelse return error.GenerationAdmissionPending).prepare(a, group, table, request, context);
    }

    fn prepareOnAssignedOwner(self: *@This(), a: std.mem.Allocator, group: u64, table: []const u8, request: preparation.Request, context: local.api_operation.RequestContext) !?[]u8 {
        if (self.server.cfg.shard_work_routing == null) return null;
        var snapshot = (try self.server.source.linearizableSnapshot(context)) orelse return null;
        defer self.server.source.freeAdminSnapshot(&snapshot);
        if (!std.meta.eql(snapshot.status.metadata_incarnation, @as(?[32]u8, request.metadata_incarnation))) return error.CatalogRoutingUnavailable;
        var client = @import("../http_client.zig").ApiHttpClient.init(a, self.server.cfg.session_executor orelse return error.HttpExecutorUnavailable);
        _ = client.withInternalServiceAuth(self.server.cfg.internal_service_secret, self.server.cfg.internal_service_issuer);
        const route = (try @import("../../metadata/quepaxa_shard_work.zig").resolvePublicOwner(a, &snapshot, request.namespace.table_id, group, &client, context)) orelse return null;
        defer a.free(route.uri);
        return try self.prepareRemote(a, route.uri, group, table, request, context, route.work.placement.node);
    }

    fn prepareRemote(self: *@This(), a: std.mem.Allocator, uri: []const u8, group: u64, table: []const u8, request: preparation.Request, context: local.api_operation.RequestContext, expected_node: ?u64) ![]u8 {
        var client = @import("../http_client.zig").ApiHttpClient.init(a, self.server.cfg.session_executor orelse return error.HttpExecutorUnavailable);
        _ = client.withInternalServiceAuth(self.server.cfg.internal_service_secret, self.server.cfg.internal_service_issuer);
        const started_ns = @import("antfly_platform").time.monotonicNs();
        errdefer {
            const elapsed_ms = (@import("antfly_platform").time.monotonicNs() -| started_ns) / std.time.ns_per_ms;
            if (elapsed_ms >= 500)
                std.log.warn("slow schema preparation request failed group={} node={?} elapsed_ms={}", .{ group, expected_node, elapsed_ms });
        }
        var response = try client.fetchSchemaValidationPreparation(uri, group, table, request, context);
        defer response.deinit();
        if (expected_node) |node| {
            if (response.value.signed.proof.identity.node_id != node) return error.SchemaValidationRuntimeRecoveryRequired;
        }
        return try a.dupe(u8, response.transport.body);
    }
};
