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

//! The Raft HTTP host can forward to an elected metadata leader. Bind
//! these transport callbacks once, leaving the catalog session responsible
//! for application admission, conditional commit and the applied result.
const std = @import("std");
const system_catalog_operations = @import("../system_catalog/operations.zig");
const api_operation = @import("antfly_local_sources").api_operation;
const http_common = @import("../raft/transport/http_common.zig");
const tables_api = @import("tables.zig");
const platform_time = @import("antfly_platform").time;
const metadata_service = @import("../metadata/service.zig");
const metadata_table_topology_mutations = @import("../metadata/table_topology_mutations.zig");
const raft_mutation_forwarding = @import("raft_mutation_forwarding.zig");

pub fn bind(methods: anytype) void {
    methods.system_catalog = HttpRoutedCatalog.call;
    methods.create_table = HttpRoutedTableMutations.createTable;
    methods.create_table_with_receipt = HttpRoutedTableMutations.createTableWithReceipt;
    methods.drop_table = HttpRoutedTableMutations.dropTable;
    methods.drop_table_exact = HttpRoutedTableMutations.dropTableExact;
}

const HttpRoutedCatalog = struct {
    fn call(ptr: *anyopaque, alloc: std.mem.Allocator, context: api_operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 {
        try input.authorizeDelegation(context);
        // An internal RPC grant cannot transfer a worker assignment.
        // If ownership moved, the successor must rediscover the job.
        if (context.metadata_work != null) {
            const Local = @import("../metadata/catalog_session.zig").PublicCall(metadata_service.MetadataHttpService);
            return Local.systemCatalog(ptr, alloc, context, input);
        }
        const svc: *metadata_service.MetadataHttpService = @ptrCast(@alignCast(ptr));
        var result: ?[]u8 = null;
        errdefer if (result) |bytes| alloc.free(bytes);
        const native = try context.platformDeadline();
        const ops = Ops{ .svc = svc, .alloc = alloc, .request = native, .input = input, .result = &result };
        try raft_mutation_forwarding.runRoutedMutation(svc, ops, .{
            .initial_remaining_ms = @min(try native.remainingTimeoutMs() orelse raft_mutation_forwarding.max_remaining_ms, raft_mutation_forwarding.max_remaining_ms),
        });
        return result orelse error.MetadataMutationOutcomeUnknown;
    }
    const Ops = struct {
        svc: *metadata_service.MetadataHttpService,
        alloc: std.mem.Allocator,
        request: api_operation.RequestContext,
        input: @import("../system_catalog/server_call.zig").Call,
        result: *?[]u8,
        pub fn local(self: @This()) anyerror!void {
            self.result.* = try system_catalog_operations.call(self.svc, self.alloc, self.request, self.input);
        }
        pub fn forward(self: @This(), peer: metadata_service.ReallocationProtocolPeer, forwarding: raft_mutation_forwarding.Context) anyerror!void {
            try self.request.ensureActive();
            var client = self.svc.tableMutationForwardClient();
            const uri = peer.orchestration_url orelse return error.NotLeader;
            if (!self.input.isMutation()) {
                // Reads need their body-bound read grant and catalog
                // identity, even when readiness activates a protocol floor.
                const incarnation = (try self.svc.metadataIncarnation()) orelse return error.MetadataIncarnationUnavailable;
                var cancellation = http_common.RequestCancellation.fromToken(self.request.cancellation);
                const read = try client.readSystemCatalog(uri, self.input, forwarding.remaining_ms, &cancellation);
                defer read.deinit(client.alloc);
                if (read.metadata_group_id != self.svc.metadata_group_id or !std.meta.eql(read.metadata_incarnation, incarnation)) return error.MetadataIncarnationMismatch;
                self.result.* = try self.alloc.dupe(u8, read.body);
                if (self.request.sql_scope_supersession_ready) |ready| ready.* = read.sql_scope_supersession_ready;
                if (self.request.sql_sequence_decoder_ready) |ready| ready.* = read.sql_sequence_decoder_ready;
            } else {
                const admin = self.input.requiresAdministrativeGrant();
                if (admin and !self.request.setting_admin) return error.Forbidden;
                var cancellation = http_common.RequestCancellation.fromToken(self.request.cancellation);
                const response = try client.forwardSystemCatalogWithControl(uri, self.input, forwarding, admin, .{ .cancellation = &cancellation, .submitted = self.request.sql_completion_submission });
                defer client.alloc.free(response);
                // A lost result allocation must retain an ambiguous write.
                self.result.* = self.alloc.dupe(u8, response) catch return error.MetadataMutationOutcomeUnknown;
            }
        }
    };
};

const HttpRoutedTableMutations = struct {
    fn cast(ptr: *anyopaque) *metadata_service.MetadataHttpService {
        return @ptrCast(@alignCast(ptr));
    }

    pub fn createTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) anyerror!void {
        _ = try createTableWithReceipt(ptr, alloc, table_name, req);
    }

    fn createTableWithReceipt(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) anyerror!?@import("../metadata/topology_protocol.zig").CreateReceipt {
        const svc = cast(ptr);
        var prepared = try PreparedCreate.init(alloc, table_name, req);
        defer prepared.deinit(alloc);
        const deadline_ns = platform_time.monotonicNs() +|
            @as(u64, raft_mutation_forwarding.max_remaining_ms) * std.time.ns_per_ms;
        var creation: ?@import("../metadata/topology_protocol.zig").CreateReceipt = null;
        const ops: CreateOps = .{
            .creation = &creation,
            .svc = svc,
            .alloc = alloc,
            .request = .{ .deadline_ns = deadline_ns },
            .table_name = table_name,
            .req = prepared.req,
            .body = prepared.body,
        };
        try runRoutedTableMutation(svc, ops);
        return creation;
    }

    pub fn dropTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8) anyerror!void {
        var result = try HttpRoutedTableMutations.dropTableExact(ptr, alloc, .{ .name = table_name });
        defer result.deinit(alloc);
    }

    fn dropTableExact(ptr: *anyopaque, alloc: std.mem.Allocator, target: @import("../metadata/topology_protocol.zig").DropTarget) anyerror!metadata_table_topology_mutations.DropResult {
        const svc = cast(ptr);
        const deadline_ns = platform_time.monotonicNs() +|
            @as(u64, raft_mutation_forwarding.max_remaining_ms) * std.time.ns_per_ms;
        var result: ?metadata_table_topology_mutations.DropResult = null;
        const ops: DropOps = .{
            .svc = svc,
            .alloc = alloc,
            .request = .{ .deadline_ns = deadline_ns },
            .target = target,
            .result = &result,
        };
        try runRoutedTableMutation(svc, ops);
        return result orelse error.MetadataMutationOutcomeUnknown;
    }

    const PreparedCreate = struct {
        req: tables_api.CreateTableRequest,
        expanded_indexes_json: []u8,
        body: []u8,

        fn init(
            alloc: std.mem.Allocator,
            table_name: []const u8,
            input: tables_api.CreateTableRequest,
        ) !PreparedCreate {
            var req = input;
            const expanded_indexes_json = try tables_api.expandSchemaDerivedAlgebraicIndexesAlloc(
                alloc,
                table_name,
                input.indexes_json orelse tables_api.default_indexes_json,
                tables_api.effectiveSchemaJson(input.schema_json),
            );
            errdefer alloc.free(expanded_indexes_json);
            req.indexes_json = expanded_indexes_json;
            const body = try tables_api.encodeStoredCreateTableRequestAlloc(alloc, req);
            errdefer alloc.free(body);
            try tables_api.validateTableCreateBodySize(body.len);
            return .{
                .req = req,
                .expanded_indexes_json = expanded_indexes_json,
                .body = body,
            };
        }

        pub fn deinit(self: *PreparedCreate, alloc: std.mem.Allocator) void {
            alloc.free(self.expanded_indexes_json);
            alloc.free(self.body);
            self.* = undefined;
        }
    };

    const CreateOps = struct {
        creation: *?@import("../metadata/topology_protocol.zig").CreateReceipt,
        svc: *metadata_service.MetadataHttpService,
        alloc: std.mem.Allocator,
        request: api_operation.RequestContext,
        table_name: []const u8,
        req: tables_api.CreateTableRequest,
        body: []const u8,

        pub fn local(self: @This()) anyerror!void {
            self.creation.* = try metadata_table_topology_mutations.createWithReceipt(
                self.svc,
                self.alloc,
                self.request,
                self.table_name,
                self.req,
            );
        }

        pub fn forward(
            self: @This(),
            peer: metadata_service.ReallocationProtocolPeer,
            forwarding: raft_mutation_forwarding.Context,
        ) anyerror!void {
            // Route resolution proves this is present; fail closed to a
            // pre-admission authority error rather than panic if a future
            // caller constructs `.forward` without the guarantee.
            const orchestration_url = peer.orchestration_url orelse return error.NotLeader;
            std.log.info("forwarding table create to metadata leader table={s} leader={d}", .{ self.table_name, peer.node_id });
            var client = self.svc.tableMutationForwardClient();
            self.creation.* = try client.forwardTableCreateWithReceipt(
                orchestration_url,
                self.table_name,
                self.body,
                forwarding,
            );
        }
    };

    const DropOps = struct {
        svc: *metadata_service.MetadataHttpService,
        alloc: std.mem.Allocator,
        request: api_operation.RequestContext,
        target: @import("../metadata/topology_protocol.zig").DropTarget,
        result: *?metadata_table_topology_mutations.DropResult,

        pub fn local(self: @This()) anyerror!void {
            self.result.* = try metadata_table_topology_mutations.drop(
                self.svc,
                self.alloc,
                self.request,
                self.target,
            );
        }

        pub fn forward(
            self: @This(),
            peer: metadata_service.ReallocationProtocolPeer,
            forwarding: raft_mutation_forwarding.Context,
        ) anyerror!void {
            const orchestration_url = peer.orchestration_url orelse return error.NotLeader;
            std.log.info("forwarding table drop to metadata leader table={s} leader={d}", .{ self.target.name, peer.node_id });
            var client = self.svc.tableMutationForwardClient();
            self.result.* = try client.forwardBoundTableDrop(
                orchestration_url,
                self.target,
                forwarding,
            );
        }
    };
};

const max_table_mutation_route_attempts: usize = 3;

/// Drives one public table create/drop through the current metadata
/// authority. `ops.local()` runs the existing local workflow when this node
/// is the leader; `ops.forward(peer)` sends the mutation to the resolved
/// leader otherwise. A typed `error.NotLeader` consumes a delivered hop;
/// `error.RaftMutationRequestNotSent` retries without consuming one because
/// the executor proved the request never crossed the process boundary.
/// Ambiguous transport or server failures surface unchanged and are never
/// replayed; callers converge through an exact state probe.
fn runRoutedTableMutation(router: anytype, ops: anytype) !void {
    return raft_mutation_forwarding.runRoutedMutation(router, ops, .{
        .max_attempts = max_table_mutation_route_attempts,
    });
}

test "routed table mutation runs locally on the metadata leader" {
    var script = RoutedTableMutationScript{ .routes = &.{.local} };
    try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
    try std.testing.expectEqual(@as(usize, 1), script.local_calls);
    try std.testing.expectEqual(@as(usize, 0), script.forward_calls);
}

test "routed table mutation forwards to the resolved leader from a follower" {
    var script = RoutedTableMutationScript{ .routes = &.{.{ .forward = .{ .node_id = 2, .orchestration_url = "http://leader" } }} };
    try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
    try std.testing.expectEqual(@as(usize, 0), script.local_calls);
    try std.testing.expectEqual(@as(usize, 1), script.forward_calls);
    try std.testing.expectEqual(@as(u8, 1), script.last_forwarding.?.forwards_remaining);
    try std.testing.expect(!script.last_forwarding.?.campaign_allowed);
}

test "routed table mutation rediscovers the leader after a typed pre-admission rejection" {
    var script = RoutedTableMutationScript{
        .routes = &.{
            .{ .forward = .{ .node_id = 2, .orchestration_url = "http://stale-leader" } },
            .{ .forward = .{ .node_id = 3, .orchestration_url = "http://new-leader" } },
        },
        .forward_errors = &.{error.NotLeader},
    };
    try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
    try std.testing.expectEqual(@as(usize, 2), script.forward_calls);
    try std.testing.expectEqual(@as(u8, 0), script.last_forwarding.?.forwards_remaining);
    try std.testing.expectEqual(@as(usize, 2), script.route_resolutions);
}

test "routed table mutation retries proven non-application with the same hop bound" {
    for ([_]bool{ false, true }) |local_first| {
        var script = RoutedTableMutationScript{
            .routes = if (local_first) &.{ .local, .{ .forward = .{ .node_id = 3, .orchestration_url = "http://new-leader" } } } else &.{
                .{ .forward = .{ .node_id = 2, .orchestration_url = "http://old-leader" } },
                .{ .forward = .{ .node_id = 3, .orchestration_url = "http://new-leader" } },
            },
            .local_errors = if (local_first) &.{error.MetadataMutationNotApplied} else &.{},
            .forward_errors = if (local_first) &.{} else &.{error.MetadataMutationNotApplied},
        };
        try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
        try std.testing.expectEqual(@as(usize, 2), script.route_resolutions);
        try std.testing.expectEqual(@as(u8, if (local_first) 1 else 0), script.last_forwarding.?.forwards_remaining);
        try std.testing.expect(!script.last_forwarding.?.campaign_allowed);
    }
    var bounded = RoutedTableMutationScript{
        .routes = &.{.{ .forward = .{ .node_id = 2, .orchestration_url = "http://flapping" } }},
        .forward_errors = &.{ error.MetadataMutationNotApplied, error.NotLeader, error.NotLeader },
    };
    try std.testing.expectError(error.MetadataMutationNotApplied, runRoutedTableMutation(&bounded, RoutedTableMutationScript.Ops{ .script = &bounded }));
    try std.testing.expectEqual(@as(usize, raft_mutation_forwarding.max_forwards), bounded.forward_calls);
}

test "routed table mutation preserves hop budget for provably unsent request" {
    var script = RoutedTableMutationScript{
        .routes = &.{
            .{ .forward = .{ .node_id = 2, .orchestration_url = "http://offline" } },
            .{ .forward = .{ .node_id = 3, .orchestration_url = "http://leader" } },
        },
        .forward_errors = &.{error.RaftMutationRequestNotSent},
    };
    try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
    try std.testing.expectEqual(@as(usize, 2), script.forward_calls);
    try std.testing.expectEqual(@as(u8, 1), script.last_forwarding.?.forwards_remaining);
}

test "routed table mutation rediscovery converges on a leader that becomes local" {
    var script = RoutedTableMutationScript{
        .routes = &.{
            .{ .forward = .{ .node_id = 2, .orchestration_url = "http://stale-leader" } },
            .local,
        },
        .forward_errors = &.{error.NotLeader},
    };
    try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
    try std.testing.expectEqual(@as(usize, 1), script.forward_calls);
    try std.testing.expectEqual(@as(usize, 1), script.local_calls);
}

test "routed table mutation rediscovers after local pre-admission leadership loss" {
    var script = RoutedTableMutationScript{
        .routes = &.{
            .local,
            .{ .forward = .{ .node_id = 3, .orchestration_url = "http://new-leader" } },
        },
        .local_errors = &.{error.NotLeader},
    };
    try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
    try std.testing.expectEqual(@as(usize, 1), script.local_calls);
    try std.testing.expectEqual(@as(usize, 1), script.forward_calls);
    try std.testing.expectEqual(@as(usize, 2), script.route_resolutions);
}

test "routed table mutation bounds leader rediscovery" {
    var script = RoutedTableMutationScript{
        .routes = &.{.{ .forward = .{ .node_id = 2, .orchestration_url = "http://flapping" } }},
        .forward_errors = &.{ error.NotLeader, error.NotLeader, error.NotLeader, error.NotLeader },
    };
    try std.testing.expectError(
        error.NotLeader,
        runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script }),
    );
    try std.testing.expectEqual(@as(usize, raft_mutation_forwarding.max_forwards), script.forward_calls);
}

test "routed table mutation never replays an ambiguous forward outcome" {
    var script = RoutedTableMutationScript{
        .routes = &.{.{ .forward = .{ .node_id = 2, .orchestration_url = "http://leader" } }},
        .forward_errors = &.{error.MetadataMutationOutcomeUnknown},
    };
    try std.testing.expectError(
        error.MetadataMutationOutcomeUnknown,
        runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script }),
    );
    try std.testing.expectEqual(@as(usize, 1), script.forward_calls);
}

test "routed table mutation surfaces resolution failure without mutating" {
    var script = RoutedTableMutationScript{ .routes = &.{}, .resolve_error = error.NotLeader };
    try std.testing.expectError(
        error.NotLeader,
        runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script }),
    );
    try std.testing.expectEqual(@as(usize, 0), script.local_calls);
    try std.testing.expectEqual(@as(usize, 0), script.forward_calls);
}

test "routed table mutation grants one bounded campaign owner" {
    var script = RoutedTableMutationScript{
        .routes = &.{},
        .resolve_error = error.NotLeader,
        .campaign_route = .local,
    };
    try runRoutedTableMutation(&script, RoutedTableMutationScript.Ops{ .script = &script });
    try std.testing.expectEqual(@as(usize, 1), script.campaign_calls);
    try std.testing.expectEqual(@as(usize, 1), script.local_calls);
}

const RoutedTableMutationScript = struct {
    routes: []const metadata_service.MetadataHttpService.TableMutationRoute,
    local_errors: []const anyerror = &.{},
    forward_errors: []const anyerror = &.{},
    resolve_error: ?anyerror = null,
    campaign_route: ?metadata_service.MetadataHttpService.TableMutationRoute = null,
    route_resolutions: usize = 0,
    campaign_calls: usize = 0,
    local_calls: usize = 0,
    forward_calls: usize = 0,
    last_forwarding: ?raft_mutation_forwarding.Context = null,

    pub fn resolveTableMutationRoute(self: *@This()) !metadata_service.MetadataHttpService.TableMutationRoute {
        if (self.resolve_error) |err| return err;
        const index = @min(self.route_resolutions, self.routes.len - 1);
        self.route_resolutions += 1;
        return self.routes[index];
    }

    pub fn resolveTableMutationRouteWithCampaign(
        self: *@This(),
        campaign_allowed: *bool,
        _: u32,
    ) !metadata_service.MetadataHttpService.TableMutationRoute {
        return self.resolveTableMutationRoute() catch |err| {
            const campaign_route = self.campaign_route orelse return err;
            if (err != error.NotLeader or !campaign_allowed.*) return err;
            campaign_allowed.* = false;
            self.campaign_calls += 1;
            self.resolve_error = null;
            return campaign_route;
        };
    }

    const Ops = struct {
        script: *RoutedTableMutationScript,

        pub fn local(self: @This()) anyerror!void {
            const index = self.script.local_calls;
            self.script.local_calls += 1;
            if (index < self.script.local_errors.len) return self.script.local_errors[index];
        }

        pub fn forward(
            self: @This(),
            peer: metadata_service.ReallocationProtocolPeer,
            forwarding: raft_mutation_forwarding.Context,
        ) anyerror!void {
            _ = peer;
            self.script.last_forwarding = forwarding;
            const index = self.script.forward_calls;
            self.script.forward_calls += 1;
            if (index < self.script.forward_errors.len) return self.script.forward_errors[index];
        }
    };
};
