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

//! Standby owners borrowed by the production cluster history. Replication applies
//! through DataServer into actual DBs; promotion crosses the authenticated
//! production admin surface and consumes the standby's durable WAL owner.
const std = @import("std");
const runtime = @import("../data/runtime.zig");
const admin_api = @import("../admin/mod.zig");
const hot_standby = @import("../replication/hot_standby/mod.zig");
const storage_io = @import("antfly_local_sources").storage_lsm_backend_storage_io;
const wal = @import("antfly_local_sources").storage_wal;
const http = @import("antfly_local_sources").common_http_http_common;
const catalog = @import("../api/table_catalog.zig");
const api = @import("../api/http_server.zig");
const metadata_api = @import("../metadata/api.zig");
const table_manager = @import("../metadata/table_manager.zig");
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const catalog_call = @import("../system_catalog/server_call.zig");
const operation = @import("antfly_local_sources").api_operation;
const api_client = @import("../api/http_client.zig");
const background = @import("antfly_local_sources").storage_background_runtime;
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const api_operation = @import("antfly_local_sources").api_operation;

pub const Owners = struct {
    pub const token = "vopr-standby-scaling-admin";
    const identity: hot_standby.primary.Identity = .{ .cluster_id = 6840, .shard_id = 0, .table_id = 0, .timeline_id = 1, .epoch = 1 };
    const log_path: [:0]const u8 = "/production-standby/receive";
    const progress_path: [:0]const u8 = "/production-standby/progress";
    const fence_path: [:0]const u8 = "/production-standby/fence";

    alloc: std.mem.Allocator,
    io: std.Io,
    storage: storage_io.IoStorage,
    replica_root: []u8,
    options: wal.WalOptions = .{},
    primary: ?hot_standby.primary.Primary = null,
    promoted_lsn: u64 = 0,
    primary_server: ?runtime.DataServer = null,
    primary_uri: ?[]u8 = null,
    primary_root: []u8,
    standby: ?hot_standby.standby.Standby = null,
    fences: ?hot_standby.fencing.Store = null,
    server: ?runtime.DataServer = null,
    uri: ?[]u8 = null,
    boundary: u64 = 0,
    observed_progress: hot_standby.standby.Progress = .{},
    promoted_sound: bool = false,

    pub fn create(alloc: std.mem.Allocator, io: std.Io, primary_root: []const u8) !*Owners {
        const self = try alloc.create(Owners);
        const replica_root = std.fmt.allocPrint(alloc, "{s}-standby", .{primary_root}) catch |err| {
            alloc.destroy(self);
            return err;
        };
        const owned_primary_root = std.fmt.allocPrint(alloc, "{s}-standby-primary", .{primary_root}) catch |err| {
            alloc.free(replica_root);
            alloc.destroy(self);
            return err;
        };
        self.* = .{ .alloc = alloc, .io = io, .storage = storage_io.IoStorage.init(io), .replica_root = replica_root, .primary_root = owned_primary_root };
        errdefer self.destroy();
        self.options = .{
            .storage = self.storage.storage(),
            .clock = .{ .ctx = self, .now_ns_fn = nowNs, .sleep_ns_fn = sleepNs },
        };
        self.primary = try hot_standby.primary.Primary.open(alloc, "/production-standby/primary", "/production-standby/slots", identity, .{
            .replication_log_options = .{ .wal_options = self.options },
            .slot_store_options = .{ .wal_options = self.options },
        });
        try self.primary.?.createSlot("standby", 0);
        self.standby = try hot_standby.standby.Standby.open(alloc, log_path, progress_path, identity, .{
            .receive_log_options = .{ .wal_options = self.options },
            .progress_wal_options = self.options,
        });
        self.fences = try hot_standby.fencing.Store.open(alloc, fence_path, .{ .wal_options = self.options });
        return self;
    }

    fn nowNs(ptr: ?*anyopaque) u64 {
        const self: *Owners = @ptrCast(@alignCast(ptr.?));
        return @intCast(@max(0, std.Io.Clock.awake.now(self.io).nanoseconds));
    }

    fn sleepNs(ptr: ?*anyopaque, ns: u64) void {
        const self: *Owners = @ptrCast(@alignCast(ptr.?));
        self.io.sleep(.fromNanoseconds(@intCast(ns)), .awake) catch unreachable;
    }

    pub fn primaryConfig(self: *Owners) runtime.DataServerHotStandbyConfig {
        const primary = &self.primary.?;
        return .{
            .admin_context = .{ .primary = primary, .primary_node_id = "primary", .fence_store = &self.fences.? },
            .admin_bearer_token = token,
        };
    }

    // Standalone hot standby and quorum Raft are distinct production ownership modes.
    // Both participate in one scheduler history without stacking hot standby over a
    // Raft apply path, which deliberately bypasses primary standby publication.
    const tables = [_]table_manager.TableRecord{.{ .table_id = 6850, .name = "standby_docs", .placement_role = "data" }};
    const ranges = [_]table_manager.RangeRecord{.{ .table_id = 6850, .group_id = 6851, .range_id = 6851, .start_key = "", .end_key = null }};

    fn status(_: *anyopaque) !metadata_api.MetadataStatus {
        return .{ .metadata_group_id = 6849, .metrics = .{} };
    }
    fn snapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        return .{ .status = try status(ptr), .tables = @constCast(&tables), .ranges = @constCast(&ranges), .stores = &.{}, .placement_intents = &.{}, .split_transitions = &.{}, .merge_transitions = &.{} };
    }
    fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    fn routing(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
        return .{ .metadata_group_id = 6849, .tables = @constCast(&tables), .ranges = @constCast(&ranges) };
    }
    fn freeRouting(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
    /// Public reads and writes fence on the table's privacy policy version.
    /// `standby_docs` declares no privacy policy, which production reports as
    /// the all-zero version.
    fn privacyBinding(_: *anyopaque, _: []const u8, _: ?u64) !metadata_api.PrivacyPolicyBinding {
        return .{ .metadata_group_id = 6849, .metadata_incarnation = null, .catalog_revision = 0, .policy_version = @splat(0) };
    }
    fn catalogSource(self: *Owners) catalog.CatalogSource {
        return .{ .ptr = self, .io = @import("antfly_runtime_abi").io_abi.Borrow.init(&self.io), .vtable = &.{ .admin_snapshot = snapshot, .free_admin_snapshot = freeSnapshot, .routing_snapshot = routing, .linearizable_routing_snapshot = routing, .free_routing_snapshot = freeRouting, .privacy_policy_binding = privacyBinding } };
    }
    fn resolvedStandbyTable(include_query_definition: bool) system_catalog.ResolvedTable {
        var resolved = system_catalog.ResolvedTable.fromTable(tables[0]);
        if (include_query_definition) resolved.query_definition = system_catalog.QueryDefinition.fromTable(tables[0]);
        return resolved;
    }
    fn isStandbyTarget(target: system_catalog.Target) bool {
        return std.mem.eql(u8, target.table, tables[0].name) and
            std.mem.eql(u8, target.database, system_catalog.default_database_name) and
            std.mem.eql(u8, target.namespace, system_catalog.default_namespace_name);
    }
    /// With a system-catalog capability the public API resolves bindings,
    /// write validation and query definitions through catalog Calls instead
    /// of the admin snapshot. Batch commits require `resolve_many` (trigger
    /// and integrity preparation); without any callback they fail with
    /// UnsupportedOperation, reported as 405. Answer the read Calls for the
    /// single fixture table in the shapes production metadata returns; every
    /// other Call stays unsupported.
    fn systemCatalog(_: *anyopaque, a: std.mem.Allocator, _: api_operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
        const table = tables[0];
        switch (input) {
            .resolve_many => |request| {
                const by_target = try a.alloc(?system_catalog.ResolvedTable, request.targets.len);
                defer a.free(by_target);
                for (request.targets, by_target) |target, *entry|
                    entry.* = if (isStandbyTarget(target)) resolvedStandbyTable(request.include_query_definitions) else null;
                const by_storage = try a.alloc(?system_catalog.ResolvedTable, request.storage_names.len);
                defer a.free(by_storage);
                // Unbound default.public tables keep their literal storage name.
                const logical = try a.alloc(?[]const u8, request.storage_names.len);
                defer a.free(logical);
                for (request.storage_names, by_storage, logical) |name, *entry, *logical_name| {
                    entry.* = if (std.mem.eql(u8, name, table.name)) resolvedStandbyTable(request.include_query_definitions) else null;
                    logical_name.* = null;
                }
                return std.json.Stringify.valueAlloc(a, system_catalog.ResolvedMany{
                    .revision = 1,
                    .tables = by_target,
                    .logical_names = logical,
                    .storage_tables = if (request.include_storage_bindings) by_storage else &.{},
                }, .{});
            },
            .resolve => |target| return std.json.Stringify.valueAlloc(a, if (isStandbyTarget(target)) resolvedStandbyTable(false) else null, .{}),
            .query_definition => |name| return std.json.Stringify.valueAlloc(a, if (std.mem.eql(u8, name, table.name)) system_catalog.QueryDefinition.fromTable(table) else null, .{}),
            .table_record_read => |name| return std.json.Stringify.valueAlloc(a, if (std.mem.eql(u8, name, table.name)) table else null, .{}),
            .write_validation => |name| {
                if (!std.mem.eql(u8, name, table.name)) return error.TableNotFound;
                return std.json.Stringify.valueAlloc(a, @import("../system_catalog/projection.zig").WriteValidation{ .schema_json = table.schema_json }, .{});
            },
            // No row policy is published for the fixture table.
            .policy_publication_status => return a.dupe(u8, "null"),
            else => return error.UnsupportedOperation,
        }
    }
    fn systemCatalog(_: *anyopaque, alloc: std.mem.Allocator, context: operation.RequestContext, call: catalog_call.Call) ![]u8 {
        try context.ensureActive();
        const table = tables[0];
        if (call == .write_validation) {
            if (!std.mem.eql(u8, call.write_validation, table.name)) return error.TableNotFound;
            return std.json.Stringify.valueAlloc(alloc, .{ .schema_json = table.schema_json }, .{});
        }
        if (call != .resolve_many) return error.UnsupportedOperation;
        const request = call.resolve_many;
        if (request.expected_revision) |revision| if (revision != 1) return error.CatalogGenerationChanged;
        const forward = request.targets.len == 1 and request.storage_names.len == 0;
        const reverse = request.targets.len == 0 and request.storage_names.len == 1;
        if (!forward and !reverse) return error.UnsupportedOperation;
        if (forward) {
            const target = request.targets[0];
            if (!std.mem.eql(u8, target.database, system_catalog.default_database_name) or
                !std.mem.eql(u8, target.namespace, system_catalog.default_namespace_name) or
                !std.mem.eql(u8, target.table, table.name)) return error.TableNotFound;
        } else if (!std.mem.eql(u8, request.storage_names[0], table.name)) return error.TableNotFound;
        var binding = system_catalog.ResolvedTable.fromTable(table);
        if (request.include_query_definitions) binding.query_definition = system_catalog.QueryDefinition.fromTable(table);
        const bindings = [_]?system_catalog.ResolvedTable{binding};
        const logical_names = [_]?[]const u8{table.name};
        return std.json.Stringify.valueAlloc(alloc, system_catalog.ResolvedMany{
            .revision = 1,
            .tables = if (forward) &bindings else &.{},
            .logical_names = if (reverse) &logical_names else &.{},
            .storage_tables = if (reverse and request.include_storage_bindings) &bindings else &.{},
        }, .{});
    }
    fn statusSource(self: *Owners) api.StatusSource {
        return .{ .ptr = self, .vtable = &.{ .status = status, .admin_snapshot = snapshot, .free_admin_snapshot = freeSnapshot, .routing_snapshot = routing, .linearizable_routing_snapshot = routing, .free_routing_snapshot = freeRouting, .system_catalog = systemCatalog } };
    }
    pub fn startPrimary(self: *Owners, backend: *background.BackendRuntime) !void {
        self.primary_server = runtime.DataServer.initFromLocalMetadataSources(self.alloc, .{
            .replica_root_dir = self.primary_root,
            .backend_runtime = backend,
            .api_server_cfg = .{ .admin_bearer_token = token, .deployment_mode = .standalone },
            .hot_standby = self.primaryConfig(),
        }, self.catalogSource(), self.statusSource());
        try self.primary_server.?.startPublicHttp();
        self.primary_uri = try self.primary_server.?.baseUri(self.alloc);
    }
    pub fn write(self: *Owners, executor: http.RequestExecutor, uri: []const u8, body: []const u8) !void {
        var client = api_client.ApiHttpClient.init(self.alloc, executor);
        var response = try client.fetchBatchResponse(uri, "standby_docs", body);
        defer response.deinit(self.alloc);
        if (response.status != 201 and response.status != 202) {
            std.debug.print("standby write status={d} body={s}\n", .{ response.status, response.body });
            return error.ProductionStandbyPublicWriteRejected;
        }
    }
    pub fn verify(self: *Owners, executor: http.RequestExecutor, uri: []const u8, key: []const u8, value: []const u8) !void {
        // Standby reads explicitly request the supported stale-read policy;
        // their visible boundary is checked against durable apply progress.
        const path = try std.fmt.allocPrint(self.alloc, "{s}/db/v1/tables/standby_docs/documents/{s}?consistency=stale", .{ uri, key });
        defer self.alloc.free(path);
        var response = try executor.execute(self.alloc, .{ .method = .GET, .uri = path });
        defer response.deinit(self.alloc);
        if (response.status != 200 or std.mem.indexOf(u8, response.body, value) == null) {
            std.debug.print("standby lookup key={s} status={d} body={s}\n", .{ key, response.status, response.body });
            return error.ProductionStandbyLostAcknowledgedWrite;
        }
    }

    pub fn startStandby(self: *Owners, backend: *background.BackendRuntime) !void {
        self.server = runtime.DataServer.initFromLocalMetadataSources(self.alloc, .{
            .replica_root_dir = self.replica_root,
            .api_server_cfg = .{ .deployment_mode = .standalone },
            .backend_runtime = backend,
            .hot_standby = .{
                .admin_context = .{ .standby = &self.standby.?, .standby_node_id = "standby", .fence_store = &self.fences.? },
                .standby_owner = &self.standby,
                .admin_bearer_token = token,
                .standby_replication = .{ .upstream_base_uri = self.primary_uri.?, .slot_name = "standby", .standby_log_path = log_path, .standby_progress_path = progress_path },
            },
        }, self.catalogSource(), self.statusSource());
        try self.server.?.startPublicHttp();
        self.uri = try self.server.?.baseUri(self.alloc);
    }

    pub fn catchUp(self: *Owners, executor: http.RequestExecutor, upstream: []const u8) !void {
        _ = try self.server.?.replicateHotStandbyStandbyUntilCaughtUp(executor, upstream, "standby", .{ .max_records = 8 });
        if (self.primary.?.lastLsn() == 0) return error.ProductionStandbyEmptyReplicationStream;
        const progress = self.standby.?.currentProgress();
        self.observed_progress = progress;
        if (progress.applied_lsn != self.primary.?.lastLsn() or progress.safe_read_lsn != progress.applied_lsn)
            return error.ProductionStandbyNotSafe;
    }

    pub fn admin(self: *Owners, executor: http.RequestExecutor, uri: []const u8, body: []const u8, expected_status: u16) !void {
        var response = try executor.execute(self.alloc, .{
            .method = .POST,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .authorization = "Bearer " ++ token,
        });
        defer response.deinit(self.alloc);
        if (response.status != expected_status) {
            std.log.err("production standby admin {s}: status={} body={s}", .{ uri, response.status, response.body });
            return error.ProductionStandbyAdminStatusMismatch;
        }
    }

    pub fn fence(self: *Owners, executor: http.RequestExecutor, upstream: []const u8) !void {
        const uri = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ upstream, admin_api.routes.standby_fence });
        defer self.alloc.free(uri);
        const body = try std.json.Stringify.valueAlloc(self.alloc, .{
            .identity = identity,
            .old_primary_id = "primary",
            .promoted_node_id = "standby",
            .new_timeline_id = @as(u64, 2),
            .new_epoch = @as(u64, 2),
            .generation = @as(u64, 1),
            .required_lsn = self.primary.?.lastLsn(),
            .observed_lsn = self.primary.?.lastLsn(),
            .force = false,
            .reason = "VOPR ownership cutover during automatic split",
        }, .{});
        defer self.alloc.free(body);
        try self.admin(executor, uri, body, 200);
        self.boundary = self.primary.?.lastLsn();
        if (self.boundary == 0) return error.ProductionStandbyEmptyPromotionBoundary;
    }

    pub fn standbyAdmin(self: *Owners, executor: http.RequestExecutor, expected_status: u16) !void {
        const uri = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ self.uri.?, admin_api.routes.standby_promotion_current_fence });
        defer self.alloc.free(uri);
        try self.admin(executor, uri, "{}", expected_status);
    }

    pub fn promote(self: *Owners, executor: http.RequestExecutor) !void {
        // Reconstruct the fence authority from durable storage before handing
        // ownership over. Both server contexts borrow this stable optional slot.
        self.fences.?.close();
        self.fences = null;
        self.fences = try hot_standby.fencing.Store.open(self.alloc, fence_path, .{ .wal_options = self.options });
        try self.standbyAdmin(executor, 200);
        if (self.standby != null or self.server.?.hot_standby_promoted_primary == null)
            return error.ProductionStandbyPromotionNotAdopted;
        const promoted = &self.server.?.hot_standby_promoted_primary.?;
        self.promoted_lsn = promoted.lastLsn();
        self.promoted_sound = promoted.identity.timeline_id == 2 and
            promoted.identity.epoch == 2 and promoted.lastLsn() > self.boundary;
        if (!self.promoted_sound) return error.ProductionStandbyInvalidPromotion;
    }

    pub fn stopPrimary(self: *Owners) void {
        if (self.primary_server) |*server| {
            server.beginTeardown();
            server.quiesceBackgroundWork();
            server.deinit();
            self.primary_server = null;
        }
    }

    pub fn beginTeardown(self: *Owners) void {
        if (self.primary_server) |*server| server.beginTeardown();
        if (self.server) |*server| server.beginTeardown();
    }

    pub fn destroy(self: *Owners) void {
        self.beginTeardown();
        self.stopPrimary();
        if (self.server) |*server| {
            server.beginTeardown();
            server.quiesceBackgroundWork();
            server.deinit();
        }
        if (self.uri) |uri| self.alloc.free(uri);
        if (self.standby) |*standby| standby.close();
        if (self.primary_uri) |uri| self.alloc.free(uri);
        self.alloc.free(self.primary_root);
        if (self.primary) |*primary| primary.close();
        if (self.fences) |*fences| fences.close();
        self.alloc.free(self.replica_root);
        self.alloc.destroy(self);
    }
};

test "production standby owners stream and promote through public HTTP on VoprIo" {
    try testProductionOwners(false);
}

test "production standby owners cancel after promotion and drain all borrowed tasks" {
    try testProductionOwners(true);
}

fn testProductionOwners(cancel_after_promotion: bool) !void {
    const vopr = @import("vopr");
    var allocator: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer std.debug.assert(allocator.deinit() == 0);
    const alloc = allocator.allocator();
    var tmp = std.testing.tmpDir(.{}); // vopr-audit: allow(host_filesystem) namespace for unused ancillary API stores; modeled replication uses VoprIo
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/standby", .{tmp.sub_path});
    defer alloc.free(root);
    // Match the 32 MiB headroom used by the other production-shaped
    // DataServer VOPR campaigns (data/runtime.zig, vopr/data_server.zig):
    // 8 MiB overflowed under Debug codegen on the equivalent single-server
    // Raft-merge campaign.
    var vopr_io = try vopr.vopr_io.VoprIo.init(.{ .tasks = .{ .stack_size = 32 * 1024 * 1024 } });
    defer vopr_io.deinit();
    var backend = try background.BackendRuntimeHandle.init(alloc, .{ .backend = .manual, .borrowed_io = .{ .general = vopr_io.io() }, .filesystem_io = vopr_io.io() });
    var backend_live = true;
    defer if (backend_live) backend.deinit();
    var standby_backend = try background.BackendRuntimeHandle.init(alloc, .{ .backend = .manual, .borrowed_io = .{ .general = vopr_io.io() }, .filesystem_io = vopr_io.io() });
    defer if (backend_live) standby_backend.deinit();
    var standby_jobs = @import("../storage/vopr_durable_job_lane.zig").Lane.init(alloc, vopr_io.io());
    defer standby_jobs.deinit();
    standby_backend.ptr().durable_jobs = standby_jobs.lane();
    var jobs = @import("../storage/vopr_durable_job_lane.zig").Lane.init(alloc, vopr_io.io());
    defer jobs.deinit();
    backend.ptr().durable_jobs = jobs.lane();
    const Worker = struct {
        alloc: std.mem.Allocator,
        io: std.Io,
        backend: *background.BackendRuntimeHandle,
        standby_backend: *background.BackendRuntimeHandle,
        backend_live: *bool,
        root: []const u8,
        done: bool = false,
        failure: ?anyerror = null,
        owners: ?*Owners = null,
        cancel_after_promotion: bool,
        promotion_complete: bool = false,
        fn run(self: *@This()) void {
            self.runInner() catch |err| {
                self.failure = err;
                if (err != error.Canceled) if (@errorReturnTrace()) |trace| std.debug.dumpErrorReturnTrace(trace);
            };
            self.standby_backend.deinit();
            self.backend.deinit();
            self.backend_live.* = false;
            self.done = true;
        }
        fn runInner(self: *@This()) !void {
            const owners = try Owners.create(self.alloc, self.io, self.root);
            self.owners = owners;
            defer {
                owners.destroy();
                self.owners = null;
            }
            var client = @import("../common/http/io_http_executor.zig").IoHttpExecutor.init(self.alloc, self.io, .{ .keep_alive = false });
            defer client.deinit();
            std.debug.print("standby owner: start primary\n", .{});
            try owners.startPrimary(self.backend.ptr());
            try owners.write(client.executor(), owners.primary_uri.?,
                \\{"inserts":{"before":{"title":"before-promotion"}},"sync_level":"write"}
            );
            std.debug.print("standby owner: start standby\n", .{});
            try owners.startStandby(self.standby_backend.ptr());
            try owners.catchUp(client.executor(), owners.primary_uri.?);
            std.debug.print("standby owner: verify replicated document\n", .{});
            try owners.verify(client.executor(), owners.uri.?, "before", "before-promotion");
            try owners.standbyAdmin(client.executor(), 409);
            std.debug.print("standby owner: fence primary\n", .{});
            try owners.fence(client.executor(), owners.primary_uri.?);
            try owners.catchUp(client.executor(), owners.primary_uri.?);
            std.debug.print("standby owner: stop primary\n", .{});
            owners.stopPrimary();
            std.debug.print("standby owner: promote standby\n", .{});
            try owners.promote(client.executor());
            self.promotion_complete = true;
            if (self.cancel_after_promotion) try self.io.sleep(.fromSeconds(3600), .awake);
            try owners.write(client.executor(), owners.uri.?,
                \\{"inserts":{"after":{"title":"after-promotion"}},"sync_level":"write"}
            );
            std.debug.print("standby owner: verify replicated document\n", .{});
            try owners.verify(client.executor(), owners.uri.?, "before", "before-promotion");
            try owners.verify(client.executor(), owners.uri.?, "after", "after-promotion");
            std.debug.print("standby owner: cleanup\n", .{});
        }
    };
    var worker = Worker{ .alloc = alloc, .io = vopr_io.io(), .backend = &backend, .standby_backend = &standby_backend, .backend_live = &backend_live, .root = root, .cancel_after_promotion = cancel_after_promotion };
    _ = vopr_io.io().async(Worker.run, .{&worker});
    var enabled: vopr.transition.List = .{};
    defer enabled.deinit(alloc);
    var events: vopr.event.Sink = .{};
    defer events.deinit(alloc);
    var choices = vopr.choice.PrefixedCooperativeSeeded.init(&.{}, 0xa17f_aa01);
    var cancellation_requested = false;
    for (0..100_000) |step| {
        if (cancel_after_promotion and worker.promotion_complete and !cancellation_requested) {
            cancellation_requested = true;
            worker.owners.?.beginTeardown();
            _ = try vopr_io.cancelAndDrainTasksForTeardown(alloc, 100_000);
        }
        if (vopr_io.scheduler().quiescent()) break;
        enabled.items.clearRetainingCapacity();
        events.deinit(alloc);
        try vopr_io.scheduler().enumerateReady(&enabled, alloc);
        try enabled.canonicalize();
        if (enabled.items.items.len == 0) return error.ProductionStandbyDeadlock;
        const selected = try choices.source().choose(.{
            .site_id = vopr.id.stable("choice", "production-standby.scheduler"),
            .site_name = "production-standby.scheduler",
            .occurrence = step,
            .enabled = enabled.items.items,
        });
        try vopr_io.scheduler().executeReady(selected, &events, alloc);
    } else {
        std.debug.print("standby owner budget done={} resources={any}\n", .{ worker.done, vopr_io.resourceSnapshot() });
        return error.ProductionStandbyTransitionBudgetExceeded;
    }
    if (cancel_after_promotion) {
        try std.testing.expectEqual(error.Canceled, worker.failure.?);
        try std.testing.expect(vopr_io.scheduler().quiescent());
    } else if (worker.failure) |err| return err;
    try std.testing.expect(worker.done);
    try vopr_io.ensureNoCapabilityViolation();
}
