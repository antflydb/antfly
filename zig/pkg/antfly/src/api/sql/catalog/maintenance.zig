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

//! SQL maintenance coordinates bounded native work across the exact owner
//! cohort. Completion is observation of finished work, never mere admission.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const contract = local.api_sql_maintenance_contract;
const catalog = local.sql_catalog;
const ast = local.sql_ast;
const execution = @import("../execution/execution.zig");
const metadata = @import("../../../metadata/api.zig");
const domain = local.system_catalog_domain;
const wire = @import("antfly_indexes_openapi").types;
const A = std.mem.Allocator;

/// The fence is derived from the very snapshot used to select this owner.
/// TEMP admission is a process-local capability locally, and a body-bound
/// signed grant when the existing hosted client forwards to a remote owner.
fn maintenanceGroup(root: *execution.Adapter, a: A, table: catalog.Table, cut: metadata.AdminSnapshot, group: u64, body: []const u8, cancellation: local.storage_db_types.CancellationToken, context: local.api_operation.RequestContext) !?[]u8 {
    const writer = root.server.table_writes orelse return error.UnsupportedSqlExecution;
    if (table.sql_persistence == null) return writer.sqlMaintenanceGroup(a, group, table.physical_name, body, cancellation);
    const normalized = try context.platformDeadline();
    const routing: metadata.CatalogRoutingSnapshot = .{ .metadata_group_id = cut.status.metadata_group_id, .metadata_incarnation = cut.status.metadata_incarnation, .tables = cut.tables, .ranges = cut.ranges };
    var fence = try nativeMaintenanceFence(a, routing, table.id, table.physical_name, table.sql_persistence.?, group, normalized.deadline_ns);
    fence.admission_relation_minter = try @import("relation_lifetimes.zig").ownerMinterForRelation(root.server, root.context, table.sql_persistence);
    fence.admission_sql_relation_owner = if (fence.admission_relation_minter) |minter| minter.owner else null;
    fence.admission_deadline_ns = normalized.deadline_ns;
    fence.admission_deadline_io = normalized.deadline_io;
    fence.admission_cancellation = cancellation;
    return writer.sqlMaintenanceGroupRouted(a, fence, group, table.physical_name, body, cancellation);
}

fn nativeMaintenanceFence(a: A, routing: metadata.CatalogRoutingSnapshot, table_id: u64, table_name: []const u8, descriptor: local.common_topology_records.RelationPersistence.Descriptor, group: u64, deadline: ?u64) !metadata.CatalogRouteFence {
    var plan = (try @import("../../table_catalog.zig").routePlanFromSnapshotUntil(a, routing, table_name, .{ .group = group }, deadline)) orelse return error.TableNotFound;
    defer plan.deinit(a);
    if (plan.table_id != table_id or plan.groups.len != 1 or plan.groups[0].execution != .native_local or !plan.groups[0].execution.native_local.eql(descriptor)) return error.SqlRelationOwnerChanged;
    return .{ .metadata_group_id = plan.metadata_group_id, .metadata_incarnation = plan.metadata_incarnation, .catalog_revision = plan.catalog_revision, .table_id = plan.table_id, .topology_epoch = plan.topology_epoch, .route = plan.groups[0] };
}

fn wait(root: *execution.Adapter) !void {
    try root.context.ensureActive();
    const io = root.server.sharedApiIo() orelse return error.UnsupportedSqlExecution;
    try io.sleep(.fromMilliseconds(10), .awake);
    try root.context.ensureActive();
}

fn tableForIndex(root: *execution.Adapter, a: A, name: ast.Name) !catalog.Table {
    const targets = try @import("catalog.zig").maintenanceIndexTargets(a, root.context, root.database, root.namespace, name, root.ddl_search_path);
    if (targets.len == 0) return error.SqlIndexNotFound;
    const request: domain.ResolveMany = .{ .relations = targets, .include_query_definitions = true, .expected_revision = root.revision };
    const bytes = try root.server.source.systemCatalog(a, root.context, .{ .resolve_many = request });
    const cut = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, bytes, .{ .allocate = .alloc_always });
    try cut.validateRelations(request);
    try root.context.checkCatalogIncarnation(cut.relation_epoch);
    for (cut.relations, targets) |found, target| if (found) |owner| {
        root.revision = cut.revision;
        const backend = root.backend();
        const table = try backend.vtable.resolve(backend.ptr, a, .{ .database = target.database, .namespace = target.namespace, .table = owner.logical_table }, .admin);
        if (owner.owner.kind != .index) return error.SqlWrongObjectType;
        if (table.id != owner.owner.table_id or table.schema_version != owner.owner.schema_version) return error.CatalogGenerationChanged;
        return table;
    };
    return error.SqlIndexNotFound;
}

fn validateCut(table: catalog.Table, cut: metadata.AdminSnapshot) !void {
    const record = @import("../../tables.zig").findTableByName(&cut, table.physical_name) orelse return error.TableNotFound;
    if (record.table_id != table.id or !std.mem.eql(u8, record.schema_json, table.schema_json)) return error.PreparedGenerationChanged;
    if (!std.meta.eql(record.sql_persistence, table.sql_persistence)) return error.SqlRelationOwnerChanged;
    if (record.restore_backup_id.len != 0 or record.relational_retirement_json.len != 0) return error.TableTransitionActive;
    var count: usize = 0;
    for (cut.ranges) |range| if (range.table_id == table.id) {
        if (range.restore_backup_id.len != 0) return error.TableTransitionActive;
        count += 1;
    };
    if (count == 0) return error.LeaderUnavailable;
}

pub fn execute(root: *execution.Adapter, allocators: catalog.DdlAllocators, ddl: ast.CatalogDdl) !catalog.DdlOutcome {
    const intent = ddl.maintenance orelse return error.InvalidSqlSyntax;
    if (root.active_transaction != null) return error.SqlMaintenanceInTransaction;
    if (root.server.cfg.auth_enabled and root.identity.* == null) return error.Forbidden;
    try root.context.ensureActive();
    var region = std.heap.ArenaAllocator.init(allocators.scratch);
    defer region.deinit();
    const a = region.allocator();
    const previous_privileges = root.table_privileges;
    root.table_privileges = local.system_catalog_privileges.Access.bit(.maintain);
    defer root.table_privileges = previous_privileges;
    const backend = root.backend();
    const table = if (ddl.kind == .index) try tableForIndex(root, a, ddl.name) else try backend.vtable.resolve(backend.ptr, a, ddl.name, .admin);
    try @import("../execution/authorization_runtime.zig").authorize(root, a, table);
    if (intent.operation == .cluster and (root.connection_id == null or root.context.sql_command_fence == null)) return error.SqlConnectionRequired;
    if (table.external_base_source != null) return error.ExternalLakeReadOnly;
    for (intent.columns) |name| _ = try table.column(name);
    const operation_name: []const u8 = switch (intent.operation) {
        .vacuum => "VACUUM",
        .analyze => "ANALYZE",
        .reindex => "REINDEX",
        .cluster => "CLUSTER",
    };
    const verbose_message = if (intent.verbose) try std.fmt.allocPrint(a, "{s} completed for table \"{s}\"", .{ operation_name, ddl.name.table }) else null;
    if (verbose_message) |message| if (root.notice_sink) |sink| if (sink.reserve) |reserve| try reserve(sink.ptr, 1, message.len);
    _ = root.server.table_writes orelse return error.UnsupportedSqlExecution;
    var initial = (try root.server.source.adminSnapshot()) orelse return error.Unavailable;
    defer root.server.source.freeAdminSnapshot(&initial);
    try validateCut(table, initial);
    const topology = metadata.catalogTableTopology(table.id, initial.ranges);
    if (intent.operation == .reindex) {
        try reindex(root, a, allocators.scratch, table, if (ddl.kind == .index) ddl.name.table else null);
    } else if (intent.operation == .cluster) {
        try cluster(root, a, allocators.scratch, table, initial, intent.cluster_index);
    } else {
        var nonce: [16]u8 = undefined;
        try root.server.sqlPlanCacheIo().randomSecure(&nonce);
        const body = try std.json.Stringify.valueAlloc(a, contract.Request{ .table_id = table.id, .schema_version = table.schema_version, .request_id = nonce, .operation = if (intent.operation == .vacuum) .vacuum else .analyze, .full = intent.full, .analyze = intent.analyze, .columns = intent.columns }, .{});
        const control: @import("../../index_maintenance_control.zig").Control = .{ .request = root.context };
        const done = try a.alloc(bool, initial.ranges.len);
        @memset(done, false);
        while (true) {
            var pending = false;
            for (initial.ranges, 0..) |range, i| {
                if (range.table_id != table.id or done[i]) continue;
                try root.context.ensureActive();
                var quantum = std.heap.ArenaAllocator.init(allocators.scratch);
                defer quantum.deinit();
                const qa = quantum.allocator();
                const reply = maintenanceGroup(root, qa, table, initial, range.group_id, body, control.cancellation(), root.context) catch |err| switch (err) {
                    error.MaintenanceBusy, error.LeaderUnavailable, error.Unavailable => {
                        pending = true;
                        continue;
                    },
                    else => return err,
                } orelse return error.UnsupportedSqlExecution;
                defer qa.free(reply);
                if (reply.len > contract.max_bytes) return error.InvalidSqlBackendResponse;
                var response = try record_reader.parseFromSlice(contract.Response, allocators.scratch, reply, .{});
                defer response.deinit();
                if (response.value.table_id != table.id or response.value.schema_version != table.schema_version) return error.PreparedGenerationChanged;
                done[i] = response.value.done;
                pending = pending or !done[i];
            }
            if (!pending) break;
            try wait(root);
        }
    }
    var current = (try root.server.source.adminSnapshot()) orelse return error.Unavailable;
    defer root.server.source.freeAdminSnapshot(&current);
    try validateCut(table, current);
    const after = metadata.catalogTableTopology(table.id, current.ranges);
    if (topology.range_count != after.range_count or !std.mem.eql(u8, &topology.digest, &after.digest)) return error.TopologyChanged;
    if (intent.operation == .analyze or intent.analyze) {
        // Replace a prior negative cache entry immediately after explicit work.
        if (statistics(root, a, table) catch null) |sample| {
            const raw = try std.json.Stringify.valueAlloc(a, sample, .{});
            root.server.sql_schema_cache.statistics.put(root.server.sqlPlanCacheIo(), root.server.sql_schema_cache.allocator, table.id, table.schema_version, raw) catch {};
        }
    }
    try root.context.ensureActive();
    if (verbose_message) |message| if (root.notice_sink) |sink| try sink.emit(sink.ptr, .{ .message = message });
    return .{};
}

fn cluster(root: *execution.Adapter, a: A, scratch: A, table: catalog.Table, cut: metadata.AdminSnapshot, selected: ?[]const u8) !void {
    const locking = @import("../session/table_lock_execution.zig");
    if (selected) |name| {
        // Finish the selected index's existing publication before taking the
        // table lock that could block its builder. Do not wait on unrelated
        // index generations, and release each polling response normally.
        var readiness = try readyIndexes(root, scratch, table, name);
        defer readiness.deinit();
        for (readiness.statuses) |status| if (std.mem.eql(u8, name, status.index_name) and status.state != .ready) return error.SqlIndexNotReady;
    }
    // Use the same durable lock participants as ordinary SQL/native reads and
    // writes. No extra barrier registry, lock lease, or background owner.
    try locking.table(root, a, table, .access_exclusive, .block);
    var pinned = (try root.server.source.adminSnapshot()) orelse return error.Unavailable;
    defer root.server.source.freeAdminSnapshot(&pinned);
    try validateCut(table, pinned);
    const before = metadata.catalogTableTopology(table.id, cut.ranges);
    const current = metadata.catalogTableTopology(table.id, pinned.ranges);
    if (before.range_count != current.range_count or !std.mem.eql(u8, &before.digest, &current.digest)) return error.TopologyChanged;
    var nonce: [16]u8 = undefined;
    try root.server.sqlPlanCacheIo().randomSecure(&nonce);
    const control: @import("../../index_maintenance_control.zig").Control = .{ .request = root.context };
    // This is store-local physical placement, not a replicated logical row
    // encoding change. Probe EVERY pinned owner before the first rewrite;
    // older owners cannot admit this operation. ATBL8 independently prevents
    // an older binary from opening a physical image containing locations.
    for (cut.ranges) |range| {
        if (range.table_id != table.id) continue;
        const body = try std.json.Stringify.valueAlloc(a, contract.Request{ .table_id = table.id, .schema_version = table.schema_version, .request_id = nonce, .operation = .cluster_check, .cluster_index = selected }, .{});
        while (true) {
            try root.context.ensureActive();
            var region = std.heap.ArenaAllocator.init(scratch);
            defer region.deinit();
            const qa = region.allocator();
            const reply = maintenanceGroup(root, qa, table, cut, range.group_id, body, control.cancellation(), root.context) catch |err| switch (err) {
                error.MaintenanceBusy, error.LeaderUnavailable, error.Unavailable => {
                    try wait(root);
                    continue;
                },
                else => return err,
            } orelse return error.UnsupportedSqlExecution;
            if (reply.len > contract.max_bytes) return error.InvalidSqlBackendResponse;
            const response = try record_reader.parseFromSliceLeaky(contract.Response, qa, reply, .{});
            if (response.table_id != table.id or response.schema_version != table.schema_version) return error.PreparedGenerationChanged;
            if (!response.done or !response.available or response.row_heap_format != 1) return error.UnsupportedSqlExecution;
            break;
        }
    }
    const done = try a.alloc(bool, cut.ranges.len);
    @memset(done, false);
    const bodies = try a.alloc(?[]const u8, cut.ranges.len);
    @memset(bodies, null);
    for (cut.ranges, 0..) |range, i| {
        if (range.table_id != table.id) continue;
        bodies[i] = try std.json.Stringify.valueAlloc(a, contract.Request{ .table_id = table.id, .schema_version = table.schema_version, .request_id = nonce, .operation = .cluster, .cluster_index = selected, .cluster_admission = try locking.maintenanceAdmission(root, table.id, range.group_id) }, .{});
    }
    while (true) {
        var pending = false;
        for (cut.ranges, 0..) |range, i| {
            if (bodies[i] == null or done[i]) continue;
            try root.context.ensureActive();
            var region = std.heap.ArenaAllocator.init(scratch);
            defer region.deinit();
            const qa = region.allocator();
            const reply = maintenanceGroup(root, qa, table, cut, range.group_id, bodies[i].?, control.cancellation(), root.context) catch |err| switch (err) {
                error.MaintenanceBusy, error.RowHeapCollectionBusy, error.LeaderUnavailable, error.Unavailable => {
                    pending = true;
                    continue;
                },
                else => return err,
            } orelse return error.UnsupportedSqlExecution;
            if (reply.len > contract.max_bytes) return error.InvalidSqlBackendResponse;
            const response = try record_reader.parseFromSliceLeaky(contract.Response, qa, reply, .{});
            if (response.table_id != table.id or response.schema_version != table.schema_version) return error.PreparedGenerationChanged;
            done[i] = response.done;
            pending = pending or !done[i];
        }
        if (!pending) break;
        try wait(root);
    }
}

/// Collect only completed same-schema observations from every current owner.
/// Missing shards invalidate the whole estimate rather than treating them as
/// empty. No primary rows are read by this path.
fn statistics(root: *execution.Adapter, a: A, table: catalog.Table) !?contract.Aggregate {
    const writer = root.server.table_writes orelse return null;
    if (table.sql_persistence == null and writer.vtable.sql_maintenance_group == null) return null;
    var cut = (try root.server.source.adminSnapshot()) orelse return null;
    defer root.server.source.freeAdminSnapshot(&cut);
    try validateCut(table, cut);
    const topology = metadata.catalogTableTopology(table.id, cut.ranges);
    if (topology.range_count > 128) return null;
    var request = try root.context.platformDeadline();
    request.deadline_ns = @min(request.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| 100 * std.time.ns_per_ms);
    const control: @import("../../index_maintenance_control.zig").Control = .{ .request = request };
    const body = try std.json.Stringify.valueAlloc(a, contract.Request{ .table_id = table.id, .schema_version = table.schema_version, .request_id = @splat(1), .operation = .statistics }, .{});
    var budget: local.sql_memory_budget = .{ .backing = root.server.alloc, .limit = 32 * 1024 * 1024 };
    var scratch = std.heap.ArenaAllocator.init(budget.allocator());
    defer scratch.deinit();
    var result: contract.Aggregate = .{};
    for (cut.ranges) |range| {
        if (range.table_id != table.id) continue;
        try request.ensureActive();
        _ = scratch.reset(.free_all);
        const qa = scratch.allocator();
        const raw = (try maintenanceGroup(root, qa, table, cut, range.group_id, body, control.cancellation(), request)) orelse return null;
        if (raw.len > contract.max_bytes) return error.InvalidSqlBackendResponse;
        const response = try record_reader.parseFromSliceLeaky(contract.Response, qa, raw, .{ .allocate = .alloc_always });
        if (!response.done or !response.available) return null;
        const sample = response.statistics orelse return error.InvalidSqlBackendResponse;
        try sample.validate();
        const manager = @import("../../../metadata/table_manager.zig");
        if (response.table_id != table.id or response.schema_version != table.schema_version or sample.schema_version != table.schema_version or !sample.identity.eql(.{ .table_id = table.id, .shard_id = manager.rangeDocIdentityShardId(range), .range_id = manager.rangeDocIdentityRangeId(range) })) return error.PreparedGenerationChanged;
        if (result.fields.len == 0) {
            result.fields = try a.dupe(contract.Field, sample.fields);
            for (result.fields) |*field| field.name = try a.dupe(u8, field.name);
        } else {
            if (sample.fields.len != result.fields.len) return null;
            for (result.fields) |*field| {
                const matching = for (sample.fields) |candidate| {
                    if (std.mem.eql(u8, candidate.name, field.name)) break candidate;
                } else return null;
                field.sketch.merge(matching.sketch);
            }
        }
        result.rows +|= sample.rows;
    }
    return result;
}

/// Warm during binding, before this statement retains any native read view.
/// Later correlated/dynamic bindings use cached estimates or no estimate.
/// Missing advisory data must never force a second owner admission from a
/// cursor that already retains the same physical owner's snapshot.
pub fn prepareStatistics(root: *execution.Adapter, table: catalog.Table) !void {
    // A table-wide cache key cannot contain samples from a scoped read.
    if (root.identity.*) |identity| if (identity.tenant_session.len != 0) return;
    if (table.external_base_source != null or root.statistics_reads_started) return;
    try root.context.ensureActive();
    const cache = &root.server.sql_schema_cache.statistics;
    const io = root.server.sqlPlanCacheIo();
    const a = root.server.sql_schema_cache.allocator;
    const token = (cache.claim(io, a, table.id, table.schema_version) catch return) orelse return;
    var budget: local.sql_memory_budget = .{ .backing = root.server.alloc, .limit = 32 * 1024 * 1024 };
    var region = std.heap.ArenaAllocator.init(budget.allocator());
    defer region.deinit();
    const scratch = region.allocator();
    const sample = statistics(root, scratch, table) catch {
        cache.complete(io, a, table.id, table.schema_version, token, "null") catch {};
        try root.context.ensureActive();
        return;
    };
    const raw = std.json.Stringify.valueAlloc(scratch, sample, .{}) catch return;
    cache.complete(io, a, table.id, table.schema_version, token, raw) catch {};
    try root.context.ensureActive();
}

pub fn attachStatistics(root: *execution.Adapter, backing: A, table: catalog.Table, cursor: *catalog.Cursor) !?std.heap.ArenaAllocator {
    if (root.identity.*) |identity| if (identity.tenant_session.len != 0) return null;
    if (table.external_base_source != null) return null;
    var owner = std.heap.ArenaAllocator.init(backing);
    var retained = false;
    defer if (!retained) owner.deinit();
    const a = owner.allocator();
    const cache = &root.server.sql_schema_cache.statistics;
    const io = root.server.sqlPlanCacheIo();
    // Cursor acquisition must never start owner/catalog work. A retained
    // snapshot can itself delay the owner operation needed by a cache miss.
    const cached = (try cache.get(io, a, table.id, table.schema_version)) orelse return null;
    const aggregate = try record_reader.parseFromSliceLeaky(?contract.Aggregate, a, cached, .{});
    const sample = aggregate orelse return null;
    const columns = try a.alloc(catalog.ColumnStatistics, sample.fields.len);
    var width: u64 = 0;
    for (sample.fields, columns) |field, *column| {
        _ = table.column(field.name) catch return null;
        column.* = try field.sketch.estimate(a, field.name);
        width +|= column.average_bytes orelse 0;
    }
    cursor.column_statistics = columns;
    cursor.estimated_rows = sample.rows;
    cursor.estimated_bytes = if (width != 0) sample.rows *| width else null;
    retained = true;
    return owner;
}

fn observeIndexes(root: *execution.Adapter, a: A, table: catalog.Table) !@import("../../relational_index/status.zig").Collection {
    const reader = root.server.table_reads orelse return error.UnsupportedSqlExecution;
    var context = root.context;
    context.sql_relation_owner_minter = try @import("relation_lifetimes.zig").ownerMinterForRelation(root.server, context, table.sql_persistence);
    while (true) {
        try context.ensureActive();
        // Status performs a before/after catalog check. Retry an unstable
        // observation without changing or readmitting the repair owner ticket.
        return @import("../../relational_index/status.zig").collectAll(a, root.server.source, reader, table.physical_name, table.schema_json, context) catch |err| switch (err) {
            error.TopologyChanged, error.LeaderUnavailable, error.GroupLeaderUnavailable, error.Unavailable => {
                try wait(root);
                continue;
            },
            else => return err,
        };
    }
}

fn readyIndexes(root: *execution.Adapter, a: A, table: catalog.Table, selected: ?[]const u8) !@import("../../relational_index/status.zig").Collection {
    while (true) {
        var cut = try observeIndexes(root, a, table);
        var retained = false;
        defer if (!retained) cut.deinit();
        var ready = true;
        var found = selected == null;
        for (cut.statuses) |status| {
            if (selected) |name| if (!std.mem.eql(u8, name, status.index_name)) continue;
            found = true;
            ready = ready and (status.state == .ready or status.state == .failed);
        }
        if (!found) return error.SqlIndexNotFound;
        if (ready) {
            retained = true;
            return cut;
        }
        try wait(root);
    }
}

fn reindex(root: *execution.Adapter, a: A, scratch_backing: A, table: catalog.Table, selected: ?[]const u8) !void {
    // The replicated repair ticket has no native participant descriptor or
    // owner-bound ACK. A successful status read cannot authorize a repair.
    if (table.sql_persistence != null) return error.UnsupportedSqlExecution;
    // Reuse the /indexes replicated ticket protocol and wait on every exact
    // owner. UNIQUE/FK support keeps its ordinary write-side enforcement.
    const reader = root.server.table_reads orelse return error.UnsupportedSqlExecution;
    const writer = root.server.table_writes orelse return error.UnsupportedSqlExecution;
    if (table.storage_mode != .relational) return error.UnsupportedSqlExecution;
    var before = try readyIndexes(root, scratch_backing, table, selected);
    defer before.deinit();
    var found = selected == null;
    for (before.statuses) |status| {
        if (selected) |name| if (!std.mem.eql(u8, name, status.index_name)) continue;
        found = true;
        const owners = try a.alloc(wire.IndexMaintenanceOwnerProof, status.ranges.len);
        for (status.ranges, owners) |range, *proof| proof.* = .{ .group_id = range.group_id, .generation = range.generation, .slot = range.slot, .owner = range.owner, .comparison = range.comparison, .progress_digest = range.progress_digest, .maintenance_epoch = range.maintenance_epoch };
        var offset: usize = 0;
        while (offset < owners.len) {
            var chunk = std.heap.ArenaAllocator.init(scratch_backing);
            defer chunk.deinit();
            const ca = chunk.allocator();
            const end = @min(owners.len, offset + 128);
            const body = try std.json.Stringify.valueAlloc(ca, wire.IndexMaintenanceRequest{ .table_id = status.table_id, .schema_version = status.schema_version, .owners = owners[offset..end] }, .{});
            // An ambiguous reply is retried with exactly the same owner proofs.
            while (true) {
                const admitted = @import("../../relational_index/maintenance.zig").execute(scratch_backing, root.server.source, reader, writer, table.physical_name, status.index_name, .repair, body, root.context) catch |err| switch (err) {
                    error.TopologyChanged, error.LeaderUnavailable, error.Unavailable => {
                        try wait(root);
                        continue;
                    },
                    else => return err,
                };
                scratch_backing.free(admitted);
                break;
            }
            offset = end;
        }
        while (true) {
            var current = try observeIndexes(root, scratch_backing, table);
            defer current.deinit();
            const latest = for (current.statuses) |candidate| {
                if (std.mem.eql(u8, candidate.index_name, status.index_name)) break candidate;
            } else return error.PreparedGenerationChanged;
            if (latest.ranges.len != owners.len) return error.TopologyChanged;
            var ready = latest.state == .ready;
            for (owners) |owner| {
                const observation = for (latest.ranges) |candidate| {
                    if (std.mem.eql(u8, candidate.group_id, owner.group_id)) break candidate;
                } else return error.TopologyChanged;
                if (!std.mem.eql(u8, observation.generation, owner.generation) or observation.slot != owner.slot or !std.mem.eql(u8, observation.owner, owner.owner) or !std.mem.eql(u8, observation.comparison, owner.comparison)) return error.PreparedGenerationChanged;
                const epoch = try std.fmt.parseInt(u64, observation.maintenance_epoch, 10);
                const predecessor = try std.fmt.parseInt(u64, owner.maintenance_epoch, 10);
                if (epoch != predecessor + 1) return error.PreparedGenerationChanged;
                if (observation.state == .failed) return error.IndexBuildFailed;
                ready = ready and observation.state == .ready;
            }
            if (ready) break;
            try wait(root);
        }
    }
    if (!found) return error.SqlIndexNotFound;
}

test "SQL statistics cache cannot start owner work after native read admission" {
    var root: execution.Adapter = .{ .server = undefined, .identity = undefined, .context = .{}, .statistics_reads_started = true };
    try prepareStatistics(&root, .{ .id = 1, .physical_name = "retained", .schema_version = 1, .columns = &.{} });
}

test "SQL relation lifetime maintenance captures exact native image route and refuses descriptor substitution" {
    const p: local.common_topology_records.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 9, .generation_instance = @splat(3), .data_generation = 4 };
    var records = [_]@import("../../../metadata/table_manager.zig").TableRecord{.{ .table_id = 11, .name = "maintenance_owner", .sql_persistence = p }};
    var ranges = [_]@import("../../../metadata/table_manager.zig").RangeRecord{.{ .table_id = 11, .group_id = 13, .range_id = 17, .start_key = "", .end_key = null }};
    const cut: metadata.CatalogRoutingSnapshot = .{ .metadata_group_id = 19, .catalog_revision = 23, .tables = &records, .ranges = &ranges };
    const fence = try nativeMaintenanceFence(std.testing.allocator, cut, 11, "maintenance_owner", p, 13, null);
    try std.testing.expectEqual(@as(u64, 19), fence.metadata_group_id);
    try std.testing.expectEqual(@as(u64, 23), fence.catalog_revision);
    try std.testing.expect(fence.route.execution == .native_local);
    try std.testing.expect(fence.route.execution.native_local.eql(p));
    try std.testing.expectEqual(@as(u64, 13), fence.route.group_id);
    try std.testing.expect(fence.admission_sql_relation_owner == null);
    var changed = p;
    changed.data_generation += 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, nativeMaintenanceFence(std.testing.allocator, cut, 11, "maintenance_owner", changed, 13, null));
    try std.testing.expectError(error.TableNotFound, nativeMaintenanceFence(std.testing.allocator, cut, 11, "maintenance_owner", p, 29, null));
}

test "SQL relation lifetime maintenance rejects native REINDEX before issuing repair tickets" {
    const a = std.testing.allocator;
    var root: execution.Adapter = .{ .server = undefined, .identity = undefined, .context = .{} };
    var table: catalog.Table = .{
        .id = 11,
        .physical_name = "maintenance_owner",
        .schema_version = 1,
        .columns = &.{},
        .storage_mode = .relational,
        .sql_persistence = .{ .kind = .temporary, .owner_node_id = 7, .owner_store_id = 9, .generation_instance = @splat(3), .data_generation = 1, .owner = .{
            .connection_id = @splat(2),
            .wire_epoch = @splat(3),
            .execution_instance = @splat(4),
            .connection_generation = 1,
            .principal_digest = @splat(5),
        } },
    };
    root.context.sql_relation_owner = table.sql_persistence.?.owner;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const targets = @import("catalog.zig").maintenanceIndexTargets;
    var buffer: [72]u8 = undefined;
    const private = try root.context.sql_relation_owner.?.namespace(&buffer);
    const implicit = try targets(arena.allocator(), root.context, "default", "public", .{ .table = "by_id" }, null);
    try std.testing.expectEqual(@as(usize, 2), implicit.len);
    try std.testing.expectEqualStrings(private, implicit[0].namespace);
    try std.testing.expectEqualStrings("public", implicit[1].namespace);
    const explicit = try targets(arena.allocator(), root.context, "default", "public", .{ .namespace = "pg_temp", .table = "by_id" }, null);
    try std.testing.expectEqual(@as(usize, 1), explicit.len);
    try std.testing.expectEqualStrings(private, explicit[0].namespace);
    try std.testing.expectError(error.UnsupportedSqlExecution, reindex(&root, a, a, table, "by_id"));
    table.sql_persistence.?.kind = .unlogged;
    table.sql_persistence.?.owner = null;
    try std.testing.expectError(error.UnsupportedSqlExecution, reindex(&root, a, a, table, null));
}
