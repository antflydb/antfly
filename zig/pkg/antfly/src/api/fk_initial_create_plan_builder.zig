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

//! Build an initial FK table publication from one metadata-assigned hidden
//! identity. Begin rechecks the catalog revision and every owner descriptor.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const server_mod = @import("antfly_source_root").antfly_sources.http_server;
const operation = @import("antfly_local_sources").api_operation;
const domain = @import("antfly_local_sources").system_catalog_domain;
const records = @import("antfly_local_sources").common_topology_records;
const publication = @import("../metadata/fk_generation_publication.zig");
const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
const tables = @import("tables.zig");
const platform_time = @import("antfly_platform").time;
const existing = @import("fk_generation_plan_builder.zig");

fn retirementScopeForDeployment(mode: @import("antfly_local_sources").common_config.DeploymentMode) publication.InitialRetirementScope {
    return switch (mode) {
        .standalone, .embedded => .local_owner,
        .distributed, .serverless => .hosted_store,
    };
}

test "initial FK retirement scope is trusted deployment policy, not a client option" {
    try std.testing.expectEqual(publication.InitialRetirementScope.local_owner, retirementScopeForDeployment(.standalone));
    try std.testing.expectEqual(publication.InitialRetirementScope.local_owner, retirementScopeForDeployment(.embedded));
    try std.testing.expectEqual(publication.InitialRetirementScope.hosted_store, retirementScopeForDeployment(.distributed));
    try std.testing.expectEqual(publication.InitialRetirementScope.hosted_store, retirementScopeForDeployment(.serverless));
}

fn parentsSettled(alloc: std.mem.Allocator, tables_snapshot: []const records.TableRecord, child_name: []const u8, derived: []const publication.DerivedTransition) !bool {
    var parents = try existing.parentsByName(alloc, tables_snapshot, derived);
    defer parents.deinit(alloc);
    _ = parents.remove(child_name);
    var pending = false;
    var it = parents.valueIterator();
    while (it.next()) |slot| {
        const parent = slot.* orelse return error.ForeignKeyParentTableNotFound;
        if (parent.read_schema_json.len != 0) pending = true;
    }
    return !pending;
}

/// An existing parent migration can still replace its exact TableRecord while
/// owner read-index fences are being collected. Pin a finalized predecessor;
/// any new support definitions are staged in the initial publication plan,
/// not committed here. The owner stage waits for physical index readiness.
fn settledParentSnapshot(
    server: *server_mod.ApiHttpServer,
    context: operation.RequestContext,
    child_name: []const u8,
    derived: []const publication.DerivedTransition,
) !@import("../metadata/api.zig").AdminSnapshot {
    const io = server.restore_job_store.io orelse return error.AsyncRestoreUnavailable;
    const started = platform_time.monotonicNs();
    while (true) {
        try context.ensureActive();
        var snapshot = (try server.source.linearizableSnapshot(context)) orelse return error.MetadataCapabilityUnavailable;
        var release = true;
        defer if (release) server.source.freeAdminSnapshot(&snapshot);
        if (try parentsSettled(server.alloc, snapshot.tables, child_name, derived)) {
            release = false;
            return snapshot;
        }
        if (platform_time.monotonicNs() -| started >= 15 * std.time.ns_per_s)
            return error.ForeignKeyParentSchemaPending;
        try io.sleep(.fromMilliseconds(25), .awake);
    }
}

fn namespaceId(server: *server_mod.ApiHttpServer, alloc: std.mem.Allocator, context: operation.RequestContext, target: domain.Target) !u64 {
    if (std.mem.eql(u8, target.database, domain.default_database_name) and
        std.mem.eql(u8, target.namespace, domain.default_namespace_name))
        return domain.default_namespace_id;
    const bytes = try server.source.systemCatalog(alloc, context, .{ .read = .{
        .kind = .namespace,
        .database = target.database,
        .name = target.namespace,
    } });
    const state = try record_reader.parseFromSliceLeaky(domain.State, alloc, bytes, .{ .allocate = .alloc_always });
    for (state.resources) |resource| {
        if (resource.kind == .namespace and std.mem.eql(u8, resource.name, target.namespace)) return resource.id;
    }
    return error.NamespaceNotFound;
}

/// Resolve only the self edge after metadata has reserved the candidate's
/// physical identity. External edges have already been bound at DDL ingress.
fn bindReservedSelf(alloc: std.mem.Allocator, schema_json: []const u8, logical_name: []const u8, physical_name: []const u8) ![]const u8 {
    var value = try std.json.parseFromSliceLeaky(std.json.Value, alloc, schema_json, .{ .allocate = .alloc_always, .parse_numbers = false });
    if (value != .object) return error.InvalidGenerationPublication;
    const fks = value.object.getPtr("foreign_keys") orelse return schema_json;
    if (fks.* != .array) return error.InvalidGenerationPublication;
    var changed = false;
    for (fks.array.items) |*fk| {
        if (fk.* != .object) return error.InvalidGenerationPublication;
        const parent = fk.object.getPtr("parent_table") orelse return error.InvalidGenerationPublication;
        if (parent.* != .string) return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, parent.string, logical_name)) continue;
        parent.* = .{ .string = physical_name };
        changed = true;
    }
    return if (changed) try std.json.Stringify.valueAlloc(alloc, value, .{}) else schema_json;
}

/// Only the read-only preparation RPC may refresh an unavailable view.
/// Reuse the requested namespace, candidate and request deadline. Never
/// restart publication or reinterpret an uncertain mutation as a refusal.
pub fn transientPreparationRead(err: anyerror) bool {
    return switch (err) {
        error.CatalogOccupancyNotReady,
        error.MetadataSnapshotUnavailable,
        error.CatalogRoutingSnapshotTimeout,
        error.CatalogRoutingUnavailable,
        error.CatalogProjectionRefreshRequired,
        error.StorageReadTemporarilyUnavailable,
        error.ReadIndexTimeout,
        error.ReadUnavailable,
        => true,
        else => false,
    };
}

fn prepareInitial(source: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: publication.InitialCreatePrepareRequest) ![]u8 {
    for (0..4) |attempt| {
        try context.ensureActive();
        return source.systemCatalog(alloc, context, .{ .fk_initial_create_prepare = input }) catch |err| {
            if (attempt == 3 or !transientPreparationRead(err)) return err;
            const delay_ms = @as(u32, 10) << @intCast(attempt);
            if (try context.remainingTimeoutMs()) |remaining| if (remaining <= delay_ms) return err;
            platform_time.sleepNs(delay_ms * std.time.ns_per_ms);
            continue;
        };
    }
    unreachable;
}

test "FK publication retries only a transient preparation read under its original deadline" {
    const Fixture = struct {
        calls: usize = 0,
        failure: anyerror = error.CatalogOccupancyNotReady,
        deadline: u64,

        fn systemCatalog(self: *@This(), a: std.mem.Allocator, ctx: operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            try std.testing.expectEqual(self.deadline, ctx.deadline_ns.?);
            try std.testing.expectEqualStrings("child", call.fk_initial_create_prepare.logical_name);
            self.calls += 1;
            if (self.calls == 1) return self.failure;
            return a.dupe(u8, "prepared");
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{ .deadline = platform_time.monotonicNs() +| 5 * std.time.ns_per_s };
    const context: operation.RequestContext = .{ .deadline_ns = fixture.deadline };
    const input: publication.InitialCreatePrepareRequest = .{ .namespace_id = 3, .logical_name = "child", .candidate = .{ .name = "", .table_id = 0 } };
    const result = try prepareInitial(&fixture, a, context, input);
    defer a.free(result);
    try std.testing.expectEqualStrings("prepared", result);
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    for ([_]anyerror{ error.MetadataMutationOutcomeUnknown, error.CatalogGenerationChanged, error.Forbidden }) |err| {
        fixture.calls = 0;
        fixture.failure = err;
        try std.testing.expectError(err, prepareInitial(&fixture, a, context, input));
        try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    }
    try std.testing.expectError(error.DeadlineExceeded, prepareInitial(&fixture, a, .{ .deadline_ns = 0 }, input));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
}

pub fn build(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    context: operation.RequestContext,
    identity: ?server_mod.AuthenticatedIdentity,
    target: domain.Target,
    request: tables.CreateTableRequest,
) !publication.InitialCreatePlan {
    return buildWithScratch(server, alloc, alloc, context, identity, target, request, null);
}

pub fn buildWithScratch(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    context: operation.RequestContext,
    identity: ?server_mod.AuthenticatedIdentity,
    target: domain.Target,
    request: tables.CreateTableRequest,
    expected_namespace_id: ?u64,
) !publication.InitialCreatePlan {
    return buildWithCreationCopyAndScratch(server, alloc, scratch, context, identity, target, request, &.{}, &.{}, null, expected_namespace_id);
}

pub fn buildWithGeneratedNames(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    context: operation.RequestContext,
    identity: ?server_mod.AuthenticatedIdentity,
    target: domain.Target,
    request: tables.CreateTableRequest,
    generated_constraint_names: []const []const u8,
) !publication.InitialCreatePlan {
    return buildWithGeneratedNamesAndScratch(server, alloc, alloc, context, identity, target, request, generated_constraint_names);
}

/// Durable plan values use alloc; validation and projections use reclaiming scratch.
pub fn buildWithGeneratedNamesAndScratch(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    context: operation.RequestContext,
    identity: ?server_mod.AuthenticatedIdentity,
    target: domain.Target,
    request: tables.CreateTableRequest,
    generated_constraint_names: []const []const u8,
) !publication.InitialCreatePlan {
    return buildWithColumnSequencesAndScratch(server, alloc, scratch, context, identity, target, request, generated_constraint_names, &.{});
}

pub fn buildWithColumnSequencesAndScratch(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    context: operation.RequestContext,
    identity: ?server_mod.AuthenticatedIdentity,
    target: domain.Target,
    request: tables.CreateTableRequest,
    generated_constraint_names: []const []const u8,
    column_sequences: []const @import("antfly_local_sources").system_catalog_column_sequences.Creation,
) !publication.InitialCreatePlan {
    return buildWithCreationCopyAndScratch(server, alloc, scratch, context, identity, target, request, generated_constraint_names, column_sequences, null, null);
}

pub fn buildWithCreationCopyAndScratch(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    context: operation.RequestContext,
    identity: ?server_mod.AuthenticatedIdentity,
    target: domain.Target,
    request: tables.CreateTableRequest,
    generated_constraint_names: []const []const u8,
    column_sequences: []const @import("antfly_local_sources").system_catalog_column_sequences.Creation,
    creation_copy: ?@import("../metadata/initial_creation_copy.zig").Input,
    expected_namespace_id: ?u64,
) !publication.InitialCreatePlan {
    return buildWithPartitionAndScratch(server, alloc, scratch, context, identity, target, request, generated_constraint_names, column_sequences, creation_copy, expected_namespace_id, null, null);
}

pub fn buildWithPartitionAndScratch(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    context: operation.RequestContext,
    identity: ?server_mod.AuthenticatedIdentity,
    target: domain.Target,
    request: tables.CreateTableRequest,
    generated_constraint_names: []const []const u8,
    column_sequences: []const @import("antfly_local_sources").system_catalog_column_sequences.Creation,
    creation_copy: ?@import("../metadata/initial_creation_copy.zig").Input,
    expected_namespace_id: ?u64,
    partition_by: ?@import("antfly_local_sources").system_catalog_table_partitions.Create,
    partition_of: ?@import("../metadata/initial_partition.zig").Request,
) !publication.InitialCreatePlan {
    try context.ensureActive();
    const logical_child = try target.resourceNameAlloc(alloc);
    defer alloc.free(logical_child);
    if (!try server_mod.tablePermissionCurrentlyAllowed(identity, logical_child, .admin)) return error.Forbidden;
    if (request.tablespace_name) |tablespace| {
        if (identity) |authenticated| {
            if (!server_mod.permissionsAllow(authenticated.permissions, .tablespace, tablespace, .read)) return error.Forbidden;
        }
    }
    var trusted = context;
    trusted.setting_admin = true;
    trusted.fk_generation_publication_authority = true;
    const namespace_id = try server.catalogNamespaceId(alloc, trusted, target);
    if (expected_namespace_id) |expected| if (namespace_id != expected) return error.CatalogGenerationChanged;
    var candidate = tables.deriveTableRecord("", request);
    candidate.table_id = 0;
    const prepare_bytes = try prepareInitial(server.source, alloc, trusted, .{
        .namespace_id = namespace_id,
        .logical_name = target.table,
        .tablespace_name = request.tablespace_name,
        .min_ranges_explicit = request.num_shards != null,
        .candidate = candidate,
        .generated_constraint_names = generated_constraint_names,
        .creation_copy = creation_copy,
        .partition_by = partition_by,
        .partition_of = partition_of,
        .column_sequences = column_sequences,
    });
    const prepared = try record_reader.parseFromSliceLeaky(publication.InitialCreatePrepare, alloc, prepare_bytes, .{ .allocate = .alloc_always });
    try context.checkMetadataIncarnation(prepared.metadata_incarnation);
    var child = prepared.child;
    if (prepared.partition_birth == null) child.schema_json = try @import("../metadata/relation_create.zig").bindReservedSelf(alloc, child.schema_json, target.table, child.name);
    const routing_derived = try publication.deriveInitialTransitions(alloc, child.table_id, child.name, child.schema_json);
    if (routing_derived.len == 0 and partition_by == null and prepared.partition_birth == null) return error.InvalidGenerationPublication;
    var snapshot = if (routing_derived.len != 0) try settledParentSnapshot(server, context, child.name, routing_derived) else null;
    defer if (snapshot) |*settled| server.source.freeAdminSnapshot(settled);
    if (snapshot) |settled| try context.checkMetadataIncarnation(settled.status.metadata_incarnation);
    // Only FK parents need shape reconciliation. Partition birth already
    // captured its exact parent and owner cover in the reservation cut.
    var witness = if (snapshot) |settled| try @import("relational_witness_ddl.zig").prepare(scratch, settled.tables, child.name, child.schema_json, "") else null;
    defer if (witness) |*owned| owned.deinit();
    if (witness) |owned| child.schema_json = try alloc.dupe(u8, owned.schema_json);
    const derived = if (witness != null) try publication.deriveInitialTransitions(alloc, child.table_id, child.name, child.schema_json) else routing_derived;
    const support_pending = if (witness) |owned| owned.parents.len != 0 else false;
    var id: publication.Id = undefined;
    const io = server.restore_job_store.io orelse return error.AsyncRestoreUnavailable;
    while (true) {
        try io.randomSecure(&id);
        if (std.mem.readInt(u64, id[0..8], .little) != 0 and std.mem.readInt(u64, id[8..16], .little) != 0) break;
    }
    var self_transitions: []const publication.Transition = &.{};
    var parents: std.ArrayList(publication.Parent) = .empty;
    var groups: existing.ParentGroups = .{ .entries = derived };
    var by_name = try existing.parentsByName(scratch, if (snapshot) |settled| settled.tables else &.{}, derived);
    defer by_name.deinit(scratch);
    _ = by_name.remove(child.name);
    var work = std.heap.ArenaAllocator.init(scratch);
    defer work.deinit();
    const temporary = work.allocator();
    var index: existing.RangeIndex = .{};
    try existing.authorizeParents(server, temporary, context, identity, &by_name, &index);
    if (snapshot) |settled| try index.collect(temporary, settled.ranges);
    var support: std.AutoHashMapUnmanaged(u64, *const records.TableRecord) = .empty;
    if (witness) |owned| for (owned.parents) |*parent| try support.put(temporary, parent.before.table_id, &parent.after);
    while (groups.next()) |group| {
        const name = group[0].parent_table_name;
        if (std.mem.eql(u8, name, child.name)) {
            try @import("antfly_local_sources").schema_relational_foreign_key_target.validate(scratch, child.schema_json, child.name, child.schema_json);
            self_transitions = try existing.ParentGroups.transitions(alloc, group);
            continue;
        }
        const parent_table = (by_name.get(name).? orelse return error.ForeignKeyParentTableNotFound).*;
        if (parent_table.table_id == prepared.child.table_id or parent_table.storage_migration != null or
            parent_table.relational_retirement_json.len != 0 or parent_table.restore_backup_id.len != 0)
            return error.TableTransitionActive;
        const ranges = try index.clone(alloc, parent_table.table_id);
        const support_after = if (support.get(parent_table.table_id)) |after| try existing.ownedTableForPlan(alloc, after.*) else null;
        try parents.append(alloc, .{
            .table = try existing.ownedTableForPlan(alloc, parent_table),
            .ranges = ranges,
            .fences = if (support_pending) &.{} else try existing.ownerFences(server, alloc, context, id, parent_table, ranges, .child_generation_parent),
            .transitions = try existing.ParentGroups.transitions(alloc, group),
            .support_before = if (support_after != null) try existing.ownedTableForPlan(alloc, parent_table) else null,
            .support_after = support_after,
        });
    }
    stable_sort.sort(publication.Parent, parents.items, {}, publication.Parent.lessByTableId);
    const plan: publication.InitialCreatePlan = .{
        .command_fence = if (context.sql_command_fence) |fence| fence.* else null,
        .partition_parent = partition_by != null,
        .partition_birth = prepared.partition_birth,
        .sql_owner = try @import("sql/recovery/authorization_recovery.zig").creator(server, identity),
        .historical_reference_coverage = try publication.schemaHasUnvalidatedForeignKeys(alloc, child.schema_json),
        .id = id,
        .catalog_coverage = .checks_v1,
        // A generated name was reserved against this catalog's namespace.
        // Bind the handoff even when the gateway had no incoming fence.
        .expected_incarnation = context.expectedMetadataIncarnation() orelse if (partition_by != null or partition_of != null or prepared.constraint_name_admission != null) prepared.metadata_incarnation else null,
        .retirement_scope = retirementScopeForDeployment(server.cfg.deployment_mode),
        .column_sequences = column_sequences,
        .creation_copy = creation_copy,
        .copy_effects = prepared.copy_effects,
        .counter_effects = prepared.counter_effects,
        .catalog_id = prepared.catalog_id,
        .expected_catalog_revision = prepared.expected_catalog_revision,
        .tablespace_id = prepared.tablespace_id,
        .min_ranges_explicit = prepared.min_ranges_explicit,
        .child = child,
        .child_ranges = prepared.child_ranges,
        .parents = try parents.toOwnedSlice(alloc),
        .support_pending = support_pending,
        .support_schema_format = if (support_pending) .lineage_v1 else .legacy,
        .self_transitions = self_transitions,
        .logical_name = try alloc.dupe(u8, target.table),
        .namespace_id = namespace_id,
    };
    var named_plan = plan;
    named_plan.track_native_lifetime = plan.needsNativeLifetime();
    named_plan.constraint_name_admission = prepared.constraint_name_admission;
    try named_plan.validate(scratch);
    return named_plan;
}

/// Seal a durable support reservation only after every touched parent has
/// finalized its schema migration. The owner fences are collected from that
/// post-support cut, never guessed from the pre-install descriptors.
pub fn sealSupport(
    server: *server_mod.ApiHttpServer,
    alloc: std.mem.Allocator,
    context: operation.RequestContext,
    child_table_id: u64,
) !publication.InitialCreatePlan {
    const status_bytes = try server.source.systemCatalog(alloc, context, .{ .fk_initial_create_status = child_table_id });
    const status = try record_reader.parseFromSliceLeaky(publication.InitialPublication, alloc, status_bytes, .{ .allocate = .alloc_always });
    if (status.phase != .preparing_support or !status.plan.support_pending) return error.GenerationPublicationChanged;
    var snapshot = (try server.source.linearizableSnapshot(context)) orelse return error.MetadataCapabilityUnavailable;
    defer server.source.freeAdminSnapshot(&snapshot);
    try context.checkMetadataIncarnation(snapshot.status.metadata_incarnation);
    const parents = try alloc.alloc(publication.Parent, status.plan.parents.len);
    var work = std.heap.ArenaAllocator.init(alloc);
    defer work.deinit();
    const temporary = work.allocator();
    var index: existing.RangeIndex = .{};
    var current_by_id: std.AutoHashMapUnmanaged(u64, *const records.TableRecord) = .empty;
    for (status.plan.parents) |pending| try index.want(temporary, pending.table.table_id);
    for (snapshot.tables) |*table| if (index.selected.contains(table.table_id)) {
        try current_by_id.put(temporary, table.table_id, table);
    };
    try index.collect(temporary, snapshot.ranges);
    for (status.plan.parents, parents) |pending, *parent| {
        const current = (current_by_id.get(pending.table.table_id) orelse return error.GenerationPublicationChanged).*;
        if (current.read_schema_json.len != 0) return error.ForeignKeyParentSchemaPending;
        if (pending.support_after) |after| {
            if (!std.mem.eql(u8, current.schema_json, after.schema_json)) return error.GenerationPublicationChanged;
        } else if (!std.mem.eql(u8, current.schema_json, pending.table.schema_json)) {
            return error.GenerationPublicationChanged;
        }
        const ranges = try index.clone(alloc, current.table_id);
        parent.* = .{
            .table = try existing.ownedTableForPlan(alloc, current),
            .ranges = ranges,
            .fences = try existing.ownerFences(server, alloc, context, status.plan.id, current, ranges, .child_generation_parent),
            .transitions = pending.transitions,
            .support_before = pending.support_before,
            .support_after = pending.support_after,
        };
    }
    var sealed = status.plan;
    sealed.support_pending = false;
    sealed.parents = parents;
    try sealed.validate(alloc);
    return sealed;
}

test "initial FK plan waits for all external parent schema migrations" {
    const parents = [_]records.TableRecord{
        .{ .table_id = 11, .name = "parent_a", .schema_json = "{\"version\":2}", .read_schema_json = "{\"version\":1}" },
        .{ .table_id = 12, .name = "parent_b", .schema_json = "{\"version\":3}" },
    };
    const derived = [_]publication.DerivedTransition{
        .{ .parent_table_name = "parent_a", .transition = undefined },
        .{ .parent_table_name = "parent_b", .transition = undefined },
        .{ .parent_table_name = "child", .transition = undefined },
    };
    try std.testing.expect(!try parentsSettled(std.testing.allocator, &parents, "child", &derived));
    var finalized = parents;
    finalized[0].read_schema_json = "";
    try std.testing.expect(try parentsSettled(std.testing.allocator, &finalized, "child", &derived));
    finalized[1].name = "renamed";
    try std.testing.expectError(error.ForeignKeyParentTableNotFound, parentsSettled(std.testing.allocator, &finalized, "child", &derived));
}
