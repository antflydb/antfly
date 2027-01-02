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

//! Atomic table-topology mutations shared by the public leader path and
//! authenticated forwarding endpoint.

const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const indexes_api = @import("../api/indexes.zig");
const tables_api = @import("../api/tables.zig");
const group_ids = @import("antfly_local_sources").common_group_ids;
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const metadata_table_manager = @import("table_manager.zig");
const topology_protocol = @import("topology_protocol.zig");
const transition_commit = @import("transition_commit.zig");
const beforeTopologyIntent = @import("authority.zig").beforeTopologyIntent;

/// These reads run under the table lane before the first proposal. The same
/// errors from the apply wait or a projection check cannot authorize replay.
fn validateAdmissionCut(svc: anytype, request: operation.RequestContext, readiness: anytype) !void {
    try request.ensureActive();
    svc.ensureLinearizableReadWithContext(request) catch |err| return beforeTopologyIntent(err);
    svc.validateTableTopologyProtocolReadinessWithContext(request, readiness) catch |err| return beforeTopologyIntent(err);
}

pub fn lockTableCatalogMutation(svc: anytype, table_name: []const u8) void {
    const Service = @TypeOf(svc.*);
    if (comptime @hasDecl(Service, "lockTableCatalogMutation")) {
        svc.lockTableCatalogMutation(table_name);
    } else {
        // Keep transport test doubles and embedders source compatible. Real
        // metadata services provide the narrower per-table shared lane.
        svc.lockCatalogMutation();
    }
}

pub fn unlockTableCatalogMutation(svc: anytype, table_name: []const u8) void {
    const Service = @TypeOf(svc.*);
    if (comptime @hasDecl(Service, "unlockTableCatalogMutation")) {
        svc.unlockTableCatalogMutation(table_name);
    } else {
        svc.unlockCatalogMutation();
    }
}

pub const DropResult = topology_protocol.DropResult;

pub fn deriveRestoreDestinationRanges(
    alloc: std.mem.Allocator,
    table: metadata_table_manager.TableRecord,
    source_ranges: []const metadata_table_manager.RangeRecord,
    incarnation_generation: u64,
) ![]metadata_table_manager.RangeRecord {
    const destination = try alloc.alloc(metadata_table_manager.RangeRecord, source_ranges.len);
    var initialized: usize = 0;
    errdefer {
        for (destination[0..initialized]) |record|
            metadata_table_manager.freeRange(alloc, record);
        alloc.free(destination);
    }
    for (source_ranges, 0..) |source, index| {
        destination[index] = try metadata_table_manager.cloneRange(alloc, source);
        initialized += 1;
        // Legacy range records encode the document-identity namespace by
        // leaving these fields zero and falling back to the physical group
        // and range IDs. A restore intentionally creates fresh physical group
        // IDs, so materialize the source namespace before changing group_id.
        // Otherwise the restored DB retains the old namespace while metadata
        // silently starts expecting the new group ID, permanently fencing the
        // shard as DocIdentityNamespaceMismatch.
        destination[index].doc_identity_shard_id = metadata_table_manager.rangeDocIdentityShardId(source);
        destination[index].doc_identity_range_id = metadata_table_manager.rangeDocIdentityRangeId(source);
        destination[index].group_id = try tables_api.deriveInitialRangeGroupIdForGeneration(
            table.name,
            @intCast(index),
            @intCast(source_ranges.len),
            incarnation_generation,
        );
    }
    return destination;
}

test "restore preserves implicit source document identity across a new physical incarnation" {
    const alloc = std.testing.allocator;
    const table = metadata_table_manager.TableRecord{
        .table_id = 17,
        .name = "docs",
    };
    const source = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 7001,
        .range_id = 7002,
        .table_id = table.table_id,
        .start_key = "",
    }};
    const destination = try deriveRestoreDestinationRanges(alloc, table, &source, 9);
    defer {
        for (destination) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(destination);
    }

    try std.testing.expect(destination[0].group_id != source[0].group_id);
    try std.testing.expectEqual(source[0].group_id, destination[0].doc_identity_shard_id);
    try std.testing.expectEqual(source[0].range_id, destination[0].doc_identity_range_id);
}

/// Normalize the distributed encrypted CREATE definition before any durable
/// reservation. The returned definition owns its normalized index JSON.
pub fn prepareNativePrimaryDefinition(alloc: std.mem.Allocator, input: @import("native_primary_birth.zig").CreateRequest) !metadata_table_manager.TableRecord {
    if (input.definition.tablespace_name != null or input.definition.sql_native_indexes_json != null)
        return error.InvalidCreateTableRequest;
    const schema_json = tables_api.effectiveSchemaJson(input.definition.schema_json);
    if (input.definition.sql_persistence != null or
        try @import("fk_generation_publication.zig").schemaHasForeignKeys(alloc, schema_json))
        return error.ForeignKeyGenerationPublicationRequired;
    var table = tables_api.deriveTableRecord(input.name, input.definition);
    try @import("native_primary_birth.zig").validateTable(table);
    var parsed = try tables_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    table.indexes_json = try normalizeCreateIndexes(alloc, input.name, input.definition);
    return table;
}

fn normalizeCreateIndexes(alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) ![]u8 {
    const indexes_json = try tables_api.expandSchemaDerivedAlgebraicIndexesAlloc(
        alloc,
        table_name,
        req.indexes_json orelse tables_api.default_indexes_json,
        tables_api.effectiveSchemaJson(req.schema_json),
    );
    errdefer alloc.free(indexes_json);
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, indexes_json);
    try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, indexes_json);
    return indexes_json;
}

pub fn create(
    svc: anytype,
    alloc: std.mem.Allocator,
    request: operation.RequestContext,
    table_name: []const u8,
    req: tables_api.CreateTableRequest,
) !void {
    _ = try createWithReceipt(svc, alloc, request, table_name, req);
}

/// The ID belongs to the command verified under the table mutation lock.
/// A later name lookup can observe a subsequent incarnation.
pub fn createWithReceipt(
    svc: anytype,
    alloc: std.mem.Allocator,
    request: operation.RequestContext,
    table_name: []const u8,
    req: tables_api.CreateTableRequest,
) !topology_protocol.CreateReceipt {
    try request.ensureActive();
    // Schema-derived algebraic definitions are a public transport shape, not a
    // durable catalog shape. Normalize at the transport-neutral admission
    // boundary so embedded, HTTP-local, and forwarded callers cannot persist
    // different definitions for the same request.
    try (req.storage orelse @import("antfly_local_sources").common_table_storage.Settings{}).validateCreate(req.num_shards, if (req.replication_sources_json) |sources| !std.mem.eql(u8, sources, "[]") else false);
    try tables_api.validateObjectCreateDefinition(alloc, req);
    var normalized_req = req;
    if (try @import("fk_generation_publication.zig").schemaHasForeignKeys(alloc, tables_api.effectiveSchemaJson(req.schema_json)))
        return error.ForeignKeyGenerationPublicationRequired;
    if (req.storage) |storage| {
        if (storage.dense_embeddings == .vector_store)
            return error.VectorStoreRequiresLocalSingleShardTable;
    }
    const expanded_indexes_json = try normalizeCreateIndexes(alloc, table_name, req);
    defer alloc.free(expanded_indexes_json);
    normalized_req.indexes_json = expanded_indexes_json;

    var table = tables_api.deriveTableRecord(table_name, normalized_req);
    table.requires_statement_timeline = try metadata_table_manager.freshDocumentTimeline(alloc, table);
    table.schema_reader_requirements = try @import("antfly_local_sources").schema_mod.creationReaderRequirementsForDefinitions(
        alloc,
        table.schema_json,
        table.read_schema_json,
    );
    if (table.schema_reader_requirements != null)
        @import("table_workflow.zig").preflightTableRecordWithContext(svc, request, table) catch |err| return beforeTopologyIntent(err);

    // Decoder capability probes perform remote I/O. Complete them before
    // entering the catalog lane, then revalidate their term/membership token
    // under the lane immediately before deriving the admission snapshot.
    const protocol_readiness = svc.ensureTableTopologyProtocolReadyWithContext(
        request,
        if ((req.storage orelse @import("antfly_local_sources").common_table_storage.Settings{}).engine == .object) topology_protocol.object_table_engine_version else topology_protocol.atomic_table_topology_version,
    ) catch |err| return beforeTopologyIntent(err);
    lockTableCatalogMutation(svc, table_name);
    var catalog_locked = true;
    defer if (catalog_locked) unlockTableCatalogMutation(svc, table_name);
    const original_table_id = table.table_id;
    // Read the durable fence on the leader while holding the catalog mutation
    // lock. Its generation is both the apply precondition and the storage
    // incarnation salt, so a recreate cannot reuse paths owned by an earlier
    // drop even when post-commit cleanup is delayed or the caller crashes.
    try validateAdmissionCut(svc, request, protocol_readiness);
    if (comptime @hasDecl(@typeInfo(@TypeOf(svc)).pointer.child, "resolveTableCreateIdentity")) {
        table.table_id = svc.resolveTableCreateIdentity(table.table_id) catch |err| return beforeTopologyIntent(err);
    }
    const transition_generation = svc.captureTableCreateGeneration(alloc, table.table_id) catch |err| return beforeTopologyIntent(err);
    // Apply advances this exact generation once when it inserts the table,
    // including object tables with no ranges.
    const created_generation = std.math.add(u64, transition_generation, 1) catch return error.TableTransitionGenerationExhausted;
    var identity_bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &identity_bytes, table.table_id, .little);
    const storage_generation = if (table.table_id == original_table_id) transition_generation else std.hash.Wyhash.hash(transition_generation, &identity_bytes);
    if (table.storage.engine == .object) table.object_storage_generation = storage_generation;
    const ranges = try tables_api.deriveInitialRangesForGeneration(
        alloc,
        table,
        storage_generation,
    );
    defer {
        for (ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(ranges);
    }

    _ = transition_commit.apply(svc, request, .{
        .apply_table_topology = .{ .create = .{
            .expected_transition_generation = transition_generation,
            .table = table,
            .ranges = ranges,
        } },
    }) catch |err| {
        if (err == error.MetadataTopologyCommandTooLarge) return error.CreateTableRequestTooLarge;
        return err;
    };

    svc.verifyTableCreateProjection(alloc, table, ranges) catch |err| switch (err) {
        error.TableAlreadyExists => return err,
        else => return transition_commit.outcomeUnknown(err),
    };
    unlockTableCatalogMutation(svc, table_name);
    catalog_locked = false;
    return .{ .table_id = table.table_id, .fence = .{ .transition = created_generation } };
}

/// Atomically publishes a backup manifest as one fresh physical table
/// incarnation. Admission accepts only an absent destination or an exact retry
/// of this generation; every conflicting row is rejected before the tag-50
/// command is proposed.
pub fn restore(
    svc: anytype,
    alloc: std.mem.Allocator,
    request: operation.RequestContext,
    source_table: metadata_table_manager.TableRecord,
    ranges: []const metadata_table_manager.RangeRecord,
) !void {
    try request.ensureActive();
    // Restore creates a new physical history. An old timeline or a
    // missing marker from the backup must never authorize the new owners.
    var table = source_table;
    if (comptime @hasDecl(@import("root"), "statement_terminal_trace") and @import("root").statement_terminal_trace)
        std.log.info("statement destination direct eligible={} read_schema={} backup={} location={}", .{ table.eligibleForFreshTimeline(), table.read_schema_json.len, table.restore_backup_id.len, table.restore_location.len });
    table.statement_timeline = null;
    table.requires_statement_timeline = try metadata_table_manager.freshDocumentTimeline(alloc, table);
    try table.storage.requireServerPrimaryAvailable();
    if (table.table_id == 0 or table.name.len == 0 or
        ranges.len == 0 or ranges.len > topology_protocol.max_initial_ranges or
        ranges.len != @as(usize, table.min_ranges))
        return error.InvalidTableTopologyMutation;
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, table.indexes_json);
    try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, table.indexes_json);
    metadata_table_manager.validateCompleteKeyspaceRanges(ranges) catch
        return error.InvalidTableTopologyMutation;
    var unique_groups = std.AutoHashMapUnmanaged(u64, void).empty;
    defer unique_groups.deinit(alloc);
    try unique_groups.ensureTotalCapacity(alloc, @intCast(ranges.len));
    for (ranges) |range| {
        group_ids.requireDataGroupId(range.group_id) catch
            return error.InvalidTableTopologyMutation;
        if (range.table_id != table.table_id or unique_groups.contains(range.group_id))
            return error.InvalidTableTopologyMutation;
        unique_groups.putAssumeCapacity(range.group_id, {});
    }
    if (try @import("antfly_local_sources").system_catalog_domain.restoreTarget(alloc, table.name)) |owned_target| {
        defer owned_target.deinit(alloc);
        const target = owned_target.value;
        return @import("../system_catalog/operations.zig").restore(svc, alloc, request, target, table, ranges);
    }
    const protocol_readiness = svc.ensureTableTopologyProtocolReadyWithContext(
        request,
        topology_protocol.restoreAdmissionDecoderVersion(ranges, topology_protocol.atomic_table_topology_version),
    ) catch |err| return beforeTopologyIntent(err);
    lockTableCatalogMutation(svc, table.name);
    var catalog_locked = true;
    defer if (catalog_locked) unlockTableCatalogMutation(svc, table.name);
    try validateAdmissionCut(svc, request, protocol_readiness);
    const admission = svc.captureTableRestoreAdmission(alloc, table) catch |err| return beforeTopologyIntent(err);
    const destination_ranges = try deriveRestoreDestinationRanges(
        alloc,
        table,
        ranges,
        admission.incarnation_generation,
    );
    defer {
        for (destination_ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(destination_ranges);
    }

    // A retry after an acknowledged or ambiguous commit observes the advanced
    // fence. Re-derive the preceding incarnation and require an exact catalog
    // projection instead of appending another no-op Raft entry.
    if (admission.already_applied) {
        try svc.verifyTableCreateProjection(alloc, table, destination_ranges);
        unlockTableCatalogMutation(svc, table.name);
        catalog_locked = false;
        return;
    }

    _ = try transition_commit.apply(svc, request, .{
        .apply_table_topology = .{ .create = .{
            .expected_transition_generation = admission.expected_transition_generation,
            .table = table,
            .ranges = destination_ranges,
        } },
    });
    svc.verifyTableCreateProjection(alloc, table, destination_ranges) catch |err| switch (err) {
        error.TableAlreadyExists => return err,
        else => return transition_commit.outcomeUnknown(err),
    };
    unlockTableCatalogMutation(svc, table.name);
    catalog_locked = false;
}

pub fn drop(
    svc: anytype,
    alloc: std.mem.Allocator,
    request: operation.RequestContext,
    target: topology_protocol.DropTarget,
) !DropResult {
    const table_name = target.name;
    try request.ensureActive();
    const protocol_readiness = svc.ensureTableTopologyProtocolReadyWithContext(
        request,
        topology_protocol.atomic_table_topology_version,
    ) catch |err| return beforeTopologyIntent(err);
    lockTableCatalogMutation(svc, table_name);
    var catalog_locked = true;
    defer if (catalog_locked) unlockTableCatalogMutation(svc, table_name);
    try validateAdmissionCut(svc, request, protocol_readiness);
    var admission = svc.captureTableDropAdmission(alloc, table_name) catch |err| {
        if (err == error.TableNotFound and target.expected_table_id != null) return error.TableDropBindingChanged;
        return beforeTopologyIntent(err);
    };
    defer admission.deinit(alloc);
    target.check(admission.table_id) catch return error.TableDropBindingChanged;
    // Read a scoped reservation's revision after capturing its transition.
    // Any later replacement also fails the transition CAS at application.
    const revision = if (target.creation_fence != null and target.creation_fence.? == .catalog) blk: {
        if (comptime !@hasDecl(@typeInfo(@TypeOf(svc)).pointer.child, "projectedStore"))
            return error.TableTopologyProtocolUpgradeRequired;
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        break :blk (store.systemCatalogMeta(alloc, svc.metadata_group_id) catch |err| return beforeTopologyIntent(err)).revision;
    } else null;
    try target.checkCreation(admission.expected_transition_generation, revision);

    _ = try transition_commit.apply(svc, request, .{
        .apply_table_topology = .{ .drop = .{
            .table_id = admission.table_id,
            .expected_name = admission.expected_name,
            .expected_transition_generation = admission.expected_transition_generation,
            .range_contract = .{ .membership = admission.range_membership },
        } },
    });

    svc.verifyTableDropProjection(alloc, admission.table_id) catch |err| switch (err) {
        error.TableTransitionActive => return err,
        else => return transition_commit.outcomeUnknown(err),
    };
    unlockTableCatalogMutation(svc, table_name);
    catalog_locked = false;
    const result = DropResult{
        .table_id = admission.table_id,
        .expected_transition_generation = admission.expected_transition_generation,
        .group_ids = admission.range_group_ids,
    };
    admission.range_group_ids = &.{};
    return result;
}

test "table topology admission separates a missing read cut from a lost apply reply" {
    const Request = operation.RequestContext;
    const Backend = struct {
        const Receipt = struct { index: u64 };
        const Stage = enum { decoder, read, revalidate, generation, submitted, projection };

        stage: Stage,
        submissions: u8 = 0,
        locked: bool = false,

        pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), _: Request, required: u16) !u16 {
            try std.testing.expect(!self.locked);
            if (self.stage == .decoder) return error.MetadataSnapshotUnavailable;
            return required;
        }

        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }

        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }

        pub fn ensureLinearizableReadWithContext(self: *@This(), _: Request) !void {
            try std.testing.expect(self.locked);
            if (self.stage == .read) return error.MetadataLinearizableReadTimeout;
        }

        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: Request, _: u16) !void {
            if (self.stage == .revalidate) return error.MetadataSnapshotHeadMismatch;
        }

        pub fn captureTableCreateGeneration(self: *@This(), _: std.mem.Allocator, _: u64) !u64 {
            if (self.stage == .generation) return error.MetadataSnapshotUnavailable;
            return 1;
        }

        pub fn captureTableDropAdmission(self: *@This(), a: std.mem.Allocator, name: []const u8) !@import("table_topology_projection.zig").DropAdmission {
            if (self.stage == .generation) return error.MetadataSnapshotUnavailable;
            return .{
                .table_id = 81,
                .expected_name = try a.dupe(u8, name),
                .expected_transition_generation = 1,
                .range_membership = .{ .count = 0, .digest = @splat(0) },
                .range_group_ids = &.{},
            };
        }

        pub fn proposeTransitionCommandWithReceipt(self: *@This(), _: @import("storage/mod.zig").TransitionCommand) !Receipt {
            try std.testing.expect(self.locked);
            self.submissions += 1;
            return .{ .index = 42 };
        }

        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: Receipt, _: Request) !void {
            if (self.stage == .submitted) return error.MetadataLinearizableReadTimeout;
        }

        pub fn verifyTableCreateProjection(_: *@This(), _: std.mem.Allocator, _: metadata_table_manager.TableRecord, _: []const metadata_table_manager.RangeRecord) anyerror!void {
            return error.MetadataSnapshotUnavailable;
        }

        pub fn verifyTableDropProjection(_: *@This(), _: std.mem.Allocator, _: u64) anyerror!void {
            return error.MetadataSnapshotUnavailable;
        }
    };

    const alloc = std.testing.allocator;
    for (std.enums.values(Backend.Stage)) |stage| {
        const submitted = stage == .submitted or stage == .projection;
        const expected = if (submitted) error.MetadataMutationOutcomeUnknown else error.MetadataMutationNotApplied;
        var service = Backend{ .stage = stage };
        try std.testing.expectError(expected, createWithReceipt(&service, alloc, .{}, "docs", .{ .num_shards = 2 }));
        try std.testing.expect(!service.locked);
        try std.testing.expectEqual(@as(u8, @intFromBool(submitted)), service.submissions);
        service.submissions = 0;
        try std.testing.expectError(expected, drop(&service, alloc, .{}, .{ .name = "docs", .expected_table_id = 81 }));
        try std.testing.expect(!service.locked);
        try std.testing.expectEqual(@as(u8, @intFromBool(submitted)), service.submissions);
    }
}
