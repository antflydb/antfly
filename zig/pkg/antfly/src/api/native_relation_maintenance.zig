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

//! A fixed native metadata maintenance operation, never a SQL row capability.
const std = @import("std");
const local = @import("antfly_local_sources");
const operation = local.api_operation;
const tables = @import("../metadata/table_manager.zig");
const retirement = @import("../metadata/relational_retirement.zig");
pub const Request = @import("../metadata/sql/relation_lifecycle/boots.zig").MaintenanceRequest;
pub const Result = enum { enforced, pending, invalid };
pub const Replacement = @import("relational_retirement_worker.zig").Replacement;

/// Validate the admission against the live physical generation catalog before
/// writing the first fence. A job ID commits to the complete generation set
/// and target schema. The selected subset must also be the exact delta.
pub fn requireSelectedGenerations(alloc: std.mem.Allocator, catalog: local.storage_db_relational_integrity_catalog.Catalog, job: retirement.Job) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const schema = try local.schema_mod.parseValidatedTableSchema(a, job.target_schema_json);
    const target = try local.schema_mod.deriveRuntimeTableSchema(a, schema);
    const target_bytes = try local.storage_schema.serializeSchema(a, target);
    if (target.version != (std.math.add(u32, catalog.schema_version, 1) catch return error.InvalidConstraintRetirement) or
        !std.mem.eql(u8, &job.target_schema_digest, &retirement.digest(target_bytes))) return error.InvalidConstraintRetirement;
    const definitions = try local.schema_relational_declarations.definitionFingerprints(a, schema, target);
    // A whole-table drop must drain every live claim. The private port can
    // retire UNIQUE generations only, never an outgoing FK on another owner.
    if (job.drop and definitions.len != 0) return error.InvalidConstraintRetirement;
    const selected = try @import("relational_retirement_worker.zig").selectedGenerations(a, catalog, definitions, true);
    if (!std.mem.eql(u8, std.mem.sliceAsBytes(selected), std.mem.sliceAsBytes(job.generations))) return error.InvalidConstraintRetirement;
}

/// A borrowed scheduling cut, never authority to operate on its own. The
/// receiver must rejoin the exact committed job and physical owner. Native
/// tables are single-owner. Never enlist a peer through a row-capable port.
pub const Retirement = struct {
    table: tables.TableRecord,
    owner: tables.RangeRecord,

    pub fn validate(self: *const Retirement) !void {
        const descriptor = self.table.sql_persistence orelse return error.InvalidSqlRelationPersistence;
        try descriptor.validate();
        if (descriptor.kind == .permanent or self.table.table_id == 0 or self.table.name.len == 0 or
            self.table.relational_retirement_json.len == 0) return error.InvalidConstraintRetirement;
        if (self.table.table_id != self.owner.table_id or self.owner.group_id == 0 or self.owner.range_id == 0 or
            self.owner.start_key.len != 0 or (self.owner.end_key != null and self.owner.end_key.?.len != 0) or
            self.table.restore_backup_id.len != 0 or self.owner.restore_backup_id.len != 0) return error.TopologyChanged;
    }

    pub fn parseJob(self: *const Retirement, a: std.mem.Allocator) !std.json.Parsed(retirement.Job) {
        try self.validate();
        var parsed = try retirement.parse(a, self.table.relational_retirement_json);
        errdefer parsed.deinit();
        const job = parsed.value;
        if (!std.mem.eql(u8, &job.id, &retirement.jobIdentity(job.generation_set, job.target_schema_digest))) return error.InvalidConstraintRetirement;
        if (job.drop) {
            // A TEMP table is removed by its owner/namespace lifecycle. Only
            // UNLOGGED tables can use the explicit whole-table drop barrier.
            if (self.table.sql_persistence.?.kind != .unlogged or job.phase == .published) return error.InvalidConstraintRetirement;
            if (job.phase == .fencing and !try @import("relational_retirement_worker.zig").retainedSchemaEqual(a, self.table.schema_json, job.target_schema_json))
                return error.InvalidConstraintRetirement;
        }
        if (job.owners.len != 1 or job.owners[0].group_id != self.owner.group_id or job.owners[0].range_id != self.owner.range_id or
            !std.mem.eql(u8, job.owners[0].start, self.owner.start_key) or
            !std.mem.eql(u8, job.owners[0].end, self.owner.end_key orelse "")) return error.TopologyChanged;
        if (job.phase == .published) {
            if (!std.mem.eql(u8, self.table.schema_json, job.target_schema_json)) return error.ConstraintRetirementChanged;
        } else if (!std.mem.eql(u8, &job.source_schema_digest, &retirement.digest(self.table.schema_json))) return error.ConstraintRetirementChanged;
        return parsed;
    }

    pub fn requireCurrent(self: *const Retirement, current: @import("../metadata/api.zig").CatalogRoutingSnapshot) !void {
        if (current.tables.len != 1 or !tables.tableDefinitionsEqual(self.table, current.tables[0])) return error.ConstraintRetirementChanged;
        if (current.ranges.len != 1 or !tables.rangeRecordsEqual(self.owner, current.ranges[0])) return error.TopologyChanged;
    }
};

pub fn requestFor(table: local.common_topology_records.TableRecord, range: local.common_topology_records.RangeRecord) !Request {
    var request: Request = .{ .owner_group_id = range.group_id, .namespace = .{ .table_id = table.table_id, .shard_id = @import("../metadata/table_manager.zig").rangeDocIdentityShardId(range), .range_id = @import("../metadata/table_manager.zig").rangeDocIdentityRangeId(range) }, .descriptor = table.sql_persistence orelse return error.InvalidSqlRelationPersistence, .schema_digest = undefined, .indexes_digest = undefined };
    std.crypto.hash.Blake3.hash(table.schema_json, &request.schema_digest, .{});
    std.crypto.hash.Blake3.hash(table.indexes_json, &request.indexes_digest, .{});
    try request.validate();
    if (range.table_id != table.table_id) return error.IdentityNamespaceMismatch;
    return request;
}
pub fn requireAuthority(context: operation.RequestContext) !void {
    try context.ensureActive();
    if (!context.setting_admin or !context.schema_validation_authority or !context.fk_generation_publication_authority or context.sql_relation_owner != null or context.sql_relation_owner_minter != null) return error.Forbidden;
}
pub const Port = struct {
    ptr: *anyopaque,
    execute_fn: @FieldType(VTable, "execute_fn"),
    retire_fn: ?@FieldType(VTable, "retire_fn") = null,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    const VTable = struct {
        execute_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8, Request, operation.RequestContext) anyerror!Result,
        retire_fn: *const fn (*anyopaque, std.mem.Allocator, *const Retirement, operation.RequestContext) anyerror!?Replacement,
    };
    const BoundaryAbi = local.runtime_callback_abi.Boundary(VTable);
    pub fn execute(self: Port, a: std.mem.Allocator, table: []const u8, request: Request, context: operation.RequestContext) !Result {
        try requireAuthority(context);
        try request.validate();
        return BoundaryAbi.call("execute_fn", self.boundary_dispatch, self.execute_fn, .{ self.ptr, a, table, request, context });
    }
    pub fn retire(self: Port, a: std.mem.Allocator, request: *const Retirement, context: operation.RequestContext) !?Replacement {
        try requireAuthority(context);
        try request.validate();
        const callback = self.retire_fn orelse return error.ConstraintActivationUnavailable;
        return BoundaryAbi.call("retire_fn", self.boundary_dispatch, callback, .{ self.ptr, a, request, context });
    }
};
