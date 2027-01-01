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

//! Immutable relation definitions and annotations on the shared native journal.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const domain = local.system_catalog_domain;
const calls = @import("server_call.zig");
const catalog = @import("catalog_mutations.zig");
const contract = @import("../metadata/storage/raft_apply_contract.zig");
const tables = @import("../metadata/table_manager.zig");
const A = std.mem.Allocator;

/// Only the retirement reservation is journaled. The caller cannot supply
/// a replacement record or pre-advance the job. The owning worker publishes
/// the new schema only after retiring the exact physical generations.
pub const IndexRetirement = struct {
    guard: domain.RelationMutationGuard,
    expected: [32]u8,
    job_json: []const u8,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        switch (self.guard.owner.kind) {
            .table, .index, .constraint_index => {},
            else => return error.InvalidCatalogMutation,
        }
        if (self.guard.hasDefinitionIntent() or std.mem.allEqual(u8, &self.expected, 0) or
            self.job_json.len == 0 or self.job_json.len > 2 * 1024 * 1024) return error.InvalidCatalogMutation;
    }

    pub fn reserve(self: @This(), a: A, current: tables.TableRecord) !tables.TableRecord {
        try self.validate();
        if (current.table_id != self.guard.owner.table_id or !std.mem.eql(u8, &self.expected, &try tableDigest(current)) or
            current.read_schema_json.len != 0 or current.relational_retirement_json.len != 0 or current.restore_backup_id.len != 0)
            return error.CatalogGenerationChanged;
        const lifecycle = @import("../metadata/relational_retirement.zig");
        var job = lifecycle.parse(a, self.job_json) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCatalogMutation;
        defer job.deinit();
        if (job.value.drop or job.value.phase != .fencing or job.value.retry_generation != 0 or job.value.verified_owners != 0 or job.value.failure.len != 0 or
            !std.mem.eql(u8, &job.value.source_schema_digest, &lifecycle.digest(current.schema_json))) return error.InvalidCatalogMutation;
        const version = @import("../api/tables.zig").schemaVersionAlloc(a, job.value.target_schema_json) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCatalogMutation;
        if (version != std.math.add(u32, self.guard.owner.schema_version, 1) catch return error.InvalidCatalogMutation)
            return error.InvalidCatalogMutation;
        // This reservation owns UNIQUE removals only. An FK change must
        // coordinate the affected parents through FK publication.
        const same_fk = @import("../api/tables.zig").foreignKeyDefinitionsUnchanged(a, current.schema_json, job.value.target_schema_json) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCatalogMutation;
        if (!same_fk) return error.InvalidCatalogMutation;
        const target_digest = @import("../metadata/restore_staging.zig").runtimeSchemaDigestForTable(a, job.value.target_schema_json) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCatalogMutation;
        if (!std.mem.eql(u8, &job.value.target_schema_digest, &target_digest) or
            !std.mem.eql(u8, &job.value.id, &lifecycle.jobIdentity(job.value.generation_set, target_digest)) or
            !try @import("../api/relational_retirement_worker.zig").retainedSchemaEqual(a, current.schema_json, job.value.target_schema_json))
            return error.InvalidCatalogMutation;
        var next = current;
        next.relational_retirement_json = self.job_json;
        return next;
    }
};

pub const Intent = union(enum) {
    sql_index_retirement: IndexRetirement,
    schema: calls.RelationSchemaMutation,
    /// Private SQL attachment intent; native publication validates routine refs.
    trigger: calls.RelationTriggerMutation,
    description: calls.RelationDescriptionMutation,
    pub fn guard(self: @This()) domain.RelationMutationGuard {
        return switch (self) {
            inline else => |value| value.guard,
        };
    }
    pub fn action(self: @This()) domain.Action {
        return if (self == .description) .comment else .alter;
    }
    pub fn digest(self: @This()) ![32]u8 {
        return catalog.canonicalDigest("antfly:sql-relation-intent:v1", self);
    }
    pub fn validate(self: @This()) !void {
        switch (self) {
            inline else => |value| try value.validate(),
        }
    }
};
pub const Prepared = struct {
    pub const Definition = struct {
        guard: domain.RelationMutationGuard,
        expected: [32]u8,
        table: tables.TableRecord,
        policy_pair: ?local.system_catalog_policies.SchemaPair = null,
        pub fn jsonStringify(self: @This(), writer: anytype) !void {
            try writer.beginObject();
            inline for (@typeInfo(@This()).@"struct".field_names) |field| {
                if (!(comptime std.mem.eql(u8, field, "policy_pair")) or self.policy_pair != null) {
                    try writer.objectField(field);
                    try writer.write(@field(self, field));
                }
            }
            try writer.endObject();
        }
    };
    intent_digest: [32]u8,
    change: union(enum) {
        definition: Definition,
        sql_index_retirement: IndexRetirement,
        description: struct { guard: domain.RelationMutationGuard, expected: [32]u8, value: []const u8 },
        column: contract.ColumnDescriptionCommand,
        object: contract.ObjectDescriptionCommand,
    },
    pub fn guard(self: @This()) domain.RelationMutationGuard {
        return switch (self.change) {
            .object => |value| value.request.guard,
            inline else => |value| value.guard,
        };
    }
    pub fn action(self: @This()) domain.Action {
        return if (self.change == .definition or self.change == .sql_index_retirement) .alter else .comment;
    }
    pub fn matches(self: @This(), intent: Intent) !bool {
        if (!std.mem.eql(u8, &self.intent_digest, &try intent.digest()) or
            !std.mem.eql(u8, &try catalog.canonicalDigest("antfly:sql-relation-guard:v1", self.guard()), &try catalog.canonicalDigest("antfly:sql-relation-guard:v1", intent.guard()))) return false;
        if (intent == .schema or intent == .trigger) return self.change == .definition;
        if (intent == .sql_index_retirement) {
            if (self.change != .sql_index_retirement) return false;
            const requested = intent.sql_index_retirement;
            const actual = self.change.sql_index_retirement;
            return std.mem.eql(u8, &requested.expected, &actual.expected) and std.mem.eql(u8, requested.job_json, actual.job_json);
        }
        const request = intent.description;
        if (request.object) |key| return self.change == .object and self.change.object.request.key.eql(key) and std.mem.eql(u8, self.change.object.description orelse "", request.description);
        if (request.column) |name| return self.change == .column and std.mem.eql(u8, self.change.column.column.name, name) and std.mem.eql(u8, self.change.column.column.value orelse "", request.description);
        return self.change == .description and std.mem.eql(u8, self.change.description.value, request.description);
    }
    pub fn validate(self: @This()) !void {
        try self.guard().validate();
        if (std.mem.allEqual(u8, &self.intent_digest, 0)) return error.InvalidCatalogMutation;
        switch (self.change) {
            .sql_index_retirement => |value| {
                try value.validate();
                const intent: Intent = .{ .sql_index_retirement = value };
                if (!std.mem.eql(u8, &self.intent_digest, &try intent.digest())) return error.InvalidCatalogMutation;
            },
            .definition => |value| {
                switch (value.guard.owner.kind) {
                    .table, .index, .constraint_index => {},
                    else => return error.InvalidCatalogMutation,
                }
                if (value.table.table_id != value.guard.owner.table_id or std.mem.allEqual(u8, &value.expected, 0)) return error.InvalidCatalogMutation;
                if (value.policy_pair) |pair| {
                    if (value.table.sql_persistence != null or !std.mem.eql(u8, value.table.schema_json, pair.after_schema_json) or
                        !std.mem.eql(u8, value.table.read_schema_json, pair.before_schema_json) or pair.before_policy_generation == 0 or pair.before_catalog_epoch == 0)
                        return error.InvalidCatalogMutation;
                }
            },
            .description => |value| {
                try (calls.RelationDescriptionMutation{ .guard = value.guard, .description = value.value }).validate();
                if (std.mem.allEqual(u8, &value.expected, 0)) return error.InvalidCatalogMutation;
            },
            inline else => |value| try value.validate(),
        }
    }
};
pub fn mutation(guard: domain.RelationMutationGuard, action: domain.Action) domain.Mutation {
    return .{ .kind = .table, .action = action, .database = guard.target.database, .namespace = guard.target.namespace, .name = guard.logical_table, .table_id = guard.owner.table_id };
}
pub fn tableDigest(table: tables.TableRecord) ![32]u8 {
    return catalog.canonicalDigest("antfly:sql-relation-predecessor:v1", table);
}
pub fn prepare(a: A, store: anytype, group: u64, input: catalog.Preparation) ![]u8 {
    const intent = input.relation orelse return error.InvalidCatalogMutation;
    try intent.validate();
    if (input.view != null) return error.InvalidCatalogMutation;
    const guard = intent.guard();
    const label = mutation(guard, intent.action());
    if (!try catalog.matchesIntent(a, label, input.request.mutation)) return error.InvalidCatalogMutation;
    var region: std.heap.ArenaAllocator = .init(a);
    defer region.deinit();
    const scratch = region.allocator();
    const prepared: Prepared = .{ .intent_digest = try intent.digest(), .change = change: {
        if (intent == .description) {
            const description = intent.description;
            if (description.object) |key| {
                const read: domain.ObjectAnnotationRead = .{ .guard = guard, .key = key };
                const bytes = try store.getSqlObjectAnnotation(scratch, group, read);
                const observed = try record_reader.parseFromSliceLeaky(domain.object_annotation_store.Snapshot, scratch, bytes, .{});
                break :change .{ .object = .{ .request = read, .expected = .{ .epoch = observed.epoch, .object_id = observed.object.id }, .description = description.description } };
            }
            if (description.column) |name| {
                var observed = try store.getSqlColumnIdentities(scratch, group, guard);
                defer observed.deinit();
                const id = for (observed.value.columns) |column| {
                    if (std.mem.eql(u8, column.name, name)) break column.id;
                } else return error.UndefinedColumn;
                break :change .{ .column = .{ .guard = guard, .column = .{ .name = name, .value = description.description }, .column_id = id, .epoch = observed.value.epoch } };
            }
        }
        const before = (try store.getTable(scratch, group, guard.owner.table_id)) orelse return error.CatalogGenerationChanged;
        if (try @import("../api/tables.zig").schemaVersion(before.schema_json) != guard.owner.schema_version) return error.CatalogGenerationChanged;
        if (intent == .description) break :change .{ .description = .{ .guard = guard, .expected = try tableDigest(before), .value = intent.description.description } };
        if (intent == .sql_index_retirement) {
            if (input.command_fence == null) return error.InvalidCatalogMutation;
            _ = try intent.sql_index_retirement.reserve(scratch, before);
            break :change .{ .sql_index_retirement = intent.sql_index_retirement };
        }
        var after = if (intent == .trigger)
            try @import("../metadata/trigger_ddl.zig").prepare(scratch, store, group, intent.trigger, before)
        else
            try @import("../api/tables.zig").applySqlSchemaMutationRecord(scratch, &before, intent.schema.schema_json);
        const names = local.system_catalog_relation_names.native_indexes;
        if (after.sql_native_indexes_json.len != 0) after.sql_native_indexes_json = try names.prune(scratch, after.sql_native_indexes_json, after.indexes_json);
        try @import("../api/indexes.zig").validateArtifactEnrichmentsForTableIndexesJson(scratch, after.indexes_json);
        try local.inference_managed_embedder.validateEmbeddingProducerOwnershipJson(scratch, after.indexes_json);
        const policy_pair = if (intent == .trigger) try store.prepareTriggerPolicySchema(scratch, group, before, &after) else null;
        break :change .{ .definition = .{ .guard = guard, .expected = try tableDigest(before), .table = after, .policy_pair = policy_pair } };
    } };
    try prepared.validate();
    const cut = try store.systemCatalogAdmission(scratch, group, label);
    if (!std.mem.eql(u8, &cut.incarnation, &guard.incarnation)) return error.CatalogGenerationChanged;
    const command: contract.SystemCatalogCommand = .{ .expected_revision = cut.meta.revision, .mutation = label, .sql_relation = prepared, .sql_catalog_admission = .{ .request = .{ .nonce = input.nonce, .head = cut.meta.sequence_outcome_head orelse 0, .command_fence = input.command_fence }, .incarnation = cut.incarnation } };
    try catalog.validate(command);
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    errdefer a.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    return bytes;
}
