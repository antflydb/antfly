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

//! System catalog contracts. Logical names are mutable; physical table routing
//! names and IDs are immutable. No SQL, HTTP, storage engine, or control loop
//! dependencies belong here.
const std = @import("std");
const record_reader = @import("antfly-json").records;

pub const default_database_name = "default";
pub const default_namespace_name = "public";
pub const default_database_id: u64 = 1;
pub const default_namespace_id: u64 = 2;
pub const max_name_bytes = 128;
pub const max_command_bytes = 3 * 1024 * 1024;
pub const RoutineHeader = @import("routines.zig").Header;
pub const scope_retirement = @import("scope_retirement.zig");
pub const extensions = @import("extensions.zig");
pub const object_annotations = @import("object_annotations.zig");
pub const object_definitions = @import("object_definitions.zig");
pub const object_annotation_store = @import("object_annotation_store.zig");
pub const ServiceOwner = @import("../common/service_ownership.zig").Owner;
pub const RelationPersistence = @import("../common/relation_persistence.zig");
pub const PublicationMembership = struct {
    count: u32,
    digest: [32]u8,
    pub fn validate(self: @This()) !void {
        if (self.count == 0 or self.count > 4096 or std.mem.allEqual(u8, &self.digest, 0)) return error.InvalidCatalogRecord;
    }
};

pub const Kind = enum { database, namespace, tablespace, table, query_source, graph, view, sequence, routine, cast, named_type, role, extension, collation, publication, subscription };

/// One parent directory policy for admission, listing and ancestor retirement.
/// New catalog kinds must choose a scope here instead of silently escaping
/// a schema/database's complete membership capture.
pub const ParentScope = enum { global, database, namespace };
pub fn parentScope(kind: Kind) ParentScope {
    return switch (kind) {
        .database, .tablespace, .query_source, .role, .graph => .global,
        .namespace, .cast, .extension, .publication, .subscription => .database,
        .table, .view, .sequence, .routine, .named_type, .collation => .namespace,
    };
}

pub fn logicalReplicationResource(kind: Kind) bool {
    return kind == .publication or kind == .subscription;
}

pub fn namespaceRelation(kind: Kind) bool {
    return kind == .table or kind == .view or kind == .sequence;
}

/// Request-owned query preparation data, excluding topology and unrelated
/// tables. Read schema and index generations are captured together.
pub const QueryDefinition = struct {
    /// Used only for planning. The execution owner validates the active
    /// timeline against the route before admitting a statement.
    statement_timeline: ?@import("../common/topology_records.zig").TableRecord.StatementTimeline = null,
    sql_persistence: ?RelationPersistence.Descriptor = null,
    full_text_read_index: ?[]const u8 = null,
    native_service: ?ServiceOwner = null,
    storage_engine: @import("../common/table_storage.zig").Engine = .local,
    table_id: u64 = 0,
    object_storage_generation: u64 = 0,
    schema_json: []const u8,
    read_schema_json: []const u8,
    indexes_json: []const u8,
    lake_index_catalog_json: []const u8 = "",

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        if (self.statement_timeline) |timeline| return jw.write(.{
            .statement_timeline = timeline,
            .native_service = self.native_service,
            .storage_engine = self.storage_engine,
            .table_id = self.table_id,
            .object_storage_generation = self.object_storage_generation,
            .schema_json = self.schema_json,
            .read_schema_json = self.read_schema_json,
            .indexes_json = self.indexes_json,
            .lake_index_catalog_json = self.lake_index_catalog_json,
            .full_text_read_index = self.full_text_read_index,
            .sql_persistence = self.sql_persistence,
        });
        if (self.sql_persistence != null) return jw.write(.{ .native_service = self.native_service, .storage_engine = self.storage_engine, .table_id = self.table_id, .object_storage_generation = self.object_storage_generation, .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json, .lake_index_catalog_json = self.lake_index_catalog_json, .full_text_read_index = self.full_text_read_index, .sql_persistence = self.sql_persistence });
        if (self.native_service != null and self.full_text_read_index != null) return jw.write(.{ .native_service = self.native_service, .storage_engine = self.storage_engine, .table_id = self.table_id, .object_storage_generation = self.object_storage_generation, .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json, .lake_index_catalog_json = self.lake_index_catalog_json, .full_text_read_index = self.full_text_read_index });
        if (self.native_service != null) return jw.write(.{ .native_service = self.native_service, .storage_engine = self.storage_engine, .table_id = self.table_id, .object_storage_generation = self.object_storage_generation, .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json, .lake_index_catalog_json = self.lake_index_catalog_json });
        if (self.full_text_read_index) |version| {
            try jw.write(.{ .table_id = self.table_id, .storage_engine = self.storage_engine, .object_storage_generation = self.object_storage_generation, .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json, .lake_index_catalog_json = self.lake_index_catalog_json, .full_text_read_index = version });
        } else if (self.storage_engine == .object) {
            try jw.write(.{ .table_id = self.table_id, .storage_engine = self.storage_engine, .object_storage_generation = self.object_storage_generation, .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json, .lake_index_catalog_json = self.lake_index_catalog_json });
        } else if (self.lake_index_catalog_json.len != 0) {
            try jw.write(.{ .table_id = self.table_id, .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json, .lake_index_catalog_json = self.lake_index_catalog_json });
        } else {
            try jw.write(.{ .table_id = self.table_id, .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json });
        }
    }

    pub fn fromTable(table: anytype) @This() {
        const T = switch (@typeInfo(@TypeOf(table))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(table),
        };
        return .{
            .statement_timeline = if (@hasField(T, "statement_timeline")) table.statement_timeline else null,
            .sql_persistence = table.sql_persistence,
            .full_text_read_index = table.full_text_read_index,
            .storage_engine = table.storage.engine,
            .table_id = table.table_id,
            .object_storage_generation = table.object_storage_generation,
            .schema_json = table.schema_json,
            .read_schema_json = table.read_schema_json,
            .indexes_json = if (@hasField(T, "query_indexes_json")) (if (table.query_indexes_json.len != 0) table.query_indexes_json else table.indexes_json) else table.indexes_json,
            .lake_index_catalog_json = table.lake_index_catalog_json,
        };
    }
    pub fn clone(self: @This(), alloc: std.mem.Allocator) !@This() {
        const schema = try alloc.dupe(u8, self.schema_json);
        errdefer alloc.free(schema);
        const read_schema = try alloc.dupe(u8, self.read_schema_json);
        errdefer alloc.free(read_schema);
        const indexes = try alloc.dupe(u8, self.indexes_json);
        errdefer alloc.free(indexes);
        const full_text_read_index = if (self.full_text_read_index) |name| try alloc.dupe(u8, name) else null;
        errdefer if (full_text_read_index) |name| alloc.free(name);
        var copy = self;
        copy.full_text_read_index = full_text_read_index;
        copy.schema_json = schema;
        copy.read_schema_json = read_schema;
        copy.indexes_json = indexes;
        copy.lake_index_catalog_json = try alloc.dupe(u8, self.lake_index_catalog_json);
        return copy;
    }
    pub fn requireRequestAccess(self: @This(), capability: ?ServiceOwner, owner: ?RelationPersistence.Owner) !void {
        try @import("../common/service_ownership.zig").requireAccess(self.native_service, capability);
        if (self.sql_persistence) |descriptor| try descriptor.requireConnectionOwner(owner);
    }
    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        if (self.full_text_read_index) |name| alloc.free(name);
        alloc.free(self.schema_json);
        alloc.free(self.read_schema_json);
        alloc.free(self.indexes_json);
        alloc.free(self.lake_index_catalog_json);
    }
};

/// Document operations request only identity; query admission can include a
/// narrow definition captured in the same catalog read transaction.
/// Query-cut evidence, never part of an immutable schema cache. Null at the
/// containing binding means absence has not been proved.
pub const QualifiedIncomingForeignKeys = struct {
    coverage_revision: u64,
    stamp: struct { revision: u64, count: u64, active_count: u64 },

    pub fn validate(self: @This()) !void {
        if (self.coverage_revision == 0 or self.stamp.active_count > self.stamp.count or
            (self.stamp.revision == 0 and self.stamp.count != 0)) return error.InvalidCatalogRecord;
    }
};

/// Private, same-cut partition projection. A leaf's ordinary ACL remains its
/// own; parent traversal authority is granted only by the separate native route.
pub const ResolvedPartitionLeaf = struct {
    table: ResolvedTable,
    guard: RelationMutationGuard,
};
pub const ResolvedPartitionFamily = struct {
    descriptor: @import("table_partitions.zig").Descriptor,
    parent_guard: RelationMutationGuard,
    leaves: []const ResolvedPartitionLeaf,

    pub fn validate(self: @This(), parent: ResolvedTable) !void {
        try self.descriptor.validate();
        try self.parent_guard.validate();
        if (parent.table_id != self.descriptor.parent.table_id or
            self.parent_guard.owner.table_id != parent.table_id or
            self.parent_guard.owner.schema_version != self.descriptor.parent.schema_version or
            self.parent_guard.hasDefinitionIntent() or self.parent_guard.owner.kind != .table or
            !std.mem.eql(u8, self.parent_guard.logical_table, self.parent_guard.target.name) or
            self.leaves.len != self.descriptor.members.len or parent.query_definition == null or
            parent.query_definition.?.table_id != parent.table_id)
            return error.InvalidSqlBackendResponse;
        const hash = @import("../storage/db/relational/schema_change/schema_owner_contract.zig").hash;
        if (!std.mem.eql(u8, &self.parent_guard.owner.schema_digest, &hash(parent.query_definition.?.schema_json))) return error.InvalidSqlBackendResponse;
        for (self.leaves, self.descriptor.members) |leaf, member| {
            try leaf.guard.validate();
            if (leaf.table.table_id != member.relation.table_id or
                leaf.table.partition_family != null or leaf.table.query_definition == null or
                leaf.guard.owner.table_id != member.relation.table_id or
                leaf.guard.owner.schema_version != member.relation.schema_version or
                leaf.guard.hasDefinitionIntent() or leaf.guard.owner.kind != .table or
                !std.mem.eql(u8, leaf.guard.logical_table, leaf.guard.target.name) or
                leaf.table.query_definition.?.table_id != leaf.table.table_id or
                !std.mem.eql(u8, &leaf.guard.owner.schema_digest, &hash(leaf.table.query_definition.?.schema_json)) or
                !std.mem.eql(u8, leaf.guard.target.database, self.parent_guard.target.database) or
                !std.mem.eql(u8, &leaf.guard.incarnation, &self.parent_guard.incarnation))
                return error.InvalidSqlBackendResponse;
        }
    }
    fn cloneGuard(a: std.mem.Allocator, source: RelationMutationGuard) !RelationMutationGuard {
        try source.validate();
        if (source.hasDefinitionIntent()) return error.InvalidSqlBackendResponse;
        var owned = source;
        owned.target.database = try a.dupe(u8, source.target.database);
        errdefer a.free(owned.target.database);
        owned.target.namespace = try a.dupe(u8, source.target.namespace);
        errdefer a.free(owned.target.namespace);
        owned.target.name = try a.dupe(u8, source.target.name);
        errdefer a.free(owned.target.name);
        owned.logical_table = try a.dupe(u8, source.logical_table);
        return owned;
    }

    fn clone(self: @This(), a: std.mem.Allocator) anyerror!*const @This() {
        var descriptor = try self.descriptor.clone(a);
        errdefer descriptor.deinit(a);
        var parent_guard = try cloneGuard(a, self.parent_guard);
        errdefer parent_guard.deinitOwned(a);
        const leaves = try a.alloc(ResolvedPartitionLeaf, self.leaves.len);
        errdefer a.free(leaves);
        var initialized: usize = 0;
        errdefer for (leaves[0..initialized]) |leaf| {
            leaf.table.deinit(a);
            var guard = leaf.guard;
            guard.deinitOwned(a);
        };
        for (self.leaves, leaves) |source, *leaf| {
            if (source.table.partition_family != null) return error.InvalidSqlBackendResponse;
            const table = try source.table.clone(a);
            errdefer table.deinit(a);
            leaf.* = .{ .table = table, .guard = try cloneGuard(a, source.guard) };
            initialized += 1;
        }
        const owned = try a.create(@This());
        owned.* = .{ .descriptor = descriptor, .parent_guard = parent_guard, .leaves = leaves };
        return owned;
    }

    pub fn deinit(self: *const @This(), a: std.mem.Allocator) void {
        var descriptor = self.descriptor;
        descriptor.deinit(a);
        var parent = self.parent_guard;
        parent.deinitOwned(a);
        for (self.leaves) |leaf| {
            leaf.table.deinit(a);
            var guard = leaf.guard;
            guard.deinitOwned(a);
        }
        a.free(self.leaves);
    }
};

/// Serving managed relations have a separate owner and immutable policy.
pub const ManagedRelationalVersion = struct {
    policy_id: [16]u8,
    generation: u64,
    catalog_epoch: u64,
};
pub const ManagedRelationalDefinition = struct {
    version: ManagedRelationalVersion,
    schema_json: []const u8,
    protected_column: []const u8,
    reader: [16]u8,
    decryptor: ?[16]u8 = null,
    protected_columns: ?[]const []const u8 = null,
    column_decryptors: ?[]const [16]u8 = null,

    pub fn clone(self: @This(), a: std.mem.Allocator) !@This() {
        var owned = self;
        owned.schema_json = try a.dupe(u8, self.schema_json);
        errdefer a.free(owned.schema_json);
        owned.protected_column = try a.dupe(u8, self.protected_column);
        errdefer a.free(owned.protected_column);
        if (self.column_decryptors) |roles| owned.column_decryptors = try a.dupe([16]u8, roles);
        errdefer if (owned.column_decryptors) |roles| a.free(roles);
        if (self.protected_columns) |columns| {
            const copies = try a.alloc([]const u8, columns.len);
            errdefer a.free(copies);
            var copied: usize = 0;
            errdefer for (copies[0..copied]) |name| a.free(name);
            for (copies, columns) |*copy, name| {
                copy.* = try a.dupe(u8, name);
                copied += 1;
            }
            owned.protected_columns = copies;
        }
        return owned;
    }

    fn deinit(self: @This(), a: std.mem.Allocator) void {
        a.free(self.schema_json);
        a.free(self.protected_column);
        if (self.column_decryptors) |roles| a.free(roles);
        if (self.protected_columns) |columns| {
            for (columns) |name| a.free(name);
            a.free(columns);
        }
    }

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        if (self.protected_columns != null) {
            try writer.beginObject();
            inline for (@typeInfo(@This()).@"struct".field_names) |field| {
                if (!std.mem.eql(u8, field, "column_decryptors") or self.column_decryptors != null) {
                    try writer.objectField(field);
                    try writer.write(@field(self, field));
                }
            }
            return writer.endObject();
        }
        try writer.write(.{
            .version = self.version,
            .schema_json = self.schema_json,
            .protected_column = self.protected_column,
            .reader = self.reader,
            .decryptor = self.decryptor,
        });
    }
};

pub const ResolvedTable = struct {
    restored_document_version: u64 = 0,
    managed_relational: ?ManagedRelationalDefinition = null,
    partition_family: ?*const ResolvedPartitionFamily = null,
    logical_relation_id: ?u64 = null,
    sql_incoming_foreign_keys: ?QualifiedIncomingForeignKeys = null,
    sql_trigger_functions_active: bool = false,
    sql_publication_capture: bool = false,
    sql_persistence: ?RelationPersistence.Descriptor = null,
    native_service: ?ServiceOwner = null,
    table_id: u64,
    name: []const u8,
    query_definition: ?QueryDefinition = null,
    sql_access: ?@import("privileges.zig").Access = null,

    pub fn effectiveLogicalRelationId(self: @This()) u64 {
        return self.logical_relation_id orelse self.table_id;
    }
    pub fn fromTable(table: anytype) @This() {
        return .{ .sql_persistence = table.sql_persistence, .table_id = table.table_id, .name = table.name };
    }

    pub fn requireAccess(self: @This(), capability: ?ServiceOwner) !void {
        try @import("../common/service_ownership.zig").requireAccess(self.native_service, capability);
    }
    pub fn requireRequestAccess(self: @This(), capability: ?ServiceOwner, owner: ?RelationPersistence.Owner) !void {
        if (self.logical_relation_id) |id| if (id == 0 or id > std.math.maxInt(u32)) return error.InvalidSqlBackendResponse;
        try self.requireAccess(capability);
        if (self.query_definition) |definition| if (!std.meta.eql(self.sql_persistence, definition.sql_persistence)) return error.CatalogGenerationChanged;
        if (self.sql_persistence) |descriptor| try descriptor.requireConnectionOwner(owner);
    }
    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        if (self.restored_document_version != 0 or self.sql_publication_capture) {
            try jw.beginObject();
            inline for (@typeInfo(@This()).@"struct".field_names) |field| {
                if (!std.mem.eql(u8, field, "sql_publication_capture") or self.sql_publication_capture) {
                    try jw.objectField(field);
                    try jw.write(@field(self, field));
                }
            }
            return jw.endObject();
        }
        if (self.managed_relational) |definition| return jw.write(.{
            .table_id = self.table_id,
            .name = self.name,
            .sql_access = self.sql_access,
            .managed_relational = definition,
        });
        if (self.partition_family != null) return jw.write(.{ .partition_family = self.partition_family, .table_id = self.table_id, .name = self.name, .native_service = self.native_service, .query_definition = self.query_definition, .sql_access = self.sql_access, .sql_persistence = self.sql_persistence, .sql_incoming_foreign_keys = self.sql_incoming_foreign_keys, .sql_trigger_functions_active = self.sql_trigger_functions_active, .logical_relation_id = self.logical_relation_id });
        if (self.logical_relation_id != null) return jw.write(.{ .table_id = self.table_id, .name = self.name, .native_service = self.native_service, .query_definition = self.query_definition, .sql_access = self.sql_access, .sql_persistence = self.sql_persistence, .sql_incoming_foreign_keys = self.sql_incoming_foreign_keys, .sql_trigger_functions_active = self.sql_trigger_functions_active, .logical_relation_id = self.logical_relation_id });
        if (self.sql_incoming_foreign_keys != null or self.sql_trigger_functions_active) return jw.write(.{ .table_id = self.table_id, .name = self.name, .native_service = self.native_service, .query_definition = self.query_definition, .sql_access = self.sql_access, .sql_persistence = self.sql_persistence, .sql_incoming_foreign_keys = self.sql_incoming_foreign_keys, .sql_trigger_functions_active = self.sql_trigger_functions_active });
        if (self.sql_persistence != null) return jw.write(.{ .table_id = self.table_id, .name = self.name, .native_service = self.native_service, .query_definition = self.query_definition, .sql_access = self.sql_access, .sql_persistence = self.sql_persistence });
        if (self.sql_access != null) return jw.write(.{ .table_id = self.table_id, .name = self.name, .native_service = self.native_service, .query_definition = self.query_definition, .sql_access = self.sql_access });
        if (self.native_service != null) return jw.write(.{ .table_id = self.table_id, .name = self.name, .native_service = self.native_service, .query_definition = self.query_definition });
        if (self.query_definition) |definition| {
            try jw.write(.{ .table_id = self.table_id, .name = self.name, .query_definition = definition });
        } else {
            try jw.write(.{ .table_id = self.table_id, .name = self.name });
        }
    }

    pub fn clone(self: @This(), alloc: std.mem.Allocator) !@This() {
        const name = try alloc.dupe(u8, self.name);
        errdefer alloc.free(name);
        const definition = if (self.query_definition) |value| try value.clone(alloc) else null;
        errdefer if (definition) |value| value.deinit(alloc);
        const managed = if (self.managed_relational) |value| try value.clone(alloc) else null;
        errdefer if (managed) |value| value.deinit(alloc);
        const family = if (self.partition_family) |value| family: {
            try value.validate(self);
            break :family try value.clone(alloc);
        } else null;
        return .{ .managed_relational = managed, .restored_document_version = self.restored_document_version, .partition_family = family, .logical_relation_id = self.logical_relation_id, .sql_trigger_functions_active = self.sql_trigger_functions_active, .sql_publication_capture = self.sql_publication_capture, .sql_incoming_foreign_keys = self.sql_incoming_foreign_keys, .sql_persistence = self.sql_persistence, .sql_access = self.sql_access, .native_service = self.native_service, .table_id = self.table_id, .name = name, .query_definition = definition };
    }

    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        if (self.partition_family) |family| {
            family.deinit(alloc);
            alloc.destroy(@constCast(family));
        }
        if (self.managed_relational) |definition| definition.deinit(alloc);
        alloc.free(self.name);
        if (self.query_definition) |definition| definition.deinit(alloc);
    }
};

pub const PlacementPolicy = struct {
    placement_role: ?[]const u8 = null,
    desired_replica_count: ?u16 = null,
    min_ranges: ?u32 = null,

    pub fn validate(self: @This()) !void {
        if (self.placement_role) |role| {
            if (role.len == 0 or role.len > max_name_bytes) return error.InvalidTablespacePlacementPolicy;
            for (role) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.InvalidTablespacePlacementPolicy;
        }
        if (self.desired_replica_count) |count| if (count == 0 or count > 255) return error.InvalidTablespacePlacementPolicy;
        if (self.min_ranges) |count| if (count == 0 or count > 1024) return error.InvalidTablespacePlacementPolicy;
    }
};

/// PostgreSQL object identifiers have an unsigned 32-bit SQL domain. The
/// catalog's durable next_id counter reserves these independently of opaque
/// u64 physical storage identifiers; exhaustion never wraps or hashes an OID.
pub const max_relation_oid: u64 = std.math.maxInt(u32);
pub fn requireRelationOid(id: u64) !void {
    if (id == 0 or id > max_relation_oid) return error.CatalogIdExhausted;
}

/// The catalog counter owns SQL identities, independently of physical IDs.
/// A selected SQL slot already in use proves a corrupt counter; physical
/// storage identifiers in the same numeric range do not occupy that slot.
pub fn nextRelationOid(reader: anytype, first: u64) !u64 {
    try requireRelationOid(first);
    if (try reader.tableByLogicalRelationId(first) != null) return error.InvalidCatalogRecord;
    return first;
}

pub const security_labels = @import("security_labels.zig");
pub const selinux_linux = @import("selinux_linux.zig");

pub const Resource = struct {
    sql_publications: ?PublicationMembership = null,
    sql_all_publications: ?PublicationMembership = null,
    sql_security_labels: []const security_labels.Entry = &.{},
    /// Assigned bounded SQL OID, stable across same-object generation cuts.
    /// Nil preserves a mainline table without an assigned SQL identity.
    sql_relation_id: ?u64 = null,
    /// Private session namespace identity; never a public ownership hint.
    sql_temporary_owner: ?RelationPersistence.Owner = null,
    sql_owner: ?@import("privileges.zig").Principal = null,
    native_service: ?ServiceOwner = null,
    signature: ?[]const u8 = null,
    kind: Kind,
    id: u64,
    parent_id: u64 = 0,
    name: []const u8,
    /// Zero means inherit the enclosing namespace/database binding.
    tablespace_id: u64 = 0,
    /// Tables and materialized views bind an opaque physical generation.
    storage_name: []const u8 = "",
    placement_policy: PlacementPolicy = .{},
    /// Compatibility metadata only, never a filesystem path override.
    location_json: []const u8 = "null",
    source_json: []const u8 = "null",
    /// Immutable physical bindings captured atomically when a graph is created.
    /// Display names in source_json never retarget an existing graph.
    graph_tables: []const GraphTableBinding = &.{},
    graph_indexes: []const GraphIndexBinding = &.{},
    graph_revision: u64 = 1,
    description: ?[]const u8 = null,

    pub fn effectiveLogicalRelationId(self: @This()) u64 {
        return self.sql_relation_id orelse self.id;
    }
    pub fn withPhysicalRelationId(self: @This(), physical: u64) !Resource {
        if (self.kind != .table or physical == 0) return error.InvalidCatalogRecord;
        var next = self;
        next.id = physical;
        // Absence is not an implicit claim on an opaque physical identity.
        // Assigned OIDs survive same-object cuts, including numeric equality.
        next.sql_relation_id = self.sql_relation_id;
        return next;
    }
    pub fn validateLogicalRelationId(self: @This()) !void {
        if (self.sql_publications) |membership| {
            if (self.kind != .table or self.sql_relation_id == null) return error.InvalidCatalogRecord;
            try membership.validate();
        }
        if (self.sql_all_publications) |membership| {
            if (self.kind != .database) return error.InvalidCatalogRecord;
            try membership.validate();
        }
        if (self.sql_security_labels.len != 0) {
            try security_labels.validateEntries(self.sql_security_labels);
            switch (self.kind) {
                .table => if (self.sql_relation_id == null) return error.InvalidCatalogRecord,
                .namespace, .routine => {},
                else => return error.InvalidCatalogRecord,
            }
        }
        if (self.sql_relation_id) |id| if (self.kind != .table or self.id == 0 or id == 0 or id > max_relation_oid) return error.InvalidCatalogRecord;
    }
    /// Native integrity commands reflect the released resource layout,
    /// including the null service and default graph fields on a table.
    /// Keep the shorter public catalog JSON independent of that commitment.
    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        if (comptime std.mem.eql(u8, field, "sql_publications")) return self.sql_publications == null;
        if (comptime std.mem.eql(u8, field, "sql_all_publications")) return self.sql_all_publications == null;
        if (comptime std.mem.eql(u8, field, "sql_security_labels")) return self.sql_security_labels.len == 0;
        if (comptime std.mem.eql(u8, field, "sql_relation_id")) return self.sql_relation_id == null;
        if (comptime std.mem.eql(u8, field, "sql_temporary_owner")) return self.sql_temporary_owner == null;
        if (comptime std.mem.eql(u8, field, "sql_owner")) return self.sql_owner == null;
        if (comptime std.mem.eql(u8, field, "signature")) return self.signature == null;
        if (comptime std.mem.eql(u8, field, "description")) return self.description == null;
        return false;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const graph_field = comptime std.mem.eql(u8, field, "graph_tables") or std.mem.eql(u8, field, "graph_indexes") or std.mem.eql(u8, field, "graph_revision");
            const service = comptime std.mem.eql(u8, field, "native_service");
            if ((!graph_field or self.kind == .graph) and (!service or self.native_service != null) and !self.nativeJsonSkipField(field)) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

pub const GraphTableBinding = struct { label_index: u8, table_id: u64, storage_name: []const u8 };
pub const GraphIndexBinding = struct { mapping_index: u8, identity: @import("cypher").catalog.IndexIdentity };

/// Build the execution definition from authoritative catalog bindings. Older
/// unbound records require explicit recreation rather than name rebinding.
pub fn graphForExecution(a: std.mem.Allocator, resource: Resource) !@import("cypher").catalog.Graph {
    if (resource.kind != .graph) return error.InvalidCatalogRecord;
    var graph = try @import("cypher").catalog.parseDefinition(a, resource.name, resource.id, resource.graph_revision, resource.source_json);
    if (resource.graph_tables.len != graph.labels.len) return error.CatalogGenerationChanged;
    const labels = try a.dupe(@import("cypher").catalog.Label, graph.labels);
    for (resource.graph_tables, 0..) |binding, i| {
        if (binding.label_index != i or binding.table_id == 0 or binding.storage_name.len == 0) return error.InvalidCatalogRecord;
        labels[i].table = try a.dupe(u8, binding.storage_name);
        labels[i].table_id = binding.table_id;
    }
    graph.labels = labels;
    if (resource.graph_indexes.len != graph.relationships.len) return error.CatalogGenerationChanged;
    const relationships = try a.dupe(@import("cypher").catalog.Relationship, graph.relationships);
    for (resource.graph_indexes, 0..) |binding, i| {
        if (binding.mapping_index != i or binding.identity.incarnation == 0 or binding.identity.config_hash == 0) return error.InvalidCatalogRecord;
        relationships[i].identity = binding.identity;
    }
    graph.relationships = relationships;
    return graph;
}

/// Graph mappings follow immutable table IDs through logical table and scope
/// renames. Unadopted legacy tables still use their original literal target.
pub fn graphLabelTarget(state: State, binding: GraphTableBinding, fallback: @import("cypher").catalog.Label) !Target {
    const table = state.byId(.table, binding.table_id) orelse return .{ .database = fallback.database, .namespace = fallback.namespace, .table = fallback.table };
    if (!std.mem.eql(u8, table.storage_name, binding.storage_name)) return error.CatalogGenerationChanged;
    const namespace = state.byId(.namespace, table.parent_id) orelse return error.InvalidCatalogRecord;
    const database = state.byId(.database, namespace.parent_id) orelse return error.InvalidCatalogRecord;
    const target: Target = .{ .database = database.name, .namespace = namespace.name, .table = table.name };
    try target.validate();
    return target;
}

pub fn appendGraphReadDependencies(a: std.mem.Allocator, out: *std.ArrayListUnmanaged(Resource), reader: anytype, count: usize) !void {
    for (0..count) |i| {
        const graph = out.items[i];
        if (graph.kind != .graph) continue;
        for (graph.graph_tables) |binding| {
            const table = (try reader.byId(.table, binding.table_id)) orelse continue;
            if (!std.mem.eql(u8, table.storage_name, binding.storage_name)) return error.CatalogGenerationChanged;
            const namespace = (try reader.byId(.namespace, table.parent_id)) orelse return error.InvalidCatalogRecord;
            const database = (try reader.byId(.database, namespace.parent_id)) orelse return error.InvalidCatalogRecord;
            for ([_]Resource{ table, namespace, database }) |record| {
                var found = false;
                for (out.items) |prior| if (prior.kind == record.kind and prior.id == record.id) {
                    found = true;
                    break;
                };
                if (!found) try out.append(a, record);
            }
        }
    }
}

pub const default_database: Resource = .{ .kind = .database, .id = default_database_id, .name = default_database_name };
pub const default_namespace: Resource = .{ .kind = .namespace, .id = default_namespace_id, .parent_id = default_database_id, .name = default_namespace_name };

/// Public targets are objects. Internal policy keys are length-framed and
/// start with NUL, which is forbidden in legacy literal table names. They are
/// never accepted through a public string field or returned as display names.
pub const target_key_prefix = "\x00catalog:";
pub const Target = struct {
    database: []const u8 = default_database_name,
    namespace: []const u8 = default_namespace_name,
    table: []const u8,

    pub fn literal(name: []const u8) !@This() {
        const target: @This() = .{ .table = name };
        try target.validate();
        return target;
    }

    /// Internal adapters may receive a policy key; every other string is a
    /// literal name in default.public. Qualification is never guessed.
    pub fn parse(name: []const u8) !@This() {
        if (!std.mem.startsWith(u8, name, target_key_prefix)) return literal(name);
        const scope = try TableScope.fromKey(name);
        const target: @This() = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.table orelse return error.InvalidCatalogName };
        try target.validate();
        return target;
    }

    pub fn validate(self: @This()) !void {
        try validateName(self.database);
        try validateName(self.namespace);
        try validateTableName(self.table);
    }

    pub fn resourceNameAlloc(self: @This(), alloc: std.mem.Allocator) ![]u8 {
        try self.validate();
        return (TableScope{ .database = self.database, .namespace = self.namespace, .table = self.table }).keyAlloc(alloc);
    }

    pub fn displayNameAlloc(self: @This(), alloc: std.mem.Allocator) ![]u8 {
        try self.validate();
        if (self.isDefault()) return alloc.dupe(u8, self.table);
        return std.fmt.allocPrint(alloc, "{s}.{s}.{s}", .{ self.database, self.namespace, self.table });
    }

    pub fn isDefault(self: @This()) bool {
        return std.mem.eql(u8, self.database, default_database_name) and std.mem.eql(u8, self.namespace, default_namespace_name);
    }
};

/// A missing table selects the namespace; a literal "*" selects a table named
/// "*". This distinction survives policy persistence and API round trips.
pub const TableScope = struct {
    database: []const u8 = default_database_name,
    namespace: []const u8 = default_namespace_name,
    table: ?[]const u8 = null,

    pub fn keyAlloc(self: @This(), alloc: std.mem.Allocator) ![]u8 {
        try validateName(self.database);
        try validateName(self.namespace);
        if (self.table) |table| {
            try validateTableName(table);
            return std.fmt.allocPrint(alloc, target_key_prefix ++ "{d}:{s}{d}:{s}{d}:{s}", .{ self.database.len, self.database, self.namespace.len, self.namespace, table.len, table });
        }
        return std.fmt.allocPrint(alloc, target_key_prefix ++ "{d}:{s}{d}:{s}*", .{ self.database.len, self.database, self.namespace.len, self.namespace });
    }

    pub fn fromKey(key: []const u8) !@This() {
        if (!std.mem.startsWith(u8, key, target_key_prefix)) return error.InvalidCatalogName;
        var rest = key[target_key_prefix.len..];
        const database = try takeComponent(&rest);
        const namespace = try takeComponent(&rest);
        const table: ?[]const u8 = if (std.mem.eql(u8, rest, "*")) blk: {
            rest = "";
            break :blk null;
        } else try takeComponent(&rest);
        if (rest.len != 0) return error.InvalidCatalogName;
        try validateName(database);
        try validateName(namespace);
        if (table) |name| try validateTableName(name);
        return .{ .database = database, .namespace = namespace, .table = table };
    }

    fn takeComponent(rest: *[]const u8) ![]const u8 {
        const colon = std.mem.indexOfScalar(u8, rest.*, ':') orelse return error.InvalidCatalogName;
        const length = std.fmt.parseInt(usize, rest.*[0..colon], 10) catch return error.InvalidCatalogName;
        const start = colon + 1;
        if (length > rest.len - start) return error.InvalidCatalogName;
        const value = rest.*[start..][0..length];
        rest.* = rest.*[start + length ..];
        return value;
    }
};

pub const Action = enum { create, drop, rename, set_tablespace, set_definition, alter, comment };
pub const Mutation = struct {
    /// Private session namespace identity; never a public ownership hint.
    sql_temporary_owner: ?RelationPersistence.Owner = null,
    /// Trusted SQL ingress binds an immutable creator, never a display name.
    sql_owner: ?@import("privileges.zig").Principal = null,
    /// Only native service admission can set this immutable ownership binding.
    native_service: ?ServiceOwner = null,
    action: Action,
    kind: Kind,
    name: []const u8,
    database: []const u8 = default_database_name,
    namespace: []const u8 = default_namespace_name,
    new_name: ?[]const u8 = null,
    tablespace: ?[]const u8 = null,
    placement_policy: PlacementPolicy = .{},
    location_json: []const u8 = "null",
    source_json: []const u8 = "null",
    expected_graph_revision: ?u64 = null,
    /// Bound destructive SQL DDL. Zero attests absence for IF EXISTS.
    expected_resource_id: ?u64 = null,
    expected_incarnation: ?[16]u8 = null,
    expected_parent_id: ?u64 = null,
    expected_tablespace_id: ?u64 = null,
    expected_collation: ?@import("collations.zig").Reference = null,
    /// Populated only by native table admission, never accepted from public JSON.
    table_id: u64 = 0,
    storage_name: []const u8 = "",
    /// Only the explicit comment action changes presentation metadata.
    description: ?[]const u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        if (comptime std.mem.eql(u8, field, "expected_incarnation") or std.mem.eql(u8, field, "expected_resource_id") or std.mem.eql(u8, field, "expected_parent_id") or std.mem.eql(u8, field, "expected_tablespace_id")) return @field(self, field) == null;
        return (std.mem.eql(u8, field, "expected_collation") and self.expected_collation == null) or (std.mem.eql(u8, field, "expected_graph_revision") and self.expected_graph_revision == null) or (std.mem.eql(u8, field, "sql_temporary_owner") and self.sql_temporary_owner == null) or (std.mem.eql(u8, field, "sql_owner") and self.sql_owner == null) or (std.mem.eql(u8, field, "native_service") and self.native_service == null) or (std.mem.eql(u8, field, "description") and self.description == null);
    }
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            if (!self.nativeJsonSkipField(field)) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

pub const PolicyRead = struct {
    table_id: u64,
    name: []const u8,
    id: ?u64 = null,

    pub fn select(self: @This(), state: State) State {
        const records = for (state.policies, 0..) |record, i| {
            if (record.table_id == self.table_id and std.ascii.eqlIgnoreCase(record.name, self.name) and (self.id == null or self.id.? == record.id))
                break state.policies[i..][0..1];
        } else state.policies[0..0];
        return .{ .revision = state.revision, .next_id = state.next_id, .policies = records };
    }
};

pub const State = struct {
    revision: u64 = 0,
    next_id: u64 = 3,
    resources: []const Resource = &.{},
    settings: []const @import("settings.zig").Record = &.{},
    policies: []const @import("policies.zig").Record = &.{},
    policy_publications: []const @import("policies.zig").Publication = &.{},
    privileges: []const @import("privileges.zig").Record = &.{},

    pub fn find(self: @This(), kind: Kind, parent_id: u64, name: []const u8) ?Resource {
        for (self.resources) |r| if (r.kind == kind and r.parent_id == parent_id and std.mem.eql(u8, r.name, name) and (r.signature == null or r.signature.?.len == 0)) return r;
        if (kind == .database and parent_id == 0 and std.mem.eql(u8, name, default_database_name)) return default_database;
        if (kind == .namespace and parent_id == default_database_id and std.mem.eql(u8, name, default_namespace_name)) return default_namespace;
        return null;
    }

    pub fn byId(self: @This(), kind: Kind, id: u64) ?Resource {
        for (self.resources) |r| if (r.kind == kind and r.id == id) return r;
        if (kind == .database and id == default_database_id) return default_database;
        if (kind == .namespace and id == default_namespace_id) return default_namespace;
        return null;
    }

    pub fn namespaceFor(self: @This(), database: []const u8, namespace: []const u8) !Resource {
        const db = self.find(.database, 0, database) orelse return error.DatabaseNotFound;
        return self.find(.namespace, db.id, namespace) orelse error.NamespaceNotFound;
    }

    pub fn effectiveTablespace(self: @This(), namespace: Resource, explicit: u64) !?Resource {
        const database = self.byId(.database, namespace.parent_id) orelse return error.DatabaseNotFound;
        const id = if (explicit != 0) explicit else if (namespace.tablespace_id != 0) namespace.tablespace_id else database.tablespace_id;
        if (id == 0) return null;
        return self.byId(.tablespace, id) orelse error.TablespaceNotFound;
    }
};

/// Tables and catalog-owned materializations have one reverse physical binding.
pub fn hasPhysicalStorageBinding(resource: Resource) bool {
    return resource.kind == .table or (resource.kind == .view and resource.storage_name.len != 0);
}

/// Borrowed indexes over one immutable state. Rebuild before publication; keys
/// borrow state strings and must be destroyed before their owner.
pub const StateIndex = struct {
    const Name = struct { kind: Kind, parent: u64, name: []const u8, signature: []const u8 = "" };
    const NameContext = struct {
        pub fn hash(_: @This(), key: Name) u64 {
            var h = std.hash.Wyhash.init(@backingInt(key.kind));
            h.update(std.mem.asBytes(&key.parent));
            h.update(key.name);
            h.update("\x00");
            h.update(key.signature);
            return h.final();
        }
        pub fn eql(_: @This(), a: Name, b: Name) bool {
            return a.kind == b.kind and a.parent == b.parent and std.mem.eql(u8, a.name, b.name) and std.mem.eql(u8, a.signature, b.signature);
        }
    };
    const Id = struct { kind: Kind, id: u64 };
    const Parent = struct { kind: Kind, parent: u64 };
    names: std.HashMapUnmanaged(Name, Resource, NameContext, 80) = .empty,
    ids: std.AutoHashMapUnmanaged(Id, Resource) = .empty,
    children: std.AutoHashMapUnmanaged(Parent, std.ArrayListUnmanaged(Resource)) = .empty,
    storage_names: std.StringHashMapUnmanaged(Resource) = .empty,
    logical_tables: std.AutoHashMapUnmanaged(u64, Resource) = .empty,
    tablespace_users: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    child_positions: std.AutoHashMapUnmanaged(Id, usize) = .empty,
    graph_users: std.AutoHashMapUnmanaged(u64, std.ArrayListUnmanaged(Resource)) = .empty,

    pub fn init(alloc: std.mem.Allocator, state: State) !StateIndex {
        var self: StateIndex = .{};
        errdefer self.deinit(alloc);
        try self.names.ensureTotalCapacity(alloc, @intCast(state.resources.len));
        try self.ids.ensureTotalCapacity(alloc, @intCast(state.resources.len));
        var type_origins: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
        defer type_origins.deinit(alloc);
        var role_origins: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
        defer role_origins.deinit(alloc);
        for (state.resources) |r| {
            try r.validateLogicalRelationId();
            if (r.sql_relation_id) |oid| {
                if (oid >= state.next_id) return error.InvalidCatalogRecord;
                const logical = try self.logical_tables.getOrPut(alloc, oid);
                if (logical.found_existing) return error.InvalidCatalogRecord;
                logical.value_ptr.* = r;
            }
            if (r.sql_owner) |owner| {
                try owner.validate();
                if (r.kind != .table or owner.kind == .public) return error.InvalidCatalogRecord;
            }
            if (r.kind == .role) {
                if (r.parent_id != 0 or r.storage_name.len != 0 or r.tablespace_id != 0 or r.native_service != null or !std.mem.eql(u8, r.location_json, "null")) return error.InvalidCatalogRecord;
                var role = try record_reader.parseFromSlice(@import("privileges.zig").Role, alloc, r.source_json, .{});
                defer role.deinit();
                try role.value.validate();
                if (role.value.id != r.id or !std.mem.eql(u8, role.value.name, r.name) or (try role_origins.getOrPut(alloc, role.value.instance)).found_existing) return error.InvalidCatalogRecord;
            }
            if ((r.kind == .routine) != (r.signature != null)) return error.InvalidCatalogRecord;
            if (r.kind == .routine) {
                if (r.storage_name.len != 0 or r.tablespace_id != 0 or r.native_service != null or !std.mem.eql(u8, r.location_json, "null")) return error.InvalidCatalogRecord;
                const record = try @import("routines.zig").Record.decode(alloc, r.source_json);
                defer record.deinit();
                if (r.sql_security_labels.len != 0 and record.value.kind != .procedure) return error.InvalidCatalogRecord;
                const signature = try record.value.catalogSignatureAlloc(alloc);
                defer alloc.free(signature);
                if (record.value.id != r.id or !std.mem.eql(u8, signature, r.signature.?)) return error.InvalidCatalogRecord;
            }
            if (r.kind == .extension) {
                if (r.storage_name.len != 0 or r.tablespace_id != 0 or r.native_service != null or !std.mem.eql(u8, r.location_json, "null")) return error.InvalidCatalogRecord;
                var scratch: std.heap.ArenaAllocator = .init(alloc);
                defer scratch.deinit();
                _ = try extensions.Record.decode(scratch.allocator(), r);
            }
            if (r.kind == .named_type) {
                if (r.storage_name.len != 0 or r.tablespace_id != 0 or r.native_service != null or !std.mem.eql(u8, r.location_json, "null")) return error.InvalidCatalogRecord;
                var record = try @import("named_types.zig").Record.decode(alloc, r.source_json);
                defer record.deinit();
                if (record.value.identity.id != r.id or record.value.identity.namespace_id != r.parent_id) return error.InvalidCatalogRecord;
                const origin = try type_origins.getOrPut(alloc, record.value.identity.origin_id);
                if (origin.found_existing) return error.InvalidCatalogRecord;
            }
            if (r.kind == .publication or r.kind == .subscription) {
                var scratch: std.heap.ArenaAllocator = .init(alloc);
                defer scratch.deinit();
                const replication = @import("logical_replication_catalog.zig");
                if (r.kind == .publication)
                    _ = try replication.decodePublication(scratch.allocator(), r)
                else
                    _ = try replication.decodeSubscription(scratch.allocator(), r);
            }
            if (r.kind == .collation) {
                if (r.storage_name.len != 0 or r.tablespace_id != 0 or r.native_service != null or !std.mem.eql(u8, r.location_json, "null")) return error.InvalidCatalogRecord;
                var record = try @import("collations.zig").Record.decode(alloc, r.source_json);
                defer record.deinit();
                if (record.value.reference.id != r.id or record.value.reference.namespace_id != r.parent_id) return error.InvalidCatalogRecord;
                if ((try type_origins.getOrPut(alloc, record.value.reference.origin_id)).found_existing) return error.InvalidCatalogRecord;
            }
            if (r.kind == .cast) {
                if (r.storage_name.len != 0 or r.tablespace_id != 0 or r.native_service != null or !std.mem.eql(u8, r.location_json, "null")) return error.InvalidCatalogRecord;
                var record = try @import("casts.zig").Record.decode(alloc, r.source_json);
                defer record.deinit();
                const key = try record.value.definition.pair.keyAlloc(alloc);
                defer alloc.free(key);
                if (record.value.id != r.id or record.value.database_id != r.parent_id or !std.mem.eql(u8, key, r.name)) return error.InvalidCatalogRecord;
            }
            try validateDescription(r.description);
            if (r.description) |value| if (value.len == 0) return error.InvalidCatalogRecord;
            if (namespaceRelation(r.kind)) inline for (.{ Kind.table, Kind.view, Kind.sequence }) |kind| {
                if (kind != r.kind and self.names.contains(.{ .kind = kind, .parent = r.parent_id, .name = r.name })) return error.InvalidCatalogRecord;
            };
            if (r.kind == .sequence) {
                if (r.storage_name.len != 0 or r.tablespace_id != 0 or !std.mem.eql(u8, r.location_json, "null")) return error.InvalidCatalogRecord;
                const descriptor = try @import("sequences.zig").Descriptor.decode(alloc, r.source_json);
                if (descriptor.id != r.id) return error.InvalidCatalogRecord;
                try validateTableName(r.name);
            }
            const name = try self.names.getOrPut(alloc, .{ .kind = r.kind, .parent = r.parent_id, .name = r.name, .signature = r.signature orelse "" });
            if (name.found_existing) return error.InvalidCatalogRecord;
            name.value_ptr.* = r;
            const id = try self.ids.getOrPut(alloc, .{ .kind = r.kind, .id = r.id });
            if (id.found_existing) return error.InvalidCatalogRecord;
            id.value_ptr.* = r;
            try self.appendChild(alloc, r);
            try self.reserveGraphUsers(alloc, &.{r});
            self.insertGraphUser(r);
            if (hasPhysicalStorageBinding(r)) {
                const storage = try self.storage_names.getOrPut(alloc, r.storage_name);
                if (storage.found_existing) return error.InvalidCatalogRecord;
                storage.value_ptr.* = r;
            }
            if (r.tablespace_id != 0) {
                const count = try self.tablespace_users.getOrPutValue(alloc, r.tablespace_id, 0);
                count.value_ptr.* += 1;
            }
        }
        for (state.resources) |r| if (r.kind == .collation) {
            var record = try @import("collations.zig").Record.decode(alloc, r.source_json);
            defer record.deinit();
            const namespace = self.byId(.namespace, r.parent_id) orelse return error.InvalidCatalogRecord;
            if (record.value.reference.database_id != namespace.parent_id) return error.InvalidCatalogRecord;
        };
        for (state.resources) |r| if (r.sql_temporary_owner) |owner| {
            var buffer: [72]u8 = undefined;
            owner.validate() catch return error.InvalidCatalogRecord;
            if (r.kind != .namespace or r.native_service != null or r.sql_owner != null or
                !std.mem.eql(u8, r.name, try owner.namespace(&buffer))) return error.InvalidCatalogRecord;
        };
        var extension_members: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer extension_members.deinit(alloc);
        var extension_counts: std.AutoHashMapUnmanaged(u64, usize) = .empty;
        defer extension_counts.deinit(alloc);
        var extension_visits: std.AutoHashMapUnmanaged(u64, extensions.Visit) = .empty;
        defer extension_visits.deinit(alloc);
        for (state.resources) |r| if (r.kind == .extension) {
            var scratch: std.heap.ArenaAllocator = .init(alloc);
            defer scratch.deinit();
            const record = try extensions.Record.decode(scratch.allocator(), r);
            const count = try extension_counts.getOrPut(alloc, record.database_id);
            if (!count.found_existing) count.value_ptr.* = 0;
            count.value_ptr.* += 1;
            if (count.value_ptr.* > extensions.max_installed) return error.InvalidCatalogRecord;
            try extensions.requireAcyclic(alloc, &self, record.id, &extension_visits, 0);
            if (self.byId(.database, record.database_id) == null) return error.InvalidCatalogRecord;
            const namespace = self.byId(.namespace, record.namespace_id) orelse return error.InvalidCatalogRecord;
            if (namespace.parent_id != record.database_id) return error.InvalidCatalogRecord;
            for (record.members) |member| {
                if ((try extension_members.getOrPut(alloc, member.id)).found_existing) return error.InvalidCatalogRecord;
                const object = self.byId(.routine, member.id) orelse return error.InvalidCatalogRecord;
                if (object.parent_id != record.namespace_id or !std.mem.eql(u8, object.name, member.name) or !std.mem.eql(u8, object.signature orelse return error.InvalidCatalogRecord, member.signature)) return error.InvalidCatalogRecord;
                const callable = try @import("routines.zig").Record.decode(scratch.allocator(), object.source_json);
                const binding = callable.value.definition.wasm orelse return error.InvalidCatalogRecord;
                if (!extensions.sameOwner(record.owner, callable.value.definition.owner) or callable.value.generation != member.generation or !std.mem.eql(u8, binding.package_name, record.package_name) or !std.mem.eql(u8, binding.package_version, record.package_version) or !std.mem.eql(u8, &binding.package_digest, &record.package_digest)) return error.InvalidCatalogRecord;
            }
            for (record.dependencies) |dependency| {
                const required = self.byId(.extension, dependency.id) orelse return error.InvalidCatalogRecord;
                if (required.parent_id != record.database_id or !std.mem.eql(u8, required.name, dependency.name)) return error.InvalidCatalogRecord;
            }
        };
        for (state.resources) |r| if (r.kind == .routine) {
            var scratch: std.heap.ArenaAllocator = .init(alloc);
            defer scratch.deinit();
            const callable = try @import("routines.zig").Record.decode(scratch.allocator(), r.source_json);
            if (callable.value.definition.wasm != null and !extension_members.contains(r.id)) return error.InvalidCatalogRecord;
        };
        for (state.resources) |r| if (r.kind == .cast) {
            if (self.byId(.database, r.parent_id) == null) return error.InvalidCatalogRecord;
        };
        for (state.resources) |r| if (try @import("privileges.zig").resourceOwner(alloc, r)) |owner| {
            owner.validate() catch return error.InvalidCatalogRecord;
            if (owner.kind == .role and !role_origins.contains(owner.instance)) return error.InvalidCatalogRecord;
        };
        for (state.policies) |policy| for (policy.roles) |name| if (try @import("privileges.zig").aliasPrincipal(name)) |principal| {
            if (!role_origins.contains(principal.instance)) return error.InvalidCatalogRecord;
        };
        for (state.resources) |r| if (r.kind == .sequence or r.kind == .routine or r.kind == .named_type) {
            if (self.byId(.namespace, r.parent_id) == null) return error.InvalidCatalogRecord;
        };
        for (state.resources) |r| if (r.kind == .named_type) {
            if (self.names.contains(.{ .kind = .table, .parent = r.parent_id, .name = r.name }) or self.names.contains(.{ .kind = .view, .parent = r.parent_id, .name = r.name })) return error.InvalidCatalogRecord;
        };
        if (!self.ids.contains(.{ .kind = .database, .id = default_database_id })) try self.appendChild(alloc, default_database);
        if (!self.ids.contains(.{ .kind = .namespace, .id = default_namespace_id })) try self.appendChild(alloc, default_namespace);
        // Whole-state adoption/restore verifies references after every ID is
        // indexed, independent of physical resource ordering. Ordinary point
        // publication validates the same identity in its native transaction.
        for (state.resources) |resource| if (resource.kind == .routine or resource.kind == .cast) {
            var dependencies = try @import("callable_dependencies.zig").Set.init(alloc, resource);
            defer dependencies.deinit(alloc);
            for (dependencies.uses) |use| {
                const reference = use.reference;
                const target = self.ids.get(.{ .kind = .routine, .id = reference.id }) orelse return error.InvalidCatalogRecord;
                if (target.parent_id != reference.namespace_id) return error.InvalidCatalogRecord;
                const owner_database = if (resource.kind == .cast) resource.parent_id else (self.ids.get(.{ .kind = .namespace, .id = resource.parent_id }) orelse if (resource.parent_id == default_namespace_id) default_namespace else return error.InvalidCatalogRecord).parent_id;
                const function_namespace = self.ids.get(.{ .kind = .namespace, .id = reference.namespace_id }) orelse if (reference.namespace_id == default_namespace_id) default_namespace else return error.InvalidCatalogRecord;
                if (owner_database != function_namespace.parent_id) return error.InvalidCatalogRecord;
                var function = try @import("routines.zig").Record.decode(alloc, target.source_json);
                defer function.deinit();
                if (function.value.kind != .function or function.value.definition.arguments.len != use.arguments.len or function.value.definition.result == null or !std.meta.eql(function.value.definition.result.?, use.result)) return error.InvalidCatalogRecord;
                for (function.value.definition.arguments, use.arguments) |actual, declared| if (!std.meta.eql(actual.type, declared)) return error.InvalidCatalogRecord;
                if (dependencies.routine) |record| if (record.value.kind == .aggregate and reference.id == record.value.definition.function_reference.?.id and function.value.definition.strict and record.value.definition.aggregate.?.initial == null and !std.meta.eql(record.value.definition.aggregate.?.state, record.value.definition.arguments[0].type)) return error.InvalidCatalogRecord;
            }
        };
        // Restored ACLs must refer to the same immutable role instances and
        // live objects as the resource catalog. Derived indexes cannot repair
        // dangling or duplicate authoritative records.
        const privileges = @import("privileges.zig");
        var acl_scopes: std.StringHashMapUnmanaged(void) = .empty;
        defer {
            var keys = acl_scopes.keyIterator();
            while (keys.next()) |key| alloc.free(key.*);
            acl_scopes.deinit(alloc);
        }
        var memberships: std.ArrayList(privileges.Membership) = .empty;
        defer memberships.deinit(alloc);
        for (state.privileges) |record| {
            try record.validate(alloc);
            const scope_key = try std.json.Stringify.valueAlloc(alloc, record.scope, .{});
            const slot = acl_scopes.getOrPut(alloc, scope_key) catch |err| {
                alloc.free(scope_key);
                return err;
            };
            if (slot.found_existing) {
                alloc.free(scope_key);
                return error.InvalidCatalogRecord;
            }
            switch (record.scope) {
                .table => |id| {
                    const resource = self.ids.get(.{ .kind = .table, .id = id }) orelse return error.InvalidCatalogRecord;
                    if (resource.sql_owner) |owner| if (!owner.eql(record.owner)) return error.InvalidCatalogRecord;
                },
                .role => |id| if (!self.ids.contains(.{ .kind = .role, .id = id })) return error.InvalidCatalogRecord,
                .defaults => |scope| if (scope.namespace_id != 0 and scope.namespace_id != default_namespace_id and !self.ids.contains(.{ .kind = .namespace, .id = scope.namespace_id })) return error.InvalidCatalogRecord,
            }
            if (record.scope == .role) {
                const resource = self.ids.get(.{ .kind = .role, .id = record.scope.role }).?;
                var role = try record_reader.parseFromSlice(privileges.Role, alloc, resource.source_json, .{});
                defer role.deinit();
                for (record.grants) |grant| try memberships.append(alloc, .{ .role = role.value.principal(), .member = grant.grantee, .inherit = grant.inherit, .set = grant.set });
            }
            if (record.owner.kind == .role and !role_origins.contains(record.owner.instance)) return error.InvalidCatalogRecord;
            for (record.grants) |grant| {
                for ([_]privileges.Principal{ grant.grantor, grant.grantee }) |principal| {
                    if (principal.kind == .role and !role_origins.contains(principal.instance)) return error.InvalidCatalogRecord;
                }
            }
        }
        for (state.resources) |resource| if (resource.sql_owner != null or resource.kind == .role) {
            const scope: privileges.Scope = if (resource.kind == .role) .{ .role = resource.id } else .{ .table = resource.id };
            const scope_key = try std.json.Stringify.valueAlloc(alloc, scope, .{});
            defer alloc.free(scope_key);
            if (!acl_scopes.contains(scope_key)) return error.InvalidCatalogRecord;
        };
        try privileges.validateMembershipGraph(alloc, memberships.items);
        return self;
    }
    fn firstGraphTable(r: Resource, ordinal: usize) bool {
        if (r.kind != .graph) return false;
        for (r.graph_tables[0..ordinal]) |prior| if (prior.table_id == r.graph_tables[ordinal].table_id) return false;
        return true;
    }
    fn reserveGraphUsers(self: *StateIndex, alloc: std.mem.Allocator, resources: []const Resource) !void {
        for (resources) |r| for (r.graph_tables, 0..) |table, i| {
            if (!firstGraphTable(r, i)) continue;
            const entry = try self.graph_users.getOrPut(alloc, table.table_id);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.ensureUnusedCapacity(alloc, resources.len);
        };
    }
    fn insertGraphUser(self: *StateIndex, r: Resource) void {
        for (r.graph_tables, 0..) |table, i| {
            if (firstGraphTable(r, i)) self.graph_users.getPtr(table.table_id).?.appendAssumeCapacity(r);
        }
    }
    pub fn graphsForTable(self: *const StateIndex, table_id: u64) []const Resource {
        return if (self.graph_users.get(table_id)) |users| users.items else &.{};
    }
    fn appendChild(self: *StateIndex, alloc: std.mem.Allocator, resource: Resource) !void {
        const entry = try self.children.getOrPut(alloc, .{ .kind = resource.kind, .parent = resource.parent_id });
        if (!entry.found_existing) entry.value_ptr.* = .empty;
        try self.child_positions.put(alloc, .{ .kind = resource.kind, .id = resource.id }, entry.value_ptr.items.len);
        try entry.value_ptr.append(alloc, resource);
    }
    /// Reserve every index before publishing a delta. Applying or undoing the
    /// prepared delta subsequently allocates nothing.
    fn reserve(self: *StateIndex, alloc: std.mem.Allocator, resources: []const Resource) !void {
        errdefer self.pruneEmptyParents(alloc, resources);
        try self.reserveGraphUsers(alloc, resources);
        const n: u32 = @intCast(resources.len);
        try self.names.ensureUnusedCapacity(alloc, n);
        try self.ids.ensureUnusedCapacity(alloc, n);
        try self.storage_names.ensureUnusedCapacity(alloc, n);
        try self.logical_tables.ensureUnusedCapacity(alloc, n);
        try self.tablespace_users.ensureUnusedCapacity(alloc, n);
        try self.child_positions.ensureUnusedCapacity(alloc, n);
        for (resources) |r| {
            const entry = try self.children.getOrPut(alloc, .{ .kind = r.kind, .parent = r.parent_id });
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            // Reserve for the whole delta even when multiple siblings share a
            // parent. Capacity only grows; rollback can restore removed rows.
            try entry.value_ptr.ensureUnusedCapacity(alloc, resources.len);
        }
    }
    // Called only after commit/undo, never while rollback may need capacity.
    fn pruneEmptyParents(self: *StateIndex, alloc: std.mem.Allocator, resources: []const Resource) void {
        for (resources) |r| {
            for (r.graph_tables, 0..) |table, i| {
                if (!firstGraphTable(r, i)) continue;
                const users = self.graph_users.getPtr(table.table_id) orelse continue;
                if (users.items.len == 0) {
                    users.deinit(alloc);
                    _ = self.graph_users.remove(table.table_id);
                }
            }
            const key: Parent = .{ .kind = r.kind, .parent = r.parent_id };
            const children = self.children.getPtr(key) orelse continue;
            if (children.items.len != 0) continue;
            children.deinit(alloc);
            _ = self.children.remove(key);
        }
    }
    fn remove(self: *StateIndex, r: Resource) void {
        for (r.graph_tables, 0..) |table, i| {
            if (!firstGraphTable(r, i)) continue;
            const users = self.graph_users.getPtr(table.table_id).?;
            for (users.items, 0..) |user, position| if (user.id == r.id) {
                _ = users.swapRemove(position);
                break;
            };
        }
        _ = self.names.remove(.{ .kind = r.kind, .parent = r.parent_id, .name = r.name, .signature = r.signature orelse "" });
        _ = self.ids.remove(.{ .kind = r.kind, .id = r.id });
        if (hasPhysicalStorageBinding(r)) _ = self.storage_names.remove(r.storage_name);
        if (r.sql_relation_id) |oid| _ = self.logical_tables.remove(oid);
        if (r.tablespace_id != 0) {
            const count = self.tablespace_users.getPtr(r.tablespace_id).?;
            count.* -= 1;
            if (count.* == 0) _ = self.tablespace_users.remove(r.tablespace_id);
        }
        const position = self.child_positions.fetchRemove(.{ .kind = r.kind, .id = r.id }).?.value;
        const children = self.children.getPtr(.{ .kind = r.kind, .parent = r.parent_id }).?;
        _ = children.swapRemove(position);
        if (position < children.items.len) {
            const moved = children.items[position];
            self.child_positions.getPtr(.{ .kind = moved.kind, .id = moved.id }).?.* = position;
        }
    }
    fn insert(self: *StateIndex, r: Resource) void {
        self.insertGraphUser(r);
        self.names.putAssumeCapacity(.{ .kind = r.kind, .parent = r.parent_id, .name = r.name, .signature = r.signature orelse "" }, r);
        self.ids.putAssumeCapacity(.{ .kind = r.kind, .id = r.id }, r);
        if (hasPhysicalStorageBinding(r)) self.storage_names.putAssumeCapacity(r.storage_name, r);
        if (r.sql_relation_id) |oid| self.logical_tables.putAssumeCapacity(oid, r);
        if (r.tablespace_id != 0) {
            const count = self.tablespace_users.getOrPutAssumeCapacity(r.tablespace_id);
            if (!count.found_existing) count.value_ptr.* = 0;
            count.value_ptr.* += 1;
        }
        const children = self.children.getPtr(.{ .kind = r.kind, .parent = r.parent_id }).?;
        self.child_positions.putAssumeCapacity(.{ .kind = r.kind, .id = r.id }, children.items.len);
        children.appendAssumeCapacity(r);
    }
    pub fn list(self: *const StateIndex, kind: Kind, parent: u64) []const Resource {
        return if (self.children.get(.{ .kind = kind, .parent = parent })) |value| value.items else &.{};
    }
    pub fn deinit(self: *StateIndex, alloc: std.mem.Allocator) void {
        var children = self.children.valueIterator();
        while (children.next()) |value| value.deinit(alloc);
        self.children.deinit(alloc);
        var graph_users = self.graph_users.valueIterator();
        while (graph_users.next()) |users| users.deinit(alloc);
        self.graph_users.deinit(alloc);
        self.storage_names.deinit(alloc);
        self.logical_tables.deinit(alloc);
        self.tablespace_users.deinit(alloc);
        self.child_positions.deinit(alloc);
        self.names.deinit(alloc);
        self.ids.deinit(alloc);
        self.* = undefined;
    }
    pub fn find(self: *const StateIndex, kind: Kind, parent: u64, name: []const u8) ?Resource {
        return self.names.get(.{ .kind = kind, .parent = parent, .name = name }) orelse (State{}).find(kind, parent, name);
    }
    pub fn byId(self: *const StateIndex, kind: Kind, id: u64) ?Resource {
        return self.ids.get(.{ .kind = kind, .id = id }) orelse (State{}).byId(kind, id);
    }
    pub fn tableByLogicalRelationId(self: *const StateIndex, id: u64) ?Resource {
        return self.logical_tables.get(id);
    }
    pub fn namespaceFor(self: *const StateIndex, database: []const u8, namespace: []const u8) !Resource {
        const db = self.find(.database, 0, database) orelse return error.DatabaseNotFound;
        return self.find(.namespace, db.id, namespace) orelse error.NamespaceNotFound;
    }
};

pub const IndexedState = struct {
    alloc: std.mem.Allocator,
    owned: std.json.Parsed(State),
    value: State,
    index: StateIndex,

    /// Consumes owned on success; callers retain it on failure.
    pub fn init(alloc: std.mem.Allocator, owned: std.json.Parsed(State)) !IndexedState {
        return .{ .alloc = alloc, .owned = owned, .value = owned.value, .index = try StateIndex.init(alloc, owned.value) };
    }
    pub fn clone(alloc: std.mem.Allocator, state: State) !IndexedState {
        var owned = try cloneStateAlloc(alloc, state);
        errdefer owned.deinit();
        return init(alloc, owned);
    }
    pub fn deinit(self: *IndexedState) void {
        self.index.deinit(self.alloc);
        self.owned.deinit();
        self.* = undefined;
    }
};

/// Standalone's writer-owned catalog. Each resource owns its strings; a
/// transaction reserves indexes and clones only changed records before apply.
/// Readers borrow it under the metadata mutex. Undo and commit cannot allocate.
pub const MutableState = struct {
    pub const OwnedSettings = std.json.Parsed([]const @import("settings.zig").Record);
    pub const OwnedPolicies = std.json.Parsed([]const @import("policies.zig").Record);
    pub const OwnedPublications = std.json.Parsed([]const @import("policies.zig").Publication);
    pub const OwnedPrivileges = std.json.Parsed([]const @import("privileges.zig").Record);
    alloc: std.mem.Allocator,
    value: State,
    index: StateIndex,
    rows: std.ArrayListUnmanaged(Resource),
    positions: std.AutoHashMapUnmanaged(StateIndex.Id, usize),
    // Settings in imported snapshots are normally backed by a temporary JSON
    // arena. Keep an independent copy for the lifetime of the writer state.
    owned_settings: ?OwnedSettings = null,
    owned_policies: ?OwnedPolicies = null,
    owned_publications: ?OwnedPublications = null,
    owned_privileges: ?OwnedPrivileges = null,

    pub fn clonePublications(alloc: std.mem.Allocator, publications: []const @import("policies.zig").Publication) !OwnedPublications {
        if (publications.len > 1024) return error.RowPolicyLimitExceeded;
        const bytes = try std.json.Stringify.valueAlloc(alloc, publications, .{});
        defer alloc.free(bytes);
        var owned = try record_reader.parseFromSlice([]const @import("policies.zig").Publication, alloc, bytes, .{ .allocate = .alloc_always });
        errdefer owned.deinit();
        for (owned.value, 0..) |publication, i| {
            try publication.validateShape();
            for (owned.value[0..i]) |prior| if (prior.table_id == publication.table_id) return error.InvalidRowPolicyPublication;
        }
        return owned;
    }

    pub fn clonePolicies(alloc: std.mem.Allocator, records: []const @import("policies.zig").Record) !OwnedPolicies {
        if (records.len > @import("policies.zig").max_stored_definitions) return error.RowPolicyLimitExceeded;
        const bytes = try std.json.Stringify.valueAlloc(alloc, records, .{});
        defer alloc.free(bytes);
        var owned = try record_reader.parseFromSlice([]const @import("policies.zig").Record, alloc, bytes, .{ .allocate = .alloc_always });
        errdefer owned.deinit();
        for (owned.value, 0..) |policy, i| {
            try policy.validateShape();
            for (owned.value[0..i]) |prior| if (prior.id == policy.id or (prior.table_id == policy.table_id and std.ascii.eqlIgnoreCase(prior.name, policy.name))) return error.InvalidRowPolicyRecord;
        }
        return owned;
    }

    pub fn cloneSettings(alloc: std.mem.Allocator, records: []const @import("settings.zig").Record) !OwnedSettings {
        if (records.len > 1024) return error.SettingLimitExceeded;
        const bytes = try std.json.Stringify.valueAlloc(alloc, records, .{});
        defer alloc.free(bytes);
        var owned = try record_reader.parseFromSlice([]const @import("settings.zig").Record, alloc, bytes, .{ .allocate = .alloc_always });
        errdefer owned.deinit();
        for (owned.value, 0..) |setting, i| {
            try setting.validate();
            for (owned.value[0..i]) |prior| {
                if (prior.identity.id == setting.identity.id or std.ascii.eqlIgnoreCase(prior.name, setting.name)) return error.InvalidSettingRecord;
            }
        }
        return owned;
    }

    pub fn clone(alloc: std.mem.Allocator, state: State) !MutableState {
        var self = MutableState{ .alloc = alloc, .value = state, .index = .{}, .rows = .empty, .positions = .empty };
        errdefer self.deinit();
        const resources = state.resources;
        try self.rows.ensureUnusedCapacity(alloc, resources.len + 2);
        try self.positions.ensureUnusedCapacity(alloc, @intCast(resources.len + 2));
        for (resources) |r| {
            if (self.positions.contains(.{ .kind = r.kind, .id = r.id })) return error.InvalidCatalogRecord;
            const owned = try cloneResource(alloc, r);
            self.positions.putAssumeCapacity(.{ .kind = r.kind, .id = r.id }, self.rows.items.len);
            self.rows.appendAssumeCapacity(owned);
        }
        for ([_]Resource{ default_database, default_namespace }) |r| {
            if (self.positions.contains(.{ .kind = r.kind, .id = r.id })) continue;
            const owned = try cloneResource(alloc, r);
            self.positions.putAssumeCapacity(.{ .kind = r.kind, .id = r.id }, self.rows.items.len);
            self.rows.appendAssumeCapacity(owned);
        }
        if (state.settings.len != 0) {
            self.owned_settings = try cloneSettings(alloc, state.settings);
            self.value.settings = self.owned_settings.?.value;
        }
        if (state.policies.len != 0) {
            self.owned_policies = try clonePolicies(alloc, state.policies);
            self.value.policies = self.owned_policies.?.value;
        }
        if (state.policy_publications.len != 0) {
            self.owned_publications = try clonePublications(alloc, state.policy_publications);
            self.value.policy_publications = self.owned_publications.?.value;
        }
        if (state.privileges.len != 0) {
            const bytes = try std.json.Stringify.valueAlloc(alloc, state.privileges, .{});
            defer alloc.free(bytes);
            self.owned_privileges = try record_reader.parseFromSlice([]const @import("privileges.zig").Record, alloc, bytes, .{ .allocate = .alloc_always });
            self.value.privileges = self.owned_privileges.?.value;
        }
        self.value.resources = self.rows.items;
        self.index = try StateIndex.init(alloc, self.value);
        const RefReader = struct {
            index: *const StateIndex,
            pub fn requireDatabase(reader: @This(), id: u64) !void {
                if (reader.index.byId(.database, id) == null) return error.DatabaseNotFound;
            }
        };
        for (self.value.settings) |record|
            try @import("settings.zig").requireDatabaseBindings(alloc, record, null, RefReader{ .index = &self.index });
        return self;
    }
    pub fn deinit(self: *MutableState) void {
        self.index.deinit(self.alloc);
        if (self.owned_settings) |*settings| settings.deinit();
        if (self.owned_policies) |*policies| policies.deinit();
        if (self.owned_publications) |*publications| publications.deinit();
        if (self.owned_privileges) |*privileges| privileges.deinit();
        for (self.rows.items) |r| freeResource(self.alloc, r);
        self.rows.deinit(self.alloc);
        self.positions.deinit(self.alloc);
        self.* = undefined;
    }
    fn take(self: *MutableState, kind: Kind, id: u64) ?Resource {
        const removed = self.positions.fetchRemove(.{ .kind = kind, .id = id }) orelse return null;
        const r = self.rows.swapRemove(removed.value);
        if (removed.value < self.rows.items.len) {
            const moved = self.rows.items[removed.value];
            self.positions.getPtr(.{ .kind = moved.kind, .id = moved.id }).?.* = removed.value;
        }
        self.index.remove(r);
        self.value.resources = self.rows.items;
        return r;
    }
    fn put(self: *MutableState, r: Resource) void {
        self.positions.putAssumeCapacity(.{ .kind = r.kind, .id = r.id }, self.rows.items.len);
        self.rows.appendAssumeCapacity(r);
        self.index.insert(r);
        self.value.resources = self.rows.items;
    }
    pub const Change = struct {
        previous: std.ArrayListUnmanaged(Resource) = .empty,
        inserted: std.ArrayListUnmanaged(Resource) = .empty,
        revision: u64,
        next_id: u64,
        pub fn finish(self: *Change, state: *MutableState, committed: bool) void {
            if (!committed) {
                for (self.inserted.items) |r| _ = state.take(r.kind, r.id);
                for (self.previous.items) |r| state.put(r);
                state.value.revision = self.revision;
                state.value.next_id = self.next_id;
            }
            state.index.pruneEmptyParents(state.alloc, self.previous.items);
            state.index.pruneEmptyParents(state.alloc, self.inserted.items);
            // Reverse-index cleanup borrows binding arrays from both sides.
            // Release the discarded side only after every prune has completed.
            const discarded = if (committed) self.previous.items else self.inserted.items;
            for (discarded) |r| freeResource(state.alloc, r);
            self.previous.deinit(state.alloc);
            self.inserted.deinit(state.alloc);
            self.* = undefined;
        }
    };
    pub fn apply(self: *MutableState, delta: Delta) !Change {
        const LogicalReader = struct {
            index: *const StateIndex,
            next_id: u64,
            pub fn nextCatalogId(r: @This()) u64 {
                return r.next_id;
            }
            pub fn byId(r: @This(), kind: Kind, id: u64) !?Resource {
                return r.index.byId(kind, id);
            }
            pub fn tableByLogicalRelationId(r: @This(), id: u64) !?Resource {
                return r.index.tableByLogicalRelationId(id);
            }
        };
        try requireLogicalRelationDelta(self.alloc, LogicalReader{ .index = &self.index, .next_id = self.value.next_id }, delta);
        var change = Change{ .revision = self.value.revision, .next_id = self.value.next_id };
        errdefer change.previous.deinit(self.alloc);
        errdefer {
            for (change.inserted.items) |r| freeResource(self.alloc, r);
            change.inserted.deinit(self.alloc);
        }
        const revision = try std.math.add(u64, self.value.revision, 1);
        try change.previous.ensureUnusedCapacity(self.alloc, delta.removes.len + delta.upserts.len);
        try change.inserted.ensureUnusedCapacity(self.alloc, delta.upserts.len);
        for (delta.upserts) |r| change.inserted.appendAssumeCapacity(try cloneResource(self.alloc, r));
        try self.rows.ensureUnusedCapacity(self.alloc, delta.upserts.len);
        // rows may have moved even if a later reservation fails.
        self.value.resources = self.rows.items;
        try self.positions.ensureUnusedCapacity(self.alloc, @intCast(delta.upserts.len));
        try self.index.reserve(self.alloc, change.inserted.items);
        // No fallible operation is allowed after the first removal.
        for (delta.removes) |r| if (self.take(r.kind, r.id)) |old| change.previous.appendAssumeCapacity(old);
        for (change.inserted.items) |r| {
            if (self.take(r.kind, r.id)) |old| change.previous.appendAssumeCapacity(old);
            self.put(r);
        }
        self.value.revision = revision;
        self.value.next_id = delta.next_id;
        return change;
    }
};

pub fn cloneResource(alloc: std.mem.Allocator, source: Resource) !Resource {
    var r = source;
    r.signature = if (source.signature) |signature| try alloc.dupe(u8, signature) else null;
    errdefer if (r.signature) |signature| alloc.free(signature);
    r.name = try alloc.dupe(u8, source.name);
    errdefer alloc.free(r.name);
    r.storage_name = try alloc.dupe(u8, source.storage_name);
    errdefer alloc.free(r.storage_name);
    r.source_json = try alloc.dupe(u8, source.source_json);
    errdefer alloc.free(r.source_json);
    const graph_tables = try alloc.dupe(GraphTableBinding, source.graph_tables);
    var initialized: usize = 0;
    errdefer {
        for (graph_tables[0..initialized]) |binding| alloc.free(binding.storage_name);
        alloc.free(graph_tables);
    }
    for (graph_tables) |*binding| {
        binding.storage_name = try alloc.dupe(u8, binding.storage_name);
        initialized += 1;
    }
    r.graph_tables = graph_tables;
    r.graph_indexes = try alloc.dupe(GraphIndexBinding, source.graph_indexes);
    errdefer alloc.free(r.graph_indexes);
    r.location_json = try alloc.dupe(u8, source.location_json);
    errdefer alloc.free(r.location_json);
    r.sql_security_labels = try security_labels.cloneEntries(alloc, source.sql_security_labels);
    errdefer security_labels.freeEntries(alloc, r.sql_security_labels);
    r.description = if (source.description) |value| try alloc.dupe(u8, value) else null;
    errdefer if (r.description) |value| alloc.free(value);
    if (source.placement_policy.placement_role) |role| r.placement_policy.placement_role = try alloc.dupe(u8, role);
    return r;
}
fn freeResource(alloc: std.mem.Allocator, r: Resource) void {
    security_labels.freeEntries(alloc, r.sql_security_labels);
    if (r.signature) |signature| alloc.free(signature);
    alloc.free(r.name);
    alloc.free(r.storage_name);
    alloc.free(r.location_json);
    alloc.free(r.source_json);
    if (r.description) |value| alloc.free(value);
    for (r.graph_tables) |binding| alloc.free(binding.storage_name);
    alloc.free(r.graph_tables);
    alloc.free(r.graph_indexes);
    if (r.placement_policy.placement_role) |role| alloc.free(role);
}

/// A deterministic single-command delta. All data is borrowed from the request
/// and snapshot; the allocator owns only the delta arrays.
pub const Delta = struct {
    upserts: []Resource,
    removes: []Resource,
    next_id: u64,
    /// Planner-owned presentation change; not a public mutation flag.
    presentation_only: bool = false,
    /// Binding array newly allocated by graph creation; individual fields are
    /// borrowed from the pinned reader until MutableState clones the resource.
    owned_graph_tables: []GraphTableBinding = &.{},
    owned_graph_indexes: []GraphIndexBinding = &.{},
    owned_collation_json: ?[]u8 = null,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.upserts);
        alloc.free(self.removes);
        alloc.free(self.owned_graph_tables);
        alloc.free(self.owned_graph_indexes);
        if (self.owned_collation_json) |bytes| alloc.free(bytes);
        self.* = undefined;
    }
};

/// Table IDs visible in the same committed snapshot, including legacy tables
/// whose names are implicitly in default.public. The apply layer supplies these
/// to prevent deleting a namespace/database that still owns physical tables.
pub const PhysicalTable = struct {
    id: u64,
    name: []const u8,
    /// Test/algorithm reader inventory. Production resolves these lazily from
    /// the same committed transaction through graphIndexIdentity.
    graph_indexes: []const struct { name: []const u8, concrete_name: ?[]const u8 = null, identity: @import("cypher").catalog.IndexIdentity } = &.{},
};

/// Planning uses a transaction-pinned reader. Point mutations touch only their
/// dependencies; dropping a database enumerates only that database's children.
pub fn validateDescription(value: ?[]const u8) !void {
    if (value) |text| {
        if (text.len > 1024 * 1024) return error.CatalogCommandTooLarge;
        if (!std.unicode.utf8ValidateSlice(text) or std.mem.indexOfScalar(u8, text, 0) != null) return error.InvalidCatalogMutation;
    }
}

pub fn planWithReader(alloc: std.mem.Allocator, reader: anytype, next: u64, request: Mutation) !Delta {
    return planWithTopology(alloc, reader, next, request, false);
}

/// Physical table deletion is admitted only alongside an atomic topology
/// mutation. Its identity is resolved by the authority, never the caller.
pub fn planWithTopology(alloc: std.mem.Allocator, reader: anytype, next: u64, request: Mutation, dropping_table: bool) !Delta {
    return planWithTopologyAndSqlOids(alloc, reader, next, request, dropping_table, false);
}

/// Only an actual metadata activation may select the new SQL identity profile.
/// Legacy committed mutations retain their original physical-only semantics.
pub fn planWithTopologyAndSqlOids(alloc: std.mem.Allocator, reader: anytype, next: u64, request: Mutation, dropping_table: bool, assign_sql_oid: bool) !Delta {
    return planWithAuthority(alloc, reader, next, request, dropping_table, assign_sql_oid, false);
}

pub fn planCollation(alloc: std.mem.Allocator, reader: anytype, next: u64, request: Mutation) !Delta {
    if (request.kind != .collation) return error.InvalidCatalogMutation;
    return planWithAuthority(alloc, reader, next, request, false, false, true);
}

fn planWithAuthority(alloc: std.mem.Allocator, reader: anytype, next: u64, request: Mutation, dropping_table: bool, assign_sql_oid: bool, collation_authority: bool) !Delta {
    if (logicalReplicationResource(request.kind)) return error.CatalogReplicationAdmissionRequired;
    if (request.kind == .collation and !collation_authority) return error.CatalogRoutineAdmissionRequired;
    if (request.sql_temporary_owner) |owner| {
        try owner.validate();
        var buffer: [72]u8 = undefined;
        if (request.kind != .namespace or (request.action != .create and request.action != .drop) or
            !std.mem.eql(u8, request.name, try owner.namespace(&buffer)) or request.native_service != null or
            request.sql_owner != null or request.new_name != null or request.tablespace != null)
            return error.InvalidCatalogMutation;
    }
    // View definitions require attribute/dependency admission. Generic resource
    // mutation must never publish an opaque caller-provided view payload.
    if (request.kind == .role) return error.CatalogAuthorizationAdmissionRequired;
    if (request.sql_owner) |owner| {
        try owner.validate();
        if (request.kind != .table or request.action != .create or owner.kind == .public) return error.InvalidCatalogMutation;
    }
    if (request.kind == .extension) return error.CatalogRoutineAdmissionRequired;
    if (request.kind == .routine or request.kind == .cast or request.kind == .named_type) return error.CatalogRoutineAdmissionRequired;
    if (request.kind == .view) return error.CatalogViewAdmissionRequired;
    if (request.kind == .sequence) return error.CatalogSequenceAdmissionRequired;
    if (request.action == .alter) return error.InvalidCatalogMutation;
    if (request.expected_collation != null and (request.kind != .collation or request.action == .create)) return error.InvalidCatalogMutation;
    if (request.kind == .collation) switch (request.action) {
        .create => {},
        .rename, .drop => try (request.expected_collation orelse return error.InvalidCatalogMutation).validate(),
        else => return error.InvalidCatalogMutation,
    };
    try validateDescription(request.description);
    if (request.action != .comment and request.description != null) return error.InvalidCatalogMutation;
    if (request.action == .comment and ((request.kind != .database and request.kind != .namespace) or
        request.new_name != null or request.tablespace != null or request.table_id != 0 or request.storage_name.len != 0)) return error.InvalidCatalogMutation;
    try validateResourceName(request.kind, request.name);
    try validateName(request.database);
    try validateName(request.namespace);
    if (request.new_name) |name| try validateResourceName(request.kind, name);
    if (request.tablespace) |name| try validateName(name);
    try request.placement_policy.validate();
    if (request.native_service != null and (request.kind != .table or (request.action != .create and (request.action != .drop or request.expected_resource_id == null)))) return error.InvalidCatalogMutation;
    if (request.kind == .collation and request.action == .create) {
        var create = try @import("collations.zig").Create.decode(alloc, request.source_json);
        defer create.deinit();
        try create.value.validate();
    } else if (request.kind == .query_source and request.action == .create) {
        try validateQuerySource(alloc, request.source_json);
    } else if (request.kind == .graph and (request.action == .create or request.action == .set_definition)) {
        var region = std.heap.ArenaAllocator.init(alloc);
        defer region.deinit();
        const cypher = @import("cypher");
        const graph = cypher.catalog.parseDefinition(region.allocator(), request.name, 1, 1, request.source_json) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidCatalogMutation,
        };
        // Stored rules must name only this definition's labels and
        // relationships, so a later query never meets a broken program.
        var diagnostic: cypher.compiler.Diagnostic = .{};
        cypher.rule_expansion.checkStored(region.allocator(), graph, &diagnostic) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidCatalogMutation,
        };
    } else if (!std.mem.eql(u8, request.source_json, "null")) return error.InvalidCatalogMutation;
    if (request.action == .set_definition) {
        if (request.kind != .graph or request.expected_graph_revision == null or request.expected_graph_revision.? == 0 or request.new_name != null or request.tablespace != null) return error.InvalidCatalogMutation;
    } else if (request.expected_graph_revision != null) return error.InvalidCatalogMutation;
    if (request.location_json.len > 64 * 1024) return error.InvalidTablespaceLocation;
    var location = std.json.parseFromSlice(std.json.Value, alloc, request.location_json, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidTablespaceLocation,
    };
    defer location.deinit();
    if (request.kind != .tablespace and (!std.mem.eql(u8, request.location_json, "null") or
        request.placement_policy.placement_role != null or request.placement_policy.desired_replica_count != null or request.placement_policy.min_ranges != null)) return error.InvalidCatalogMutation;
    const parent_id: u64 = switch (parentScope(request.kind)) {
        .global => 0,
        .database => ((try reader.lookup(.database, 0, request.database)) orelse return error.DatabaseNotFound).id,
        .namespace => (try reader.namespaceFor(request.database, request.namespace)).id,
    };
    if (request.expected_parent_id) |expected| {
        if (request.action != .create or (request.kind != .table and request.kind != .namespace)) return error.InvalidCatalogMutation;
        if (parent_id != expected) return error.CatalogGenerationChanged;
    }
    if (request.action == .create and (request.kind == .table or request.kind == .view)) {
        if (try reader.lookup(.named_type, parent_id, request.name) != null) return error.SqlDuplicateType;
    }
    var found = try reader.lookup(request.kind, parent_id, request.name);
    if (request.expected_collation) |expected| {
        const resource = found orelse return error.CatalogGenerationChanged;
        var record = try @import("collations.zig").Record.decode(alloc, resource.source_json);
        defer record.deinit();
        if (!expected.eql(record.value.reference)) return error.CatalogGenerationChanged;
    }
    if (found == null and request.kind == .table and parent_id == default_namespace_id and request.action != .create) {
        if (try reader.physicalByName(request.name)) |table| if (try reader.byId(.table, table.id) == null) {
            found = .{ .kind = .table, .id = table.id, .parent_id = default_namespace_id, .name = table.name, .storage_name = table.name };
        };
    }
    if (found) |resource| if (resource.sql_temporary_owner) |owner| {
        if (request.sql_temporary_owner == null or !owner.eql(request.sql_temporary_owner.?)) return error.SqlTemporaryRelationNotOwned;
    } else if (request.sql_temporary_owner != null) return error.SqlTemporaryRelationNotOwned;
    if (request.expected_resource_id) |expected| {
        if (request.action == .create) return error.InvalidCatalogMutation;
        if ((if (found) |resource| resource.id else 0) != expected) return error.CatalogGenerationChanged;
    }
    if (request.expected_tablespace_id != null and (request.tablespace == null or
        (request.action != .create and (request.action != .set_tablespace or request.expected_resource_id == null)))) return error.InvalidCatalogMutation;
    var upserts = std.ArrayListUnmanaged(Resource).empty;
    defer upserts.deinit(alloc);
    var removes = std.ArrayListUnmanaged(Resource).empty;
    defer removes.deinit(alloc);
    var next_id = next;
    var collation_json: ?[]u8 = null;
    errdefer if (collation_json) |bytes| alloc.free(bytes);
    var graph_tables: []GraphTableBinding = &.{};
    errdefer alloc.free(graph_tables);
    var graph_indexes: []GraphIndexBinding = &.{};
    errdefer alloc.free(graph_indexes);
    switch (request.action) {
        .alter => unreachable,
        .comment => {
            var updated = found orelse return if (request.kind == .database) error.DatabaseNotFound else error.NamespaceNotFound;
            updated.description = if (request.description) |value| if (value.len != 0) value else null else null;
            try upserts.append(alloc, updated);
        },
        .create, .set_definition => {
            const replacing = request.action == .set_definition;
            if (!replacing and found != null) return error.CatalogAlreadyExists;
            if (replacing) {
                const existing = found orelse return error.CatalogNotFound;
                if (existing.graph_revision != request.expected_graph_revision.?) return error.CatalogGenerationChanged;
            }
            if (!replacing and request.kind == .table and try reader.lookup(.view, parent_id, request.name) != null) return error.CatalogAlreadyExists;
            if (!replacing and request.kind == .table and try reader.lookup(.sequence, parent_id, request.name) != null) return error.CatalogAlreadyExists;
            if (request.new_name != null) return error.InvalidCatalogMutation;
            const binding = if (request.tablespace) |name| blk: {
                const space = try reader.lookup(.tablespace, 0, name);
                if (request.expected_tablespace_id) |id| if ((if (space) |destination| destination.id else 0) != id) return error.CatalogGenerationChanged;
                break :blk (space orelse return error.TablespaceNotFound).id;
            } else 0;
            if (request.kind == .tablespace and binding != 0) return error.InvalidCatalogMutation;
            var resource: Resource = if (replacing) found.? else .{ .sql_temporary_owner = request.sql_temporary_owner, .sql_owner = request.sql_owner, .native_service = request.native_service, .kind = request.kind, .id = next_id, .parent_id = parent_id, .name = request.name, .tablespace_id = binding, .placement_policy = request.placement_policy, .location_json = request.location_json, .source_json = request.source_json };
            if (replacing) {
                resource.graph_revision = std.math.add(u64, resource.graph_revision, 1) catch return error.CatalogIdExhausted;
                resource.source_json = request.source_json;
            }
            if (request.kind == .collation) {
                if (binding != 0 or resource.id == 0) return error.InvalidCatalogMutation;
                var parsed_create = try @import("collations.zig").Create.decode(alloc, request.source_json);
                defer parsed_create.deinit();
                const declared = parsed_create.value;
                const namespace = (try reader.byId(.namespace, parent_id)) orelse return error.NamespaceNotFound;
                if (declared.expected_namespace_id != namespace.id or declared.expected_database_id != namespace.parent_id) return error.CatalogGenerationChanged;
                const record: @import("collations.zig").Record = .{
                    .reference = .{ .id = resource.id, .namespace_id = parent_id, .database_id = namespace.parent_id, .origin_id = declared.origin_id, .generation = 1 },
                    .definition = declared.definition,
                };
                collation_json = try record.encode(alloc);
                resource.source_json = collation_json.?;
            }
            if (request.kind == .graph) {
                var region = std.heap.ArenaAllocator.init(alloc);
                defer region.deinit();
                const graph = try @import("cypher").catalog.parseDefinition(region.allocator(), request.name, resource.id, resource.graph_revision, request.source_json);
                graph_tables = try alloc.alloc(GraphTableBinding, graph.labels.len);
                for (graph.labels, graph_tables, 0..) |label, *out, i| {
                    // Dots never qualify a string; scoped tables use a target object.
                    try validateTableName(label.table);
                    try validateName(label.database);
                    try validateName(label.namespace);
                    const namespace = try reader.namespaceFor(label.database, label.namespace);
                    if (try reader.lookup(.table, namespace.id, label.table)) |table| {
                        out.* = .{ .label_index = @intCast(i), .table_id = table.id, .storage_name = table.storage_name };
                    } else {
                        if (namespace.id != default_namespace_id) return error.TableNotFound;
                        const table = (try reader.physicalByName(label.table)) orelse return error.TableNotFound;
                        if (try reader.byId(.table, table.id) != null) return error.TableNotFound;
                        out.* = .{ .label_index = @intCast(i), .table_id = table.id, .storage_name = table.name };
                    }
                    const physical = (try reader.physicalById(out.table_id)) orelse return error.TableNotFound;
                    if (out.table_id == 0 or !std.mem.eql(u8, physical.name, out.storage_name)) return error.CatalogGenerationChanged;
                }
                resource.graph_tables = graph_tables;
                graph_indexes = try alloc.alloc(GraphIndexBinding, graph.relationships.len);
                for (graph.relationships, graph_indexes, 0..) |mapping, *out, i| {
                    var source_id: u64 = 0;
                    for (graph.labels, graph_tables) |label, physical| if (std.mem.eql(u8, label.name, mapping.source_label)) {
                        source_id = physical.table_id;
                        break;
                    };
                    const identity = (try reader.graphIndexIdentity(source_id, mapping.index)) orelse return error.IndexNotFound;
                    if (identity.incarnation == 0 or identity.config_hash == 0) return error.CatalogGenerationChanged;
                    out.* = .{ .mapping_index = @intCast(i), .identity = identity };
                }
                resource.graph_indexes = graph_indexes;
                var validation_arena = std.heap.ArenaAllocator.init(alloc);
                defer validation_arena.deinit();
                const validation_alloc = validation_arena.allocator();
                var executable = try graphForExecution(validation_alloc, resource);
                const mappings = try validation_alloc.dupe(@TypeOf(executable.relationships[0]), executable.relationships);
                executable.relationships = mappings;
                for (mappings) |*mapping| {
                    const label = executable.label(mapping.source_label) orelse return error.InvalidCatalogRecord;
                    mapping.index = try reader.graphIndexName(label.table_id, mapping.index);
                }
                executable.validate() catch return error.InvalidCatalogMutation;
            }
            if (request.kind == .table) {
                if (request.table_id == 0 or request.storage_name.len == 0) return error.InvalidCatalogMutation;
                if (try reader.byId(.table, request.table_id) != null or try reader.bindingForStorage(request.storage_name) != null or
                    try reader.physicalById(request.table_id) != null or try reader.physicalByName(request.storage_name) != null) return error.CatalogAlreadyExists;
                if (parent_id == default_namespace_id) if (try reader.physicalByName(request.name)) |table| {
                    if (try reader.byId(.table, table.id) == null) return error.CatalogAlreadyExists;
                };
                if (assign_sql_oid) {
                    next_id = try nextRelationOid(reader, next_id);
                    resource.sql_relation_id = next_id;
                }
                resource.id = request.table_id;
                resource.storage_name = request.storage_name;
            }
            if (!replacing) next_id = std.math.add(u64, next_id, 1) catch return error.CatalogIdExhausted;
            try upserts.append(alloc, resource);
            if (request.kind == .database) {
                try upserts.append(alloc, .{ .kind = .namespace, .id = next_id, .parent_id = resource.id, .name = default_namespace_name });
                next_id = std.math.add(u64, next_id, 1) catch return error.CatalogIdExhausted;
            }
        },
        .drop, .rename, .set_tablespace => {
            const existing = found orelse return error.CatalogNotFound;
            if (existing.native_service != request.native_service) return error.Forbidden;
            if (request.action == .set_tablespace) {
                if (existing.kind == .tablespace or request.new_name != null) return error.InvalidCatalogMutation;
                var updated = existing;
                updated.tablespace_id = if (request.tablespace) |name| blk: {
                    const destination = try reader.lookup(.tablespace, 0, name);
                    if (request.expected_tablespace_id) |id| if ((if (destination) |space| space.id else 0) != id) return error.CatalogGenerationChanged;
                    break :blk (destination orelse return error.TablespaceNotFound).id;
                } else 0;
                try upserts.append(alloc, updated);
            } else {
                if ((existing.kind == .database and existing.id == default_database_id) or (existing.kind == .namespace and existing.id == default_namespace_id)) return error.ProtectedCatalogResource;
                if (request.action == .rename) {
                    const name = request.new_name orelse return error.InvalidCatalogMutation;
                    if (existing.kind == .table and try reader.lookup(.view, parent_id, name) != null) return error.CatalogAlreadyExists;
                    if (existing.kind == .table and try reader.lookup(.sequence, parent_id, name) != null) return error.CatalogAlreadyExists;
                    if (try reader.lookup(existing.kind, parent_id, name)) |other| if (other.id != existing.id) return error.CatalogAlreadyExists;
                    if (existing.kind == .table and parent_id == default_namespace_id) if (try reader.physicalByName(name)) |table| {
                        if (try reader.byId(.table, table.id) == null) return error.CatalogAlreadyExists;
                    };
                    var updated = existing;
                    updated.name = name;
                    try upserts.append(alloc, updated);
                } else {
                    switch (existing.kind) {
                        .database => {
                            if ((try reader.children(.extension, existing.id, 1)).len != 0 or (try reader.children(.cast, existing.id, 1)).len != 0 or
                                (try reader.children(.publication, existing.id, 1)).len != 0 or (try reader.children(.subscription, existing.id, 1)).len != 0) return error.DatabaseNotEmpty;
                            const namespaces = try reader.children(.namespace, existing.id, 0);
                            for (namespaces) |namespace| {
                                if ((try reader.children(.table, namespace.id, 1)).len != 0) return error.DatabaseNotEmpty;
                                if ((try reader.children(.view, namespace.id, 1)).len != 0) return error.DatabaseNotEmpty;
                                if ((try reader.children(.sequence, namespace.id, 1)).len != 0) return error.DatabaseNotEmpty;
                                if ((try reader.children(.routine, namespace.id, 1)).len != 0 or (try reader.children(.named_type, namespace.id, 1)).len != 0 or (try reader.children(.collation, namespace.id, 1)).len != 0) return error.DatabaseNotEmpty;
                                try removes.append(alloc, namespace);
                            }
                        },
                        .namespace => {
                            if ((try reader.children(.table, existing.id, 1)).len != 0 or
                                (try reader.children(.view, existing.id, 1)).len != 0 or
                                (try reader.children(.sequence, existing.id, 1)).len != 0 or
                                (try reader.children(.routine, existing.id, 1)).len != 0 or (try reader.children(.named_type, existing.id, 1)).len != 0 or (try reader.children(.collation, existing.id, 1)).len != 0) return error.NamespaceNotEmpty;
                        },
                        .tablespace => if (try reader.tablespaceInUse(existing.id)) return error.TablespaceInUse,
                        .query_source, .graph => {},
                        .collation => {
                            const Reader = if (@typeInfo(@TypeOf(reader)) == .pointer) @typeInfo(@TypeOf(reader)).pointer.child else @TypeOf(reader);
                            if (!@hasDecl(Reader, "collationInUse")) return error.CatalogRoutineAdmissionRequired;
                            if (try reader.collationInUse(existing.id)) return error.SqlDependentCollation;
                        },
                        .view, .sequence, .routine, .cast, .named_type, .role, .extension, .publication, .subscription => unreachable,
                        .table => {
                            if (!dropping_table) return error.CatalogTableTopologyRequired;
                            if (request.table_id != existing.id or !std.mem.eql(u8, request.storage_name, existing.storage_name)) return error.CatalogGenerationChanged;
                        },
                    }
                    try removes.append(alloc, existing);
                }
            }
        },
    }
    const owned_upserts = try upserts.toOwnedSlice(alloc);
    errdefer alloc.free(owned_upserts);
    return .{ .upserts = owned_upserts, .removes = try removes.toOwnedSlice(alloc), .next_id = next_id, .presentation_only = request.action == .comment, .owned_graph_tables = graph_tables, .owned_graph_indexes = graph_indexes, .owned_collation_json = collation_json };
}

/// Projection captured during admission and returned only after exact receipt
/// verification. Names here belong to this committed identity, never a later
/// lookup of a reusable name. Borrowed until serialized before proposal.
pub const MutationResult = struct {
    revision: u64,
    resource: ?Resource = null,
    database_name: ?[]const u8 = null,
    tablespace_name: ?[]const u8 = null,
};

pub fn mutationResult(reader: anytype, revision: u64, delta: Delta) !MutationResult {
    var result: MutationResult = .{ .revision = revision };
    if (delta.upserts.len == 0) return result;
    const resource = delta.upserts[0];
    result.resource = resource;
    if (resource.kind == .namespace) result.database_name = (try reader.byId(.database, resource.parent_id) orelse return error.InvalidCatalogRecord).name;
    if (resource.tablespace_id != 0) result.tablespace_name = (try reader.byId(.tablespace, resource.tablespace_id) orelse return error.InvalidCatalogRecord).name;
    return result;
}

/// In-memory adapter for pure planning tests and algorithm benchmarks.
/// Production readers use indexed physical identities and scoped children.
pub const MemoryReader = struct {
    index: *const StateIndex,
    tables: []const PhysicalTable,
    pub fn lookup(self: @This(), kind: Kind, parent: u64, name: []const u8) !?Resource {
        return self.index.find(kind, parent, name);
    }
    pub fn byId(self: @This(), kind: Kind, id: u64) !?Resource {
        return self.index.byId(kind, id);
    }
    pub fn tableByLogicalRelationId(self: @This(), id: u64) !?Resource {
        return self.index.tableByLogicalRelationId(id);
    }
    pub fn namespaceFor(self: @This(), database: []const u8, namespace: []const u8) !Resource {
        return self.index.namespaceFor(database, namespace);
    }
    pub fn children(self: @This(), kind: Kind, parent: u64, limit: usize) ![]const Resource {
        const rows = self.index.list(kind, parent);
        return if (limit == 0) rows else rows[0..@min(rows.len, limit)];
    }
    pub fn physicalByName(self: @This(), name: []const u8) !?PhysicalTable {
        for (self.tables) |table| if (std.mem.eql(u8, name, table.name)) return table;
        return null;
    }
    pub fn physicalById(self: @This(), id: u64) !?PhysicalTable {
        for (self.tables) |table| if (id == table.id) return table;
        return null;
    }
    pub fn graphIndexName(self: @This(), table_id: u64, index_name: []const u8) ![]const u8 {
        const table = (try self.physicalById(table_id)) orelse return error.TableNotFound;
        for (table.graph_indexes) |index| if (std.mem.eql(u8, index.name, index_name)) return index.concrete_name orelse index.name;
        return error.IndexNotFound;
    }
    pub fn graphIndexIdentity(self: @This(), table_id: u64, index_name: []const u8) !?@import("cypher").catalog.IndexIdentity {
        const table = (try self.physicalById(table_id)) orelse return null;
        for (table.graph_indexes) |index| if (std.mem.eql(u8, index.name, index_name)) return index.identity;
        return null;
    }
    pub fn bindingForStorage(self: @This(), name: []const u8) !?Resource {
        return self.index.storage_names.get(name);
    }
    pub fn tablespaceInUse(self: @This(), id: u64) !bool {
        return self.index.tablespace_users.contains(id);
    }
};

pub fn plan(alloc: std.mem.Allocator, state: State, request: Mutation, tables: []const PhysicalTable) !Delta {
    var index = try StateIndex.init(alloc, state);
    defer index.deinit(alloc);
    return planWithReader(alloc, MemoryReader{ .index = &index, .tables = tables }, state.next_id, request);
}

fn planSqlOids(alloc: std.mem.Allocator, state: State, request: Mutation, tables: []const PhysicalTable) !Delta {
    var index = try StateIndex.init(alloc, state);
    defer index.deinit(alloc);
    return planWithTopologyAndSqlOids(alloc, MemoryReader{ .index = &index, .tables = tables }, state.next_id, request, false, true);
}

pub fn hasBinding(state: State, id: u64) bool {
    return state.byId(.table, id) != null;
}

pub fn validateName(name: []const u8) !void {
    if (name.len == 0 or name.len > max_name_bytes) return error.InvalidCatalogName;
    // One unambiguous spelling across HTTP, CLI, authorization and future SQL.
    // Dots delimit catalog components; ':' is reserved for physical resources.
    if (!std.ascii.isAlphabetic(name[0]) and name[0] != '_') return error.InvalidCatalogName;
    for (name[1..]) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.InvalidCatalogName;
}

test "sequence catalog namespace resources cannot impersonate tables or bypass native admission" {
    const a = std.testing.allocator;
    const descriptor = try @import("sequences.zig").Descriptor.init(7, .{});
    const bytes = try descriptor.encode(a);
    defer a.free(bytes);
    const rows = [_]Resource{
        .{ .kind = .namespace, .id = 3, .parent_id = default_database_id, .name = "tenant" },
        .{ .kind = .sequence, .id = 7, .parent_id = 3, .name = "counter", .source_json = bytes },
    };
    const state: State = .{ .revision = 1, .resources = &rows, .next_id = 8 };
    var index = try StateIndex.init(a, state);
    defer index.deinit(a);
    try std.testing.expect(index.find(.sequence, 3, "counter") != null);
    try std.testing.expect(index.find(.table, 3, "counter") == null);
    for ([_]Action{ .create, .alter, .rename, .drop }) |action|
        try std.testing.expectError(error.CatalogSequenceAdmissionRequired, plan(a, state, .{ .action = action, .kind = .sequence, .namespace = "tenant", .name = "counter" }, &.{}));
    try std.testing.expectError(error.CatalogAlreadyExists, plan(a, state, .{ .action = .create, .kind = .table, .namespace = "tenant", .name = "counter", .table_id = 42, .storage_name = "table:42" }, &.{}));
    try std.testing.expectError(error.NamespaceNotEmpty, plan(a, state, .{ .action = .drop, .kind = .namespace, .name = "tenant" }, &.{}));
    var conflict = [_]Resource{ rows[1], .{ .kind = .table, .id = 42, .parent_id = 3, .name = "counter", .storage_name = "table:42" }, rows[0] };
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, .{ .next_id = 8, .resources = &conflict }));
    std.mem.swap(Resource, &conflict[0], &conflict[1]);
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, .{ .next_id = 8, .resources = &conflict }));
}

test "SQL view catalog namespace ownership blocks generic view writes and conflicting table names" {
    const a = std.testing.allocator;
    // Ownership-only fixtures; opaque view definitions are admitted separately.
    const rows = [_]Resource{
        .{ .kind = .view, .id = 3, .parent_id = default_namespace_id, .name = "stored" },
        .{ .kind = .table, .id = 7, .parent_id = default_namespace_id, .name = "rows", .storage_name = "table:7" },
    };
    const state: State = .{ .resources = &rows, .next_id = 8 };
    try std.testing.expectError(error.CatalogViewAdmissionRequired, plan(a, state, .{ .action = .create, .kind = .view, .name = "new" }, &.{}));
    try std.testing.expectError(error.CatalogAlreadyExists, plan(a, state, .{ .action = .create, .kind = .table, .name = "stored", .table_id = 8, .storage_name = "table:8" }, &.{}));
    try std.testing.expectError(error.CatalogAlreadyExists, plan(a, state, .{ .action = .rename, .kind = .table, .name = "rows", .new_name = "stored" }, &.{}));
    const scoped = [_]Resource{
        .{ .kind = .database, .id = 5, .name = "warehouse" },
        .{ .kind = .namespace, .id = 4, .parent_id = 5, .name = "app" },
        .{ .kind = .view, .id = 3, .parent_id = 4, .name = "stored" },
    };
    try std.testing.expectError(error.NamespaceNotEmpty, plan(a, .{ .resources = &scoped, .next_id = 8 }, .{ .action = .drop, .kind = .namespace, .name = "app", .database = "warehouse" }, &.{}));
    try std.testing.expectError(error.DatabaseNotEmpty, plan(a, .{ .resources = &scoped, .next_id = 8 }, .{ .action = .drop, .kind = .database, .name = "warehouse" }, &.{}));
    var conflicting = rows;
    conflicting[1].name = "stored";
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, .{ .resources = &conflicting }));
}

test "catalog rename preserves IDs and tablespace binding inheritance" {
    const alloc = std.testing.allocator;
    const resources = [_]Resource{
        .{ .kind = .database, .id = 3, .name = "analytics", .tablespace_id = 8 },
        .{ .kind = .namespace, .id = 4, .parent_id = 3, .name = "public" },
        .{ .kind = .tablespace, .id = 8, .name = "hot", .placement_policy = .{ .placement_role = "hot", .desired_replica_count = 3 } },
        .{ .kind = .table, .id = 42, .parent_id = 4, .name = "events", .storage_name = "table:42" },
    };
    const state: State = .{ .resources = &resources, .next_id = 9 };
    const cases = [_]struct { kind: Kind, name: []const u8, new_name: []const u8, id: u64 }{
        .{ .kind = .database, .name = "analytics", .new_name = "reports", .id = 3 },
        .{ .kind = .namespace, .name = "public", .new_name = "serving", .id = 4 },
        .{ .kind = .tablespace, .name = "hot", .new_name = "fast", .id = 8 },
        .{ .kind = .table, .name = "events", .new_name = "logs", .id = 42 },
    };
    for (cases) |case| {
        var delta = try plan(alloc, state, .{ .action = .rename, .kind = case.kind, .name = case.name, .new_name = case.new_name, .database = "analytics" }, &.{});
        defer delta.deinit(alloc);
        try std.testing.expectEqual(case.id, delta.upserts[0].id);
        try std.testing.expectEqualStrings(case.new_name, delta.upserts[0].name);
        if (case.kind == .table) try std.testing.expectEqualStrings("table:42", delta.upserts[0].storage_name);
    }
    try std.testing.expectEqual(@as(u64, 8), (try state.effectiveTablespace(resources[1], 0)).?.id);
    try std.testing.expectError(error.TablespaceInUse, plan(alloc, state, .{ .action = .drop, .kind = .tablespace, .name = "hot" }, &.{}));
    try std.testing.expectError(error.DatabaseNotEmpty, plan(alloc, state, .{ .action = .drop, .kind = .database, .name = "analytics" }, &.{}));
    try std.testing.expectError(error.NamespaceNotEmpty, plan(alloc, state, .{ .action = .drop, .kind = .namespace, .database = "analytics", .name = "public" }, &.{}));
}

test "catalog names and placement policies reject ambiguous or invalid input" {
    for ([_][]const u8{ "", ".", "a.b", "a/b", "a%2fb", "a:b", "../x", "1bad" }) |name| try std.testing.expectError(error.InvalidCatalogName, validateName(name));
    try validateName("tenant-west");
    try std.testing.expectError(error.InvalidTablespacePlacementPolicy, (PlacementPolicy{ .desired_replica_count = 0 }).validate());
    try std.testing.expectError(error.ProtectedCatalogResource, plan(std.testing.allocator, .{}, .{ .action = .rename, .kind = .database, .name = "default", .new_name = "other" }, &.{}));
}

pub const Request = struct {
    mutation: Mutation,
    /// Ingress pins the first visible owner before authorization. Metadata
    /// validates this exact identity in its admission transaction; unrelated
    /// catalog revisions cannot invalidate an unchanged table binding.
    binding_guard: ?RelationMutationGuard = null,
    create_table_json: ?[]const u8 = null,
    /// Trusted ingress allocates identity before sealing durable destinations.
    physical_name: ?[]const u8 = null,
    /// Trusted SQL compiler provenance; not a public schema JSON attribute.
    generated_constraint_names: []const []const u8 = &.{},
    column_sequences: []const @import("column_sequences.zig").Creation = &.{},
    /// Definition reads used by CREATE share the destination's atomic commit.
    creation_sources: []const RelationMutationGuard = &.{},
    /// Copy native column annotations at the same linearization point as CREATE.
    creation_comment_sources: []const u64 = &.{},
    creation_object_comments: []const object_annotations.Copy = &.{},
    creation_revision: ?u64 = null,
    collation_revision: ?u64 = null,

    pub fn validateBinding(self: Request) !void {
        if (self.collation_revision != null and self.mutation.kind != .collation) return error.InvalidCatalogMutation;
        try validateCreationSources(self.creation_sources);
        try validateCreationCommentSources(self.creation_sources, self.creation_comment_sources);
        try validateCreationObjectComments(self.creation_sources, self.creation_object_comments);
        if ((self.creation_sources.len == 0) != (self.creation_revision == null)) return error.InvalidCatalogMutation;
        if (self.creation_sources.len != 0 and (self.mutation.kind != .table or self.mutation.action != .create or self.binding_guard != null)) return error.InvalidCatalogMutation;
        const guard = self.binding_guard orelse return;
        try guard.validate();
        if (self.mutation.kind != .table or guard.owner.kind != .table or guard.hasDefinitionIntent() or
            (self.mutation.action != .drop and self.mutation.action != .rename and self.mutation.action != .set_tablespace) or
            !std.mem.eql(u8, self.mutation.database, guard.target.database) or
            !std.mem.eql(u8, self.mutation.namespace, guard.target.namespace) or
            !std.mem.eql(u8, self.mutation.name, guard.target.name) or
            !std.mem.eql(u8, self.mutation.name, guard.logical_table)) return error.InvalidCatalogMutation;
    }

    pub fn jsonStringify(self: Request, writer: anytype) !void {
        if (self.collation_revision != null) return writer.write(.{ .mutation = self.mutation, .collation_revision = self.collation_revision });
        if (self.creation_object_comments.len != 0) return writer.write(.{ .mutation = self.mutation, .binding_guard = self.binding_guard, .create_table_json = self.create_table_json, .physical_name = self.physical_name, .generated_constraint_names = self.generated_constraint_names, .column_sequences = self.column_sequences, .creation_sources = self.creation_sources, .creation_comment_sources = self.creation_comment_sources, .creation_object_comments = self.creation_object_comments, .creation_revision = self.creation_revision });
        if (self.creation_sources.len != 0) return writer.write(.{ .mutation = self.mutation, .binding_guard = self.binding_guard, .create_table_json = self.create_table_json, .physical_name = self.physical_name, .generated_constraint_names = self.generated_constraint_names, .column_sequences = self.column_sequences, .creation_sources = self.creation_sources, .creation_comment_sources = self.creation_comment_sources, .creation_revision = self.creation_revision });
        if (self.binding_guard != null) return writer.write(.{ .mutation = self.mutation, .binding_guard = self.binding_guard, .create_table_json = self.create_table_json, .physical_name = self.physical_name, .generated_constraint_names = self.generated_constraint_names, .column_sequences = self.column_sequences });
        if (self.column_sequences.len != 0) return writer.write(.{ .mutation = self.mutation, .create_table_json = self.create_table_json, .physical_name = self.physical_name, .generated_constraint_names = self.generated_constraint_names, .column_sequences = self.column_sequences });
        if (self.generated_constraint_names.len == 0) return writer.write(.{ .mutation = self.mutation, .create_table_json = self.create_table_json, .physical_name = self.physical_name });
        try writer.write(.{ .mutation = self.mutation, .create_table_json = self.create_table_json, .physical_name = self.physical_name, .generated_constraint_names = self.generated_constraint_names });
    }
};

/// Relation names share a namespace with tables, indexes and constraint indexes.
/// Resolution never guesses a table owner from a schema inventory scan.
pub const RelationTarget = struct {
    database: []const u8 = default_database_name,
    namespace: []const u8 = default_namespace_name,
    name: []const u8,

    pub fn validate(self: @This()) !void {
        try validateName(self.database);
        try validateName(self.namespace);
        try (@import("relation_names.zig").Key{ .namespace_id = 1, .name = self.name }).validate();
    }
};

pub const ResolvedRelation = struct {
    owner: @import("relation_names.zig").Owner,
    table: ResolvedTable,
    /// Logical table name in the requested namespace, captured with ownership.
    /// The physical routing name is never substituted for authorization.
    logical_table: []const u8,

    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        self.table.deinit(alloc);
        alloc.free(self.logical_table);
    }
};

/// Retain the authorized logical owner through the write transaction. Source
/// revisions are not CAS preconditions: independent DDL must not conflict.
/// A small definition read set, independent of target-name mutation authority.
/// No name scan or user-supplied physical layout can establish these owners.
pub fn validateCreationSources(sources: []const RelationMutationGuard) !void {
    if (sources.len > 16) return error.CatalogCommandTooLarge;
    for (sources, 0..) |source, index| {
        try source.validate();
        if (source.owner.kind != .table or source.hasDefinitionIntent() or !std.mem.eql(u8, source.target.name, source.logical_table)) return error.InvalidCatalogMutation;
        for (sources[0..index]) |prior| if (prior.owner.table_id == source.owner.table_id) return error.InvalidCatalogMutation;
    }
}

/// Comment sources are a subset of the authenticated immutable definition read
/// set. Names, row data and arbitrary catalog IDs cannot authorize a copy.
pub fn validateCreationObjectComments(sources: []const RelationMutationGuard, copies: []const object_annotations.Copy) !void {
    if (copies.len > object_annotations.max_objects) return error.InvalidCatalogMutation;
    for (copies) |copy| {
        try copy.validate();
        const found = for (sources) |source| {
            if (source.owner.table_id == copy.source_table_id) break true;
        } else false;
        if (!found) return error.InvalidCatalogMutation;
    }
}

pub fn validateCreationCommentSources(sources: []const RelationMutationGuard, comments: []const u64) !void {
    if (comments.len > sources.len) return error.InvalidCatalogMutation;
    for (comments, 0..) |id, index| {
        if (id == 0) return error.InvalidCatalogMutation;
        for (comments[0..index]) |prior| if (prior == id) return error.InvalidCatalogMutation;
        const found = for (sources) |source| {
            if (source.owner.table_id == id) break true;
        } else false;
        if (!found) return error.InvalidCatalogMutation;
    }
}

pub const ObjectAnnotationRead = struct {
    guard: RelationMutationGuard,
    key: object_annotations.Key,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        try self.key.validate();
        if (self.guard.hasDefinitionIntent()) return error.InvalidCatalogMutation;
        switch (self.guard.owner.kind) {
            .table => {},
            .index, .constraint_index => if (self.key.kind != .index or !std.mem.eql(u8, self.key.name, self.guard.target.name)) return error.InvalidCatalogMutation,
            else => return error.InvalidCatalogMutation,
        }
    }
};

pub const RelationMutationGuard = struct {
    target: RelationTarget,
    logical_table: []const u8,
    owner: @import("relation_names.zig").Owner,
    incarnation: [16]u8,
    constraint_name_admission: ?@import("constraint_names.zig").Admission = null,
    object_renames: []const object_annotations.Rename = &.{},

    /// Check the logical table binding directly. Index names use their registry claim.
    qualified_table: bool = false,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const omit = if (comptime std.mem.eql(u8, field, "qualified_table"))
                !self.qualified_table
            else if (comptime std.mem.eql(u8, field, "constraint_name_admission"))
                self.constraint_name_admission == null
            else if (comptime std.mem.eql(u8, field, "object_renames"))
                self.object_renames.len == 0
            else
                false;
            if (!omit) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    pub fn hasDefinitionIntent(self: @This()) bool {
        return self.constraint_name_admission != null or self.object_renames.len != 0;
    }

    pub fn validate(self: @This()) !void {
        try self.target.validate();
        try (Target{ .database = self.target.database, .namespace = self.target.namespace, .table = self.logical_table }).validate();
        try self.owner.validate();
        if (self.qualified_table and (self.owner.kind != .table or !std.mem.eql(u8, self.target.name, self.logical_table))) return error.InvalidCatalogMutation;
        if (self.owner.phase != .active or (!self.qualified_table and std.mem.allEqual(u8, &self.incarnation, 0))) return error.InvalidCatalogMutation;
        try object_annotations.validateSingleRename(self.object_renames);
        if (self.object_renames.len != 0 and (self.owner.kind != .table or self.constraint_name_admission != null or !std.mem.eql(u8, self.target.name, self.logical_table))) return error.InvalidCatalogMutation;
        if (self.constraint_name_admission) |admission| {
            // One additive ALTER constraint fits the existing bounded guard
            // frame. Multi-action DDL requires its own bounded plan contract.
            if (self.owner.kind != .table or !std.mem.eql(u8, self.target.name, self.logical_table) or
                admission.namespace_id == 0 or admission.names.len != 1) return error.InvalidCatalogMutation;
            const name = admission.names[0].name;
            if (name.len == 0 or name.len > @import("constraint_names.zig").max_name_bytes or
                std.mem.indexOfScalar(u8, name, 0) != null or !std.unicode.utf8ValidateSlice(name)) return error.InvalidCatalogMutation;
        }
    }

    pub fn deinitOwned(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.target.database);
        alloc.free(self.target.namespace);
        alloc.free(self.target.name);
        alloc.free(self.logical_table);
        if (self.constraint_name_admission) |*admission| admission.deinitOwned(alloc);
        object_annotations.freeRenames(alloc, self.object_renames);
        self.* = undefined;
    }

    pub fn clone(self: @This(), alloc: std.mem.Allocator) !@This() {
        try self.validate();
        const database = try alloc.dupe(u8, self.target.database);
        errdefer alloc.free(database);
        const namespace = try alloc.dupe(u8, self.target.namespace);
        errdefer alloc.free(namespace);
        const name = try alloc.dupe(u8, self.target.name);
        errdefer alloc.free(name);
        const logical_table = try alloc.dupe(u8, self.logical_table);
        errdefer alloc.free(logical_table);
        const renames = try object_annotations.cloneRenames(alloc, self.object_renames);
        errdefer object_annotations.freeRenames(alloc, renames);
        const admission = if (self.constraint_name_admission) |value| try value.dupe(alloc) else null;
        return .{ .target = .{ .database = database, .namespace = namespace, .name = name }, .logical_table = logical_table, .owner = self.owner, .incarnation = self.incarnation, .qualified_table = self.qualified_table, .constraint_name_admission = admission, .object_renames = renames };
    }
};

fn relationGuardOwnershipCase(a: std.mem.Allocator) !void {
    const guard: RelationMutationGuard = .{
        .target = .{ .name = "items" },
        .logical_table = "items",
        .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table },
        .incarnation = @splat(1),
        .constraint_name_admission = .{ .namespace_id = 2, .names = &.{.{ .name = "items_id_check", .kind = .check }} },
    };
    var owned = try guard.clone(a);
    defer owned.deinitOwned(a);
    try std.testing.expect(owned.constraint_name_admission.?.names.ptr != guard.constraint_name_admission.?.names.ptr);
    try std.testing.expect(owned.constraint_name_admission.?.names[0].name.ptr != guard.constraint_name_admission.?.names[0].name.ptr);
    const bytes = try std.json.Stringify.valueAlloc(a, owned, .{});
    defer a.free(bytes);
    var parsed = try record_reader.parseFromSlice(RelationMutationGuard, a, bytes, .{});
    defer parsed.deinit();
    try parsed.value.validate();
    try std.testing.expectEqualStrings("items_id_check", parsed.value.constraint_name_admission.?.names[0].name);
}

test "system catalog relation guard owns additive name predicates across decoding and allocation faults" {
    try relationGuardOwnershipCase(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, relationGuardOwnershipCase, .{});
}

test "system catalog relation guard preserves legacy JSON and rejects oversized additive proofs" {
    const a = std.testing.allocator;
    var guard: RelationMutationGuard = .{
        .target = .{ .name = "items" },
        .logical_table = "items",
        .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table },
        .incarnation = @splat(1),
    };
    const legacy = try std.json.Stringify.valueAlloc(a, .{ .target = guard.target, .logical_table = guard.logical_table, .owner = guard.owner, .incarnation = guard.incarnation }, .{});
    defer a.free(legacy);
    const bytes = try std.json.Stringify.valueAlloc(a, guard, .{});
    defer a.free(bytes);
    try std.testing.expectEqualStrings(legacy, bytes);
    const selected = @import("constraint_names.zig").Selected{ .name = "items_id_check", .kind = .check };
    guard.constraint_name_admission = .{ .namespace_id = 2, .names = &.{ selected, selected } };
    try std.testing.expectError(error.InvalidCatalogMutation, guard.validate());
    guard.constraint_name_admission = .{ .namespace_id = 2, .names = &.{selected} };
    guard.owner.kind = .index;
    try std.testing.expectError(error.InvalidCatalogMutation, guard.validate());
}

pub const ConstraintNamePrepareRequest = struct {
    guard: RelationMutationGuard,
    fragment_json: []const u8,
    generated_name: []const u8,
};

pub const ConstraintNamePreparation = union(enum) {
    create: struct { expected_revision: u64, namespace_id: u64, logical_name: []const u8, schema_json: []const u8, generated_names: []const []const u8 },
    addition: ConstraintNamePrepareRequest,
};

pub const ConstraintNamePrepared = struct {
    /// ALTER already owns its candidate; only CREATE needs normalized bytes.
    schema_json: ?[]const u8 = null,
    admission: @import("constraint_names.zig").Admission,
};

/// Read-only validation of an already selected name. Metadata loads the
/// predecessor itself; callers cannot substitute its physical definition.
pub const ConstraintNameCheck = struct {
    guard: RelationMutationGuard,
    schema_json: []const u8,
};

/// SQL distinguishes stored views from physical tables; a logical view must
/// never be represented by a fabricated table routing identity.
pub const SqlSourceLookup = union(enum) { name: Target, table_id: u64, view_id: u64, logical_relation_id: u64 };
pub const SqlSource = struct {
    target: Target,
    value: union(enum) {
        table: struct { binding: ResolvedTable, column_identities_json: ?[]const u8 = null },
        view: Resource,
    },

    pub fn deinit(self: SqlSource, alloc: std.mem.Allocator) void {
        alloc.free(self.target.database);
        alloc.free(self.target.namespace);
        alloc.free(self.target.table);
        switch (self.value) {
            .table => |value| {
                value.binding.deinit(alloc);
                if (value.column_identities_json) |bytes| alloc.free(bytes);
            },
            .view => |value| {
                alloc.free(value.name);
                alloc.free(value.storage_name);
                alloc.free(value.location_json);
                alloc.free(value.source_json);
                if (value.description) |description| alloc.free(description);
                if (value.placement_policy.placement_role) |bytes| alloc.free(bytes);
            },
        }
    }
};

/// Identity observed by the SQL binder. A null target denotes a named graph.
pub const CursorBinding = struct {
    target: ?Target = null,
    physical: []const u8,
    id: u64,
    version: u64,
};

pub const CursorPolicies = struct {
    digest: [32]u8,
    protected: bool,

    pub fn observe(hash: *std.crypto.hash.Blake3, protected: *bool, binding: CursorBinding, stamp: ?@import("policies.zig").PublicationStamp) !void {
        var encoded: [16]u8 = @splat(0);
        if (stamp) |value| {
            if (value.table_id != binding.id or value.schema_version != binding.version) return error.RowPolicyCatalogChanged;
            if (try value.servingAuthority()) |serving| {
                std.mem.writeInt(u64, encoded[0..8], serving.generation, .little);
                std.mem.writeInt(u64, encoded[8..16], serving.catalog_epoch, .little);
                protected.* = true;
            }
        }
        hash.update(&encoded);
    }
};
pub const CursorCatalogCut = struct { revision: u64, epoch: @import("relation_reconciliation.zig").Epoch };
/// Service-only decision about unfiltered reads. Return the physical ID
/// alongside each decision so reordered or incomplete replies fail closed.
pub const StoragePolicyStatus = struct {
    table_id: u64,
    inactive: bool,

    pub fn observe(table_id: u64, publication: ?@import("policies.zig").PublicationStamp) !StoragePolicyStatus {
        if (table_id == 0) return error.RowPolicyCatalogChanged;
        if (publication) |stamp| {
            if (stamp.table_id != table_id) return error.RowPolicyCatalogChanged;
            // Installation and serving transitions cannot authorize a whole
            // corpus. Withhold only this source on a valid transition. A
            // disable always has an active predecessor, even during handoff.
            switch (stamp.phase) {
                .pending_install, .serving_install, .serving_disable => {
                    try stamp.validateShape();
                    if (stamp.phase == .serving_disable and stamp.serving_generation == null)
                        return error.RowPolicyCatalogChanged;
                    return .{ .table_id = table_id, .inactive = false };
                },
                .active, .pending_disable, .disabled => {},
            }
            return .{ .table_id = table_id, .inactive = try stamp.servingAuthority() == null };
        }
        return .{ .table_id = table_id, .inactive = true };
    }
};

pub const ResolveMany = struct {
    sql_principal: ?@import("privileges.zig").Principal = null,
    sql_sources: []const SqlSourceLookup = &.{},
    cursor_catalog_cut: ?CursorCatalogCut = null,
    cursor_bindings: []const CursorBinding = &.{},
    targets: []const Target = &.{},
    /// Internal reverse lookup for dependency authorization and schema output.
    /// Captured with forward bindings in the same immutable catalog read.
    storage_names: []const []const u8 = &.{},
    include_query_definitions: bool = false,
    include_partition_families: bool = false,
    /// Opt-in indexed physical identities, aligned with storage_names.
    include_storage_bindings: bool = false,
    /// A service may observe policy status in the same transaction as
    /// reverse bindings. Only graph inputs also need their definitions.
    include_storage_policy_status: bool = false,
    storage_definition_ids: []const u64 = &.{},
    publication_database: ?[]const u8 = null,
    /// Request the tracked physical relation source cut alongside the logical
    /// revision. A missing epoch cannot validate a cached binding.
    include_source_epoch: bool = false,
    expected_revision: ?u64 = null,
    relations: []const RelationTarget = &.{},
    /// Name allocation may use an authoritative metadata cut without a
    /// published index-owner registry. It never authorizes schema mutation.
    name_allocation: bool = false,
    expected_relation_epoch: ?@import("relation_reconciliation.zig").Epoch = null,

    pub fn validateStoragePolicyRequest(self: @This()) !void {
        if (!self.include_storage_policy_status) {
            if (self.storage_definition_ids.len != 0) return error.InvalidCatalogMutation;
            return;
        }
        if (!self.include_storage_bindings or !self.include_source_epoch or
            self.storage_names.len == 0 or self.storage_names.len > 256 or
            self.storage_definition_ids.len > self.storage_names.len or
            self.sql_principal != null or self.sql_sources.len != 0 or self.cursor_catalog_cut != null or
            self.cursor_bindings.len != 0 or self.targets.len != 0 or self.include_query_definitions or
            self.include_partition_families or self.publication_database != null or self.relations.len != 0 or
            self.name_allocation or self.expected_relation_epoch != null) return error.InvalidCatalogMutation;
        for (self.storage_definition_ids, 0..) |id, index| {
            if (id == 0 or std.mem.indexOfScalar(u64, self.storage_definition_ids[0..index], id) != null)
                return error.InvalidCatalogMutation;
        }
    }

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        if (self.include_storage_policy_status or self.storage_definition_ids.len != 0) {
            self.validateStoragePolicyRequest() catch return error.WriteFailed;
            return jw.write(.{
                .storage_names = self.storage_names,
                .include_storage_bindings = true,
                .include_source_epoch = true,
                .include_storage_policy_status = true,
                .storage_definition_ids = self.storage_definition_ids,
                .expected_revision = self.expected_revision,
            });
        }
        if (self.include_partition_families) return jw.write(.{
            .include_partition_families = true,
            .include_query_definitions = self.include_query_definitions,
            .include_source_epoch = self.include_source_epoch,
            .relations = self.relations,
            .expected_relation_epoch = self.expected_relation_epoch,
            .expected_revision = self.expected_revision,
        });
        if (self.include_storage_bindings) return jw.write(.{ .sql_principal = self.sql_principal, .include_source_epoch = self.include_source_epoch, .targets = self.targets, .storage_names = self.storage_names, .include_query_definitions = self.include_query_definitions, .expected_revision = self.expected_revision, .relations = self.relations, .name_allocation = self.name_allocation, .expected_relation_epoch = self.expected_relation_epoch, .sql_sources = self.sql_sources, .include_storage_bindings = true });
        if (self.sql_principal != null) return jw.write(.{ .sql_principal = self.sql_principal, .include_source_epoch = self.include_source_epoch, .targets = self.targets, .storage_names = self.storage_names, .include_query_definitions = self.include_query_definitions, .expected_revision = self.expected_revision, .relations = self.relations, .name_allocation = self.name_allocation, .expected_relation_epoch = self.expected_relation_epoch, .sql_sources = self.sql_sources });
        if (self.sql_sources.len != 0) return jw.write(.{ .include_source_epoch = self.include_source_epoch, .targets = self.targets, .storage_names = self.storage_names, .include_query_definitions = self.include_query_definitions, .expected_revision = self.expected_revision, .relations = self.relations, .name_allocation = self.name_allocation, .expected_relation_epoch = self.expected_relation_epoch, .sql_sources = self.sql_sources });
        if (self.cursor_bindings.len != 0) {
            try jw.write(.{ .cursor_bindings = self.cursor_bindings, .cursor_catalog_cut = self.cursor_catalog_cut, .include_source_epoch = true, .expected_revision = self.expected_revision });
        } else if (self.publication_database != null) {
            try jw.write(.{ .targets = self.targets, .storage_names = self.storage_names, .include_query_definitions = self.include_query_definitions, .expected_revision = self.expected_revision, .relations = self.relations, .name_allocation = self.name_allocation, .expected_relation_epoch = self.expected_relation_epoch, .publication_database = self.publication_database, .include_source_epoch = self.include_source_epoch });
        } else if (self.include_source_epoch) {
            try jw.write(.{ .targets = self.targets, .storage_names = self.storage_names, .include_query_definitions = self.include_query_definitions, .include_source_epoch = true, .expected_revision = self.expected_revision, .relations = self.relations, .name_allocation = self.name_allocation, .expected_relation_epoch = self.expected_relation_epoch });
        } else if (self.relations.len != 0 or self.expected_relation_epoch != null) {
            try jw.write(.{ .targets = self.targets, .storage_names = self.storage_names, .include_query_definitions = self.include_query_definitions, .expected_revision = self.expected_revision, .relations = self.relations, .name_allocation = self.name_allocation, .expected_relation_epoch = self.expected_relation_epoch });
        } else {
            // Keep ordinary table resolution compatible with strict old peers.
            try jw.write(.{ .targets = self.targets, .storage_names = self.storage_names, .include_query_definitions = self.include_query_definitions, .expected_revision = self.expected_revision });
        }
    }
};

pub const PublicationCatalogCut = struct {
    metadata_group_id: u64,
    metadata_incarnation: [32]u8,
    database_id: u64,
    /// One storage-generation binding per forward target, from this read.
    bindings: []const ?[32]u8,
};

pub const ResolvedMany = struct {
    sql_authority: ?@import("privileges.zig").Authority = null,
    sql_sources: []const ?SqlSource = &.{},
    sql_sources_resolved: bool = false,
    revision: u64,
    tables: []const ?ResolvedTable,
    publication_cut: ?PublicationCatalogCut = null,
    logical_names: []const ?[]const u8 = &.{},
    storage_tables: []const ?ResolvedTable = &.{},
    storage_policy_status: []const ?StoragePolicyStatus = &.{},
    cursor_policies: ?CursorPolicies = null,
    /// Source observation for descriptor invalidation, independent of publication.
    source_epoch: ?@import("relation_reconciliation.zig").Epoch = null,
    /// Null means the receiver did not attest authoritative relation resolution.
    /// A missing field from an older peer must never prove name absence.
    relation_epoch: ?@import("relation_reconciliation.zig").Epoch = null,
    relations: []const ?ResolvedRelation = &.{},
    /// These owners attest name occupancy only, not index publication.
    relation_names_only: bool = false,

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        if (self.publication_cut != null) {
            return jw.write(.{ .revision = self.revision, .tables = self.tables, .publication_cut = self.publication_cut, .logical_names = self.logical_names, .source_epoch = self.source_epoch, .relation_epoch = self.relation_epoch, .relations = self.relations, .relation_names_only = self.relation_names_only, .cursor_policies = self.cursor_policies });
        }
        if (self.storage_policy_status.len != 0) return jw.write(.{
            .revision = self.revision,
            .source_epoch = self.source_epoch,
            .tables = self.tables,
            .logical_names = self.logical_names,
            .storage_tables = self.storage_tables,
            .storage_policy_status = self.storage_policy_status,
        });
        if (self.storage_tables.len != 0) return jw.write(.{ .sql_authority = self.sql_authority, .revision = self.revision, .tables = self.tables, .source_epoch = self.source_epoch, .logical_names = self.logical_names, .relation_epoch = self.relation_epoch, .relations = self.relations, .relation_names_only = self.relation_names_only, .sql_sources = self.sql_sources, .sql_sources_resolved = self.sql_sources_resolved, .storage_tables = self.storage_tables });
        if (self.sql_authority != null) return jw.write(.{ .sql_authority = self.sql_authority, .revision = self.revision, .tables = self.tables, .source_epoch = self.source_epoch, .logical_names = self.logical_names, .relation_epoch = self.relation_epoch, .relations = self.relations, .relation_names_only = self.relation_names_only, .sql_sources = self.sql_sources, .sql_sources_resolved = self.sql_sources_resolved });
        if (self.sql_sources_resolved) return jw.write(.{ .revision = self.revision, .tables = self.tables, .source_epoch = self.source_epoch, .logical_names = self.logical_names, .relation_epoch = self.relation_epoch, .relations = self.relations, .relation_names_only = self.relation_names_only, .sql_sources = self.sql_sources, .sql_sources_resolved = true });
        if (self.cursor_policies != null) {
            try jw.write(.{ .revision = self.revision, .tables = self.tables, .source_epoch = self.source_epoch, .cursor_policies = self.cursor_policies });
        } else if (self.source_epoch != null) {
            try jw.write(.{ .revision = self.revision, .tables = self.tables, .logical_names = self.logical_names, .source_epoch = self.source_epoch, .relation_epoch = self.relation_epoch, .relations = self.relations, .relation_names_only = self.relation_names_only });
        } else if (self.relation_epoch != null or self.relations.len != 0) {
            try jw.write(.{ .revision = self.revision, .tables = self.tables, .logical_names = self.logical_names, .relation_epoch = self.relation_epoch, .relations = self.relations, .relation_names_only = self.relation_names_only });
        } else {
            try jw.write(.{ .revision = self.revision, .tables = self.tables, .logical_names = self.logical_names });
        }
    }

    pub fn validateAuthority(self: @This(), a: std.mem.Allocator, request: ResolveMany) !void {
        if (request.include_storage_bindings) {
            if (self.storage_tables.len != request.storage_names.len) return error.InvalidSqlBackendResponse;
            for (self.storage_tables, request.storage_names) |entry, physical| if (entry) |value| {
                if (value.table_id == 0 or !std.mem.eql(u8, value.name, physical)) return error.InvalidSqlBackendResponse;
            };
        } else if (self.storage_tables.len != 0) return error.InvalidSqlBackendResponse;
        try request.validateStoragePolicyRequest();
        if (request.include_storage_policy_status) {
            if (self.storage_policy_status.len != self.storage_tables.len or self.source_epoch == null or
                self.logical_names.len != self.storage_tables.len or self.tables.len != 0) return error.InvalidSqlBackendResponse;
            for (self.storage_tables, self.storage_policy_status) |entry, observed| {
                if ((entry == null) != (observed == null)) return error.InvalidSqlBackendResponse;
                const table = entry orelse continue;
                if (observed.?.table_id != table.table_id) return error.InvalidSqlBackendResponse;
                const requested = std.mem.indexOfScalar(u64, request.storage_definition_ids, table.table_id) != null;
                if (requested != (table.query_definition != null)) return error.InvalidSqlBackendResponse;
                if (table.query_definition) |definition| if (definition.table_id != table.table_id)
                    return error.InvalidSqlBackendResponse;
            }
        } else if (self.storage_policy_status.len != 0) return error.InvalidSqlBackendResponse;
        if (request.sql_principal) |principal| {
            if (request.name_allocation or self.relation_names_only) return error.InvalidCatalogRecord;
            const authority = self.sql_authority orelse return error.InvalidSqlBackendResponse;
            try authority.validate(a, principal);
        } else if (self.sql_authority != null) return error.InvalidSqlBackendResponse;
        for (self.tables) |table| if (table) |value| try validateTableAccess(value, request.sql_principal != null);
        for (self.storage_tables) |table| if (table) |value| try validateTableAccess(value, request.sql_principal != null);
        for (self.sql_sources) |source| if (source) |value| switch (value.value) {
            .table => |table| try validateTableAccess(table.binding, request.sql_principal != null),
            .view => {},
        };
        for (self.relations) |relation| if (relation) |value| try validateTableAccess(value.table, request.sql_principal != null);
    }
    fn validateTableAccess(table: ResolvedTable, expected: bool) !void {
        if ((table.sql_access != null) != expected) return error.InvalidSqlBackendResponse;
        if (table.sql_access) |value| if ((value.rights | value.grant_options) & ~@as(u16, 255) != 0) return error.InvalidSqlBackendResponse;
    }

    /// An older peer may return ordinary table resolution. Require the
    /// publication capability and correlate its per-target storage proof.
    pub fn requirePublicationCut(self: @This(), request: ResolveMany) !PublicationCatalogCut {
        if (request.publication_database == null or !request.include_query_definitions)
            return error.InvalidCatalogMutation;
        const cut = self.publication_cut orelse return error.TableTopologyUpgradeRequired;
        if (cut.metadata_group_id == 0 or cut.database_id == 0 or
            !@import("../metadata/incarnation.zig").isValid(cut.metadata_incarnation) or
            self.tables.len != request.targets.len or cut.bindings.len != self.tables.len)
            return error.InvalidCatalogRecord;
        if (request.expected_revision) |revision| if (revision != self.revision) return error.CatalogGenerationChanged;
        for (self.tables, cut.bindings) |table, binding| {
            if ((table == null) != (binding == null)) return error.InvalidCatalogRecord;
            if (table) |resolved| {
                const definition = resolved.query_definition orelse return error.InvalidCatalogRecord;
                if (resolved.table_id == 0 or definition.table_id != resolved.table_id or
                    std.mem.allEqual(u8, &binding.?, 0)) return error.InvalidCatalogRecord;
            }
        }
        return cut;
    }

    /// Validate the optional capability before consuming a peer's answers.
    /// In particular, an old receiver's empty default is not a negative lookup.
    pub fn validateRelations(self: @This(), request: ResolveMany) !void {
        if (self.relation_names_only and !request.name_allocation) return error.CatalogPublicationProofPending;
        if (request.relations.len == 0) {
            if (request.expected_relation_epoch != null) return error.InvalidCatalogMutation;
            return;
        }
        const epoch = self.relation_epoch orelse return error.TableTopologyUpgradeRequired;
        if (epoch.revision == 0 or std.mem.allEqual(u8, &epoch.incarnation, 0) or self.relations.len != request.relations.len) return error.InvalidCatalogRecord;
        if (request.expected_relation_epoch) |expected| if (!epoch.eql(expected)) return error.CatalogGenerationChanged;
        for (self.relations, request.relations) |relation, target| if (relation) |value| {
            try value.owner.validate();
            if (value.owner.phase != .active or value.table.table_id != value.owner.table_id or value.table.name.len == 0) return error.InvalidCatalogRecord;
            (Target{ .database = target.database, .namespace = target.namespace, .table = value.logical_table }).validate() catch return error.InvalidCatalogRecord;
            if (request.include_query_definitions) {
                const definition = value.table.query_definition orelse return error.InvalidCatalogRecord;
                if (definition.table_id != value.owner.table_id) return error.InvalidCatalogRecord;
            }
        };
    }

    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        if (self.sql_authority) |authority| authority.deinit(alloc);
        for (self.sql_sources) |source| if (source) |value| value.deinit(alloc);
        alloc.free(self.sql_sources);
        for (self.storage_tables) |table| if (table) |value| value.deinit(alloc);
        alloc.free(self.storage_tables);
        alloc.free(self.storage_policy_status);
        for (self.tables) |table| if (table) |value| value.deinit(alloc);
        alloc.free(self.tables);
        if (self.publication_cut) |cut| alloc.free(cut.bindings);
        for (self.logical_names) |name| if (name) |value| alloc.free(value);
        alloc.free(self.logical_names);
        for (self.relations) |relation| if (relation) |value| value.deinit(alloc);
        alloc.free(self.relations);
    }
};

/// The reverse index makes dependency authorization O(dependencies), not
/// O(catalog size). Returned names are owned independently of the read view.
pub fn logicalNamesAlloc(alloc: std.mem.Allocator, reader: anytype, names: []const []const u8) ![]?[]const u8 {
    const out = try alloc.alloc(?[]const u8, names.len);
    @memset(out, null);
    errdefer {
        for (out) |name| if (name) |value| alloc.free(value);
        alloc.free(out);
    }
    for (names, out) |name, *slot| {
        const table = (try reader.bindingForStorage(name)) orelse continue;
        const namespace = (try reader.byId(.namespace, table.parent_id)) orelse return error.InvalidCatalogRecord;
        const database = (try reader.byId(.database, namespace.parent_id)) orelse return error.InvalidCatalogRecord;
        slot.* = try (Target{ .database = database.name, .namespace = namespace.name, .table = table.name }).resourceNameAlloc(alloc);
    }
    return out;
}

pub const Read = struct {
    kind: Kind,
    database: []const u8 = default_database_name,
    name: ?[]const u8 = null,
    /// Bounded namespace directory for PostgreSQL type discovery.
    type_page: ?struct { namespace: []const u8, after: ?[]const u8 = null } = null,
    pub const type_page_size = 16;

    pub fn jsonStringify(self: Read, writer: anytype) !void {
        if (self.type_page) |page| return writer.write(.{ .kind = self.kind, .database = self.database, .name = self.name, .type_page = page });
        return writer.write(.{ .kind = self.kind, .database = self.database, .name = self.name });
    }
};

/// Selected resources plus the related records needed to render their labels.
/// Values borrow the index; the caller owns only the returned slice.
pub fn projectRead(alloc: std.mem.Allocator, index: *const StateIndex, request: Read) ![]Resource {
    if (request.type_page != null) return error.UnsupportedSqlExecution;
    if (namespaceRelation(request.kind) or logicalReplicationResource(request.kind)) return error.InvalidCatalogMutation;
    const parent = if (parentScope(request.kind) == .database) (index.find(.database, 0, request.database) orelse return error.DatabaseNotFound).id else 0;
    var out: std.ArrayListUnmanaged(Resource) = .empty;
    errdefer out.deinit(alloc);
    if (request.name) |name| {
        try out.append(alloc, index.find(request.kind, parent, name) orelse return error.CatalogNotFound);
    } else try out.appendSlice(alloc, index.list(request.kind, parent));
    var related: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer related.deinit(alloc);
    const count = out.items.len;
    for (0..count) |i| {
        const id = out.items[i].tablespace_id;
        if (id == 0 or related.contains(id)) continue;
        try related.put(alloc, id, {});
        try out.append(alloc, index.byId(.tablespace, id) orelse return error.InvalidCatalogRecord);
    }
    if (request.kind == .namespace) try out.append(alloc, index.byId(.database, parent) orelse return error.InvalidCatalogRecord);
    if (request.kind == .graph) try appendGraphReadDependencies(alloc, &out, MemoryReader{ .index = index, .tables = &.{} }, count);
    return out.toOwnedSlice(alloc);
}

pub const TableList = struct {
    // Internal point selectors are used only after public name authorization.
    physical_name: ?[]const u8 = null,
    target: ?Target = null,
    after: ?[]const u8 = null,
    after_table_id: ?u64 = null,
    limit: ?u32 = null,
    revision: ?u64 = null,
    legacy_membership: ?[32]u8 = null,
    database: []const u8 = default_database_name,
    namespace: []const u8 = default_namespace_name,
    prefix: ?[]const u8 = null,
};

pub const TableStatusTarget = union(enum) {
    physical: []const u8,
    logical: Target,

    pub fn listing(self: @This()) TableList {
        return switch (self) {
            .physical => |name| .{ .physical_name = name },
            .logical => |target| .{ .target = target },
        };
    }
};

pub fn httpStatus(err: anyerror) u16 {
    return switch (err) {
        error.InvalidSuccessorPlan, error.InvalidSuccessorReadiness => 400,
        error.ConflictingSuccessorPlan, error.SuccessorPlanNotApplied, error.IncompleteSuccessorReadiness, error.ConflictingSuccessorReadiness, error.SuccessorPlacementChanged => 409,
        error.SuccessorReadinessNotApplied => 503,
        error.SqlInvalidParameterValue, error.SqlWrongObjectType, error.SqlAmbiguousFunction, error.UnsupportedSqlShape => 400,
        error.SqlUndefinedProcedure => 404,
        error.CatalogSourceUntracked => 409,
        error.SqlIndexAlreadyExists, error.SqlConstraintAlreadyExists, error.ScopeRetirementChanged, error.SequenceAdmissionConflict => 409,
        error.CatalogGenerationExhausted, error.ProgramLimitExceeded, error.UndefinedColumn, error.SqlViewColumnRename, error.SqlViewColumnTypeChanged, error.SqlViewColumnDropped, error.SqlViewCycle, error.SqlProgramLimitExceeded => 400,
        error.SqlDependentObjectsExist => 409,
        error.RestoreJobFenced, error.SqlRelationOwnerChanged => 409,
        error.ForeignKeyValidationRequired, error.ConstraintRetirementRequired, error.TableTransitionActive, error.ForeignKeyReferenced => 409,
        error.CatalogOccupancyNotReady, error.MetadataSnapshotUnavailable => 503,
        error.MetadataReplicationPending => 503,
        error.InvalidSchemaValidationJob, error.InvalidSchemaOwnerControl, error.InvalidScopeRetirement => 400,
        error.SchemaValidationJobChanged, error.SchemaValidationPublicationRequired, error.SchemaValidationJobRequired, error.SchemaValidationRuntimeRecoveryRequired, error.SchemaValidationNotReady, error.SchemaValidationCanceled, error.SchemaValidationCancellationRequired => 409,
        error.SqlIndexNotFound, error.SqlConstraintNotFound, error.DatabaseNotFound, error.NamespaceNotFound, error.TablespaceNotFound, error.CatalogNotFound, error.TableNotFound, error.IndexNotFound => 404,
        error.CatalogAlreadyExists, error.CatalogGenerationChanged, error.GenerationPublicationChanged, error.GenerationPublicationNotFound, error.ForeignKeyGenerationPublicationRequired, error.RowPolicyCatalogChanged, error.RowPolicyInstallationPending, error.RowPolicyReadersActive, error.TablespaceInUse, error.NamespaceNotEmpty, error.DatabaseNotEmpty, error.ProtectedCatalogResource, error.TableAlreadyExists, error.NativePrimaryRetired => 409,
        error.InvalidCatalogName, error.InvalidCatalogMutation, error.InvalidGenerationPublication, error.InvalidInitialFkRetirementPage, error.InvalidRowPolicyPublication, error.InvalidRowPolicyRecord, error.InvalidSettingRecord, error.InvalidSettingValue, error.InvalidTablespaceLocation, error.InvalidTablespacePlacementPolicy, error.InvalidCreateTableRequest => 400,
        error.CatalogCommandTooLarge, error.CreateTableRequestTooLarge, error.RowPolicyLimitExceeded => 413,
        error.TableTopologyProtocolUpgradeRequired, error.TableTopologyUpgradeRequired, error.RowPolicyUnsupported => 426,
        error.ExtensionOwnedObject => 405,
        error.UnsupportedNativeIndexOwner => 501,
        error.CatalogPublicationProofPending, error.StorageOwnerAdmissionPending => 503,
        error.InvalidNativePrimaryReadiness => 400,
        error.Forbidden, error.StoredDestinationAuthorizationRevoked => 403,
        error.InvalidInitialFkRetirementSignature, error.InitialFkRetirementSigningKeyUnavailable => 403,
        error.StoreRootEnrollmentChanged, error.StoreRootHasRaftPlacements, error.ResolverCurationConflict, error.IndexOwnerReceiptChanged => 409,
        error.CheckpointActivationChanged, error.CheckpointPolicyAlreadyActivated, error.IncompleteCheckpointActivation => 409,
        error.CheckpointLeaderUnavailable => 503,
        error.InvalidCheckpointActivation, error.InvalidCheckpointVerifier => 400,
        error.InvalidBackupCohort => 400,
        error.BackupCohortChanged => 409,
        error.InvalidIndexOwnerReceipt => 400,
        error.InvalidStoreRootEnrollment, error.InvalidInitialFkRetirementAck => 400,
        error.InitialChildRootReceiptChanged, error.InitialFkRetirementReporterChanged, error.InitialFkRetirementWorkChanged, error.InitialFkRetirementPublicationChanged, error.InitialFkRetirementReservationChanged => 409,
        error.UnsupportedOperation, error.MetadataIncarnationUnavailable, error.InvalidMetadataIncarnation, error.MetadataIncarnationMismatch, error.CatalogRoutingUnavailable, error.CatalogProjectionRefreshRequired, error.CatalogRoutingSnapshotTimeout, error.MetadataLinearizableReadTimeout, error.ResourceTemporarilyUnavailable => 503,
        error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown, error.NotLeader, error.ProposalDropped, error.LeaderTransferInProgress, error.Timeout, error.Cancelled, error.Canceled, error.DeadlineExceeded => 503,
        else => 500,
    };
}

/// Only call after the transport has established a definite not-proposed
/// mutation outcome. Unknown/committed responses must never become retryable
/// admission failures merely because their bodies resemble these names.
pub fn definiteNamingError(status: u16, body: []const u8) ?anyerror {
    inline for (.{ error.CatalogAlreadyExists, error.TableAlreadyExists, error.SqlIndexAlreadyExists, error.SqlConstraintAlreadyExists, error.SqlIndexNotFound, error.SqlConstraintNotFound, error.CatalogGenerationExhausted, error.ProgramLimitExceeded, error.CatalogOccupancyNotReady, error.UndefinedColumn, error.ForeignKeyValidationRequired, error.ConstraintRetirementRequired, error.TableTransitionActive, error.ForeignKeyReferenced, error.DatabaseNotFound, error.NamespaceNotFound, error.TablespaceNotFound, error.DatabaseNotEmpty, error.NamespaceNotEmpty, error.TablespaceInUse, error.ProtectedCatalogResource, error.SqlViewColumnRename, error.SqlViewColumnTypeChanged, error.SqlViewColumnDropped, error.SqlDependentObjectsExist, error.SqlViewCycle, error.SqlProgramLimitExceeded }) |err| {
        if (status == httpStatus(err) and std.mem.eql(u8, body, @errorName(err))) return err;
    }
    return null;
}

test "system catalog definite naming diagnostics require exact status and error identity" {
    inline for (.{ error.CatalogAlreadyExists, error.TableAlreadyExists, error.SqlIndexAlreadyExists, error.SqlConstraintAlreadyExists, error.SqlIndexNotFound, error.SqlConstraintNotFound, error.CatalogGenerationExhausted, error.ProgramLimitExceeded, error.CatalogOccupancyNotReady, error.UndefinedColumn, error.ForeignKeyValidationRequired, error.ConstraintRetirementRequired, error.TableTransitionActive, error.ForeignKeyReferenced, error.DatabaseNotFound, error.NamespaceNotFound, error.TablespaceNotFound, error.DatabaseNotEmpty, error.NamespaceNotEmpty, error.TablespaceInUse, error.ProtectedCatalogResource, error.SqlViewColumnRename, error.SqlViewColumnTypeChanged, error.SqlViewColumnDropped, error.SqlDependentObjectsExist, error.SqlViewCycle, error.SqlProgramLimitExceeded }) |err| {
        try std.testing.expectEqual(err, definiteNamingError(httpStatus(err), @errorName(err)).?);
        try std.testing.expect(definiteNamingError(200, @errorName(err)) == null);
    }
    try std.testing.expect(definiteNamingError(409, "SqlIndexAlreadyExists suffix") == null);
}

test "invalid initial FK retirement page is a client error" {
    try std.testing.expectEqual(@as(u16, 400), httpStatus(error.InvalidInitialFkRetirementPage));
}

/// Only trusted native ingress constructs these immutable routing identities.
pub fn validateStorageName(name: []const u8) !void {
    if (name.len < 38 or !std.mem.startsWith(u8, name, "table:")) return error.InvalidCatalogMutation;
    for (name[6..38]) |c| if (!std.ascii.isHex(c)) return error.InvalidCatalogMutation;
    if (name.len == 38) return;
    if (name[38] != ':') return error.InvalidCatalogMutation;
    if (!try isRestoreTarget(name)) return error.InvalidCatalogMutation;
}

/// Restore jobs persist their immutable destination identity. The qualified
/// suffix carries admission intent until table topology and the binding commit
/// together; normal reads always use the durable catalog indexes.
pub const OwnedRestoreTarget = struct {
    buffer: []u8,
    value: Target,
    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        alloc.free(self.buffer);
    }
};

pub fn restoreStorageNameAlloc(alloc: std.mem.Allocator, physical: []const u8, target: Target) ![]u8 {
    const key = try target.resourceNameAlloc(alloc);
    defer alloc.free(key);
    const codec = std.base64.url_safe_no_pad.Encoder;
    const out = try alloc.alloc(u8, physical.len + 1 + codec.calcSize(key.len));
    @memcpy(out[0..physical.len], physical);
    out[physical.len] = ':';
    _ = codec.encode(out[physical.len + 1 ..], key);
    return out;
}

fn restoreTargetInto(buffer: []u8, physical_name: []const u8) !?Target {
    if (!std.mem.startsWith(u8, physical_name, "table:") or physical_name.len <= 38) return null;
    if (physical_name[38] != ':') return error.InvalidCatalogName;
    for (physical_name[6..38]) |c| if (!std.ascii.isHex(c)) return error.InvalidCatalogName;
    const encoded = physical_name[39..];
    const codec = std.base64.url_safe_no_pad.Decoder;
    const size = codec.calcSizeForSlice(encoded) catch return error.InvalidCatalogName;
    if (size > buffer.len) return error.InvalidCatalogName;
    codec.decode(buffer[0..size], encoded) catch return error.InvalidCatalogName;
    if (!std.mem.startsWith(u8, buffer[0..size], target_key_prefix)) return error.InvalidCatalogName;
    return try Target.parse(buffer[0..size]);
}

pub fn isRestoreTarget(physical_name: []const u8) !bool {
    var buffer: [1024]u8 = undefined;
    return (try restoreTargetInto(&buffer, physical_name)) != null;
}

pub fn restoreTarget(alloc: std.mem.Allocator, physical_name: []const u8) !?OwnedRestoreTarget {
    if (!std.mem.startsWith(u8, physical_name, "table:") or physical_name.len <= 38) return null;
    const buffer = try alloc.alloc(u8, 1024);
    errdefer alloc.free(buffer);
    const value = (try restoreTargetInto(buffer, physical_name)) orelse {
        alloc.free(buffer);
        return null;
    };
    return .{ .buffer = buffer, .value = value };
}

test "system catalog legacy identity can bind and rename without moving storage" {
    const alloc = std.testing.allocator;
    const physical = [_]PhysicalTable{.{ .id = 41, .name = "docs" }};
    var renamed = try plan(alloc, .{}, .{ .action = .rename, .kind = .table, .name = "docs", .new_name = "articles" }, &physical);
    defer renamed.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 41), renamed.upserts[0].id);
    try std.testing.expectEqualStrings("docs", renamed.upserts[0].storage_name);
    try std.testing.expectEqualStrings("articles", renamed.upserts[0].name);
    try std.testing.expectError(error.CatalogAlreadyExists, plan(alloc, .{}, .{ .action = .create, .kind = .table, .name = "docs", .table_id = 42, .storage_name = "table:new" }, &physical));
}

test "system catalog policy precedence and table overrides are explicit" {
    const resources = [_]Resource{
        .{ .kind = .database, .id = 3, .name = "analytics", .tablespace_id = 10 },
        .{ .kind = .namespace, .id = 4, .parent_id = 3, .name = "public", .tablespace_id = 11 },
        .{ .kind = .tablespace, .id = 10, .name = "database_policy" },
        .{ .kind = .tablespace, .id = 11, .name = "namespace_policy" },
        .{ .kind = .tablespace, .id = 12, .name = "table_policy" },
    };
    const state: State = .{ .resources = &resources };
    try std.testing.expectEqual(@as(u64, 12), (try state.effectiveTablespace(resources[1], 12)).?.id);
    try std.testing.expectEqual(@as(u64, 11), (try state.effectiveTablespace(resources[1], 0)).?.id);
    var unbound = resources[1];
    unbound.tablespace_id = 0;
    try std.testing.expectEqual(@as(u64, 10), (try state.effectiveTablespace(unbound, 0)).?.id);
}

test "system catalog mutation planning releases allocations on every failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, struct {
        fn run(alloc: std.mem.Allocator) !void {
            var delta = try plan(alloc, .{}, .{ .action = .create, .kind = .database, .name = "analytics" }, &.{});
            defer delta.deinit(alloc);
        }
    }.run, .{});
}

pub fn cloneStateAlloc(alloc: std.mem.Allocator, state: State) !std.json.Parsed(State) {
    const bytes = try std.json.Stringify.valueAlloc(alloc, state, .{});
    defer alloc.free(bytes);
    return record_reader.parseFromSlice(State, alloc, bytes, .{ .allocate = .alloc_always });
}

test "standalone mutable catalog owns imported setting defaults" {
    const alloc = std.testing.allocator;
    var imported = try cloneStateAlloc(alloc, .{ .settings = &.{.{
        .identity = .{ .id = 3, .generation = 1 },
        .name = "app.tenant",
        .kind = .string,
        .default = .{ .string = "global" },
        .role_defaults = &.{.{ .principal = "alice", .database = "main", .value = .{ .string = "private" } }},
    }} });
    var state = try MutableState.clone(alloc, imported.value);
    imported.deinit();
    defer state.deinit();
    try std.testing.expectEqualStrings("private", state.value.settings[0].effective("alice", "main").role_default.?.string);
}

pub fn applyDeltaStateAlloc(alloc: std.mem.Allocator, state: State, delta: Delta) !std.json.Parsed(State) {
    var resources = std.ArrayListUnmanaged(Resource).empty;
    defer resources.deinit(alloc);
    const existing = if (state.revision == 0) &[_]Resource{ default_database, default_namespace } else state.resources;
    var replaced: std.AutoHashMapUnmanaged(StateIndex.Id, void) = .empty;
    defer replaced.deinit(alloc);
    try replaced.ensureTotalCapacity(alloc, @intCast(delta.removes.len + delta.upserts.len));
    for (delta.removes) |item| replaced.putAssumeCapacity(.{ .kind = item.kind, .id = item.id }, {});
    for (delta.upserts) |item| replaced.putAssumeCapacity(.{ .kind = item.kind, .id = item.id }, {});
    for (existing) |resource| {
        if (!replaced.contains(.{ .kind = resource.kind, .id = resource.id })) try resources.append(alloc, resource);
    }
    try resources.appendSlice(alloc, delta.upserts);
    return cloneStateAlloc(alloc, .{ .revision = try std.math.add(u64, state.revision, 1), .next_id = delta.next_id, .resources = resources.items, .settings = state.settings, .policies = state.policies, .policy_publications = state.policy_publications, .privileges = state.privileges });
}

pub fn tableResourceMatches(grant: []const u8, target: []const u8) bool {
    if (std.mem.eql(u8, grant, "*")) return true;
    const right = Target.parse(target) catch return false;
    if (std.mem.startsWith(u8, grant, target_key_prefix)) {
        const scope = TableScope.fromKey(grant) catch return false;
        return std.mem.eql(u8, scope.database, right.database) and
            std.mem.eql(u8, scope.namespace, right.namespace) and
            (scope.table == null or std.mem.eql(u8, scope.table.?, right.table));
    }
    return right.isDefault() and std.mem.eql(u8, grant, right.table);
}

/// Whether every resource in `narrow` is covered by `wide`.
pub fn tableScopeContains(wide: []const u8, narrow: []const u8) bool {
    if (std.mem.eql(u8, wide, "*")) return true;
    if (std.mem.eql(u8, narrow, "*")) return false;
    if (std.mem.startsWith(u8, narrow, target_key_prefix)) {
        const scope = TableScope.fromKey(narrow) catch return false;
        if (scope.table == null) {
            if (!std.mem.startsWith(u8, wide, target_key_prefix)) return false;
            const parent = TableScope.fromKey(wide) catch return false;
            return parent.table == null and std.mem.eql(u8, parent.database, scope.database) and std.mem.eql(u8, parent.namespace, scope.namespace);
        }
    }
    return tableResourceMatches(wide, narrow);
}

pub fn validateTableName(name: []const u8) !void {
    if (name.len == 0 or name.len > 255) return error.InvalidCatalogName;
    for (name) |c| if (c < 0x20 or c == 0x7f) return error.InvalidCatalogName;
}

pub fn validateResourceName(kind: Kind, name: []const u8) !void {
    if (kind == .role) return @import("privileges.zig").validateRoleName(name);
    if (namespaceRelation(kind) or kind == .routine or kind == .cast or kind == .named_type or kind == .collation) return validateTableName(name);
    return validateName(name);
}

test "catalog targets preserve literal names and distinguish exact from scoped grants" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "sales.events", "docs table", "path/table", "*", "table:legacy", "1table" }) |name| {
        const target = try Target.literal(name);
        const key = try target.resourceNameAlloc(alloc);
        defer alloc.free(key);
        try std.testing.expectEqualStrings(name, (try Target.parse(key)).table);
        try std.testing.expect(tableResourceMatches(name, key));
    }
    const scoped = try (Target{ .database = "sales", .table = "events" }).resourceNameAlloc(alloc);
    defer alloc.free(scoped);
    try std.testing.expect(!tableResourceMatches("sales.public.events", scoped));
    const wildcard = try (TableScope{ .database = "sales" }).keyAlloc(alloc);
    defer alloc.free(wildcard);
    try std.testing.expect(tableResourceMatches(wildcard, scoped));
    const literal_star = try (Target{ .database = "sales", .table = "*" }).resourceNameAlloc(alloc);
    defer alloc.free(literal_star);
    try std.testing.expect(!tableResourceMatches(literal_star, scoped));
    try std.testing.expectError(error.InvalidCatalogName, Target.literal(scoped));
}

/// Borrowed catalog adapter for background operations. Bind all table names in
/// one read before handing immutable identities to a retrying storage operation.
pub const BindingSource = struct {
    ptr: *anyopaque,
    bind_fn: *const fn (*anyopaque, std.mem.Allocator, []const []const u8) anyerror![][]u8,

    pub fn bind(self: @This(), alloc: std.mem.Allocator, names: []const []const u8) ![][]u8 {
        return self.bind_fn(self.ptr, alloc, names);
    }

    pub fn bindOne(self: @This(), alloc: std.mem.Allocator, name: []const u8) ![]u8 {
        const names = try self.bind(alloc, &.{name});
        defer alloc.free(names);
        std.debug.assert(names.len == 1);
        return names[0];
    }
};

test "system catalog database drop removes all empty namespaces without losing another database" {
    const alloc = std.testing.allocator;
    const state: State = .{ .revision = 1, .next_id = 20, .resources = &.{
        default_database,                                                    default_namespace,
        .{ .kind = .database, .id = 10, .name = "retired" },                 .{ .kind = .namespace, .id = 11, .parent_id = 10, .name = "public" },
        .{ .kind = .namespace, .id = 12, .parent_id = 10, .name = "extra" }, .{ .kind = .table, .id = 13, .parent_id = default_namespace_id, .name = "retained", .storage_name = "table:13" },
    } };
    var delta = try plan(alloc, state, .{ .action = .drop, .kind = .database, .name = "retired" }, &.{});
    defer delta.deinit(alloc);
    var next = try applyDeltaStateAlloc(alloc, state, delta);
    defer next.deinit();
    try std.testing.expectEqual(@as(usize, 3), next.value.resources.len);
    try std.testing.expect(next.value.byId(.table, 13) != null);
    try std.testing.expect(next.value.byId(.namespace, 12) == null);
}

test "system catalog mutable delta keeps reverse indexes and rolls back without allocation" {
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const resources = [_]Resource{
                .{ .kind = .tablespace, .id = 10, .name = "hot" },
                .{ .kind = .database, .id = 11, .name = "first", .tablespace_id = 10 },
                .{ .kind = .database, .id = 12, .name = "second", .tablespace_id = 10 },
            };
            var state = try MutableState.clone(alloc, .{ .revision = 1, .next_id = 20, .resources = &resources });
            defer state.deinit();
            var updated = resources[1];
            updated.name = "renamed";
            updated.tablespace_id = 0;
            var upserts = [_]Resource{updated};
            const delta = Delta{ .upserts = &upserts, .removes = &.{}, .next_id = 20 };
            var change = state.apply(delta) catch |err| {
                try std.testing.expect(state.index.find(.database, 0, "first") != null);
                try std.testing.expect(state.index.find(.database, 0, "renamed") == null);
                try std.testing.expectEqual(@as(u64, 1), state.value.revision);
                return err;
            };
            try std.testing.expect(state.index.find(.database, 0, "first") == null);
            try std.testing.expect(state.index.find(.database, 0, "renamed") != null);
            try std.testing.expectEqual(@as(usize, 1), state.index.tablespace_users.get(10).?);
            change.finish(&state, false);
            try std.testing.expect(state.index.find(.database, 0, "renamed") == null);
            try std.testing.expectEqual(@as(usize, 2), state.index.tablespace_users.get(10).?);
            try std.testing.expectEqual(@as(u64, 1), state.value.revision);
            try std.testing.expectEqual(@as(usize, 3), state.index.list(.database, 0).len);
            var committed = try state.apply(delta);
            committed.finish(&state, true);
            try std.testing.expectEqual(@as(u64, 2), state.value.revision);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "system catalog tenant churn reclaims committed and rolled back parent buckets" {
    const alloc = std.testing.allocator;
    var state = try MutableState.clone(alloc, .{});
    defer state.deinit();
    const initial = state.index.children.count();
    for (0..1000) |_| {
        for ([_]Action{ .create, .drop }) |action| {
            var delta = try planWithReader(alloc, MemoryReader{ .index = &state.index, .tables = &.{} }, state.value.next_id, .{ .kind = .database, .action = action, .name = "ephemeral" });
            defer delta.deinit(alloc);
            var rollback = try state.apply(delta);
            rollback.finish(&state, false);
            var commit = try state.apply(delta);
            commit.finish(&state, true);
        }
        try std.testing.expectEqual(initial, state.index.children.count());
        try std.testing.expectEqual(@as(usize, 2), state.value.resources.len);
    }
}

test "mutable catalog owns publication owner cuts beyond imported snapshot lifetime" {
    const alloc = std.testing.allocator;
    const publications = [_]@import("policies.zig").Publication{.{
        .table_id = 7,
        .schema_version = 2,
        .schema_digest = @splat(0xab),
        .generation = 1,
        .catalog_epoch = 3,
        .phase = .pending_install,
        .required_owners = &.{.{ .group_id = 11, .descriptor_digest = @splat(0xcd) }},
        .acknowledged_owners = &.{},
    }};
    const bytes = try std.json.Stringify.valueAlloc(alloc, publications, .{});
    defer alloc.free(bytes);
    var imported = try std.json.parseFromSlice([]const @import("policies.zig").Publication, alloc, bytes, .{ .allocate = .alloc_always });
    var mutable = try MutableState.clone(alloc, .{ .policy_publications = imported.value });
    defer mutable.deinit();
    imported.deinit();
    try std.testing.expectEqual(@as(u64, 7), mutable.value.policy_publications[0].table_id);
    try std.testing.expectEqual(@as(u64, 11), mutable.value.policy_publications[0].required_owners[0].group_id);
    try std.testing.expectEqual(@as(u8, 0xcd), mutable.value.policy_publications[0].required_owners[0].descriptor_digest[0]);
}

pub const Meta = struct {
    version: u16 = 1,
    revision: u64 = 0,
    next_id: u64 = 3,
    last_command: [32]u8 = @splat(0),
    /// Durable admission high-water, independent of schema revision. Keeping
    /// it with the authority prevents a restore from erasing every outcome
    /// row and accidentally making an old CREATE executable again.
    /// Zero is an activated, empty journal (owned sequences created with a
    /// table); null denotes a catalog that has not activated sequences.
    sequence_outcome_head: ?u64 = null,
};

pub const OwnedState = struct {
    arena: std.heap.ArenaAllocator,
    meta: Meta,
    value: State,

    pub fn deinit(self: *@This()) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

/// Definitions are immutable catalog objects. References resolve only at query
/// admission; leaf tables retain their own permissions and incarnation fences.
pub fn validateQuerySource(a: std.mem.Allocator, bytes: []const u8) !void {
    if (bytes.len > 64 * 1024) return error.InvalidCatalogMutation;
    var parsed = std.json.parseFromSlice(std.json.Value, a, bytes, .{}) catch return error.InvalidCatalogMutation;
    defer parsed.deinit();
    const value = parsed.value;
    if (value != .object or value.object.count() != 1) return error.InvalidCatalogMutation;
    if (value.object.get("union")) |items| {
        if (items != .array or items.array.items.len < 2 or items.array.items.len > 16) return error.InvalidCatalogMutation;
        for (items.array.items, 0..) |leaf, i| {
            const name = try sourceLeaf(leaf);
            for (items.array.items[0..i]) |prior| if (std.mem.eql(u8, name, try sourceLeaf(prior))) return error.InvalidCatalogMutation;
        }
    } else if (value.object.get("overlay")) |spec| {
        if (spec != .object or spec.object.count() < 3 or spec.object.count() > 5) return error.InvalidCatalogMutation;
        for (spec.object.keys()) |key| if (!std.mem.eql(u8, key, "base") and !std.mem.eql(u8, key, "changes") and !std.mem.eql(u8, key, "key") and !std.mem.eql(u8, key, "tombstone_field") and !std.mem.eql(u8, key, "key_types")) return error.InvalidCatalogMutation;
        const base = try sourceLeaf(spec.object.get("base") orelse return error.InvalidCatalogMutation);
        const changes = try sourceLeaf(spec.object.get("changes") orelse return error.InvalidCatalogMutation);
        if (std.mem.eql(u8, base, changes)) return error.InvalidCatalogMutation;
        const keys = spec.object.get("key") orelse return error.InvalidCatalogMutation;
        if (keys != .array or keys.array.items.len == 0 or keys.array.items.len > 8) return error.InvalidCatalogMutation;
        for (keys.array.items, 0..) |key, i| {
            try sourceField(key);
            for (keys.array.items[0..i]) |prior| if (std.mem.eql(u8, prior.string, key.string)) return error.InvalidCatalogMutation;
        }
        if (spec.object.get("key_types")) |types| {
            if (types != .array or types.array.items.len != keys.array.items.len) return error.InvalidCatalogMutation;
            for (types.array.items) |kind| if (kind != .string or (!std.mem.eql(u8, kind.string, "scalar") and !std.mem.eql(u8, kind.string, "number") and !std.mem.eql(u8, kind.string, "timestamp"))) return error.InvalidCatalogMutation;
        }
        if (spec.object.get("tombstone_field")) |field| try sourceField(field);
    } else return error.InvalidCatalogMutation;
}
fn sourceLeaf(value: std.json.Value) ![]const u8 {
    if (value != .object or value.object.count() != 1) return error.InvalidCatalogMutation;
    const name = value.object.get("table") orelse return error.InvalidCatalogMutation;
    if (name != .string) return error.InvalidCatalogMutation;
    try validateTableName(name.string);
    return name.string;
}
fn sourceField(value: std.json.Value) !void {
    if (value != .string or value.string.len == 0 or std.mem.indexOfAny(u8, value.string, "/.~") != null) return error.InvalidCatalogMutation;
}
test "external lake catalog saved sources reject recursion and retain definitions across rename" {
    const a = std.testing.allocator;
    const definition =
        \\{"union":[{"table":"history"},{"table":"current"}]}
    ;
    var created = try plan(a, .{}, .{ .kind = .query_source, .action = .create, .name = "hackernews", .source_json = definition }, &.{});
    defer created.deinit(a);
    var owned = try MutableState.clone(a, .{ .resources = created.upserts, .next_id = created.next_id });
    defer owned.deinit();
    const saved = owned.value.find(.query_source, 0, "hackernews").?;
    try std.testing.expectEqualStrings(definition, saved.source_json);
    const identity = created.upserts[0].id;
    var renamed = try plan(a, .{ .resources = created.upserts, .next_id = created.next_id }, .{ .kind = .query_source, .action = .rename, .name = "hackernews", .new_name = "news" }, &.{});
    defer renamed.deinit(a);
    try std.testing.expectEqual(identity, renamed.upserts[0].id);
    try std.testing.expectEqualStrings(definition, renamed.upserts[0].source_json);
    try std.testing.expectError(error.InvalidCatalogMutation, validateQuerySource(a, "{\"saved\":\"loop\"}"));
}

test "system catalog resource comments preserve identities normalize removal and own every allocation" {
    const a = std.testing.allocator;
    const rows = [_]Resource{
        .{ .kind = .database, .id = 3, .name = "appdb", .description = "old" },
        .{ .kind = .namespace, .id = 4, .parent_id = 3, .name = "scope", .description = "old" },
    };
    const state: State = .{ .revision = 7, .next_id = 5, .resources = &rows };
    for (rows) |row| {
        for ([_]?[]const u8{ "a 'quoted' Ω", "", null }) |description| {
            var delta = try plan(a, state, .{ .action = .comment, .kind = row.kind, .database = "appdb", .name = row.name, .description = description }, &.{});
            defer delta.deinit(a);
            try std.testing.expect(delta.presentation_only);
            try std.testing.expectEqual(state.next_id, delta.next_id);
            try std.testing.expectEqual(@as(usize, 0), delta.removes.len);
            try std.testing.expectEqual(@as(usize, 1), delta.upserts.len);
            var expected = row;
            expected.description = if (description) |text| if (text.len == 0) null else text else null;
            const wanted = try std.json.Stringify.valueAlloc(a, expected, .{});
            defer a.free(wanted);
            const actual = try std.json.Stringify.valueAlloc(a, delta.upserts[0], .{});
            defer a.free(actual);
            try std.testing.expectEqualStrings(wanted, actual);
        }
    }
    try std.testing.expectError(error.InvalidCatalogMutation, plan(a, state, .{ .action = .comment, .kind = .table, .name = "x" }, &.{}));
    try std.testing.expectError(error.InvalidCatalogMutation, plan(a, state, .{ .action = .comment, .kind = .database, .name = "appdb", .new_name = "evil" }, &.{}));
    try std.testing.expectError(error.InvalidCatalogMutation, validateDescription("bad\x00text"));
    try std.testing.expectError(error.InvalidCatalogMutation, validateDescription("\xff"));
    try std.testing.expectError(error.NamespaceNotFound, plan(a, state, .{ .action = .comment, .kind = .namespace, .name = "missing" }, &.{}));
    try std.testing.checkAllAllocationFailures(a, struct {
        fn run(alloc: std.mem.Allocator) !void {
            const source: Resource = .{ .kind = .database, .id = 3, .name = "appdb", .description = "owned Ω" };
            const owned = try cloneResource(alloc, source);
            defer freeResource(alloc, owned);
            var state_owned = try MutableState.clone(alloc, .{ .next_id = 4, .resources = &.{source} });
            defer state_owned.deinit();
            var delta = try plan(alloc, state_owned.value, .{ .action = .comment, .kind = .database, .name = "appdb", .description = "new" }, &.{});
            defer delta.deinit(alloc);
            var change = try state_owned.apply(delta);
            change.finish(&state_owned, false);
            try std.testing.expectEqualStrings("owned Ω", state_owned.index.byId(.database, 3).?.description.?);
        }
    }.run, .{});
}

test "graph catalog validates mappings and preserves identity through rename" {
    const a = std.testing.allocator;
    const definition =
        \\{"labels":[{"name":"Document","table":"docs"}],"relationships":[{"name":"CITES","index":"links","source_label":"Document","target_label":"Document","stored_type":"cites"}]}
    ;
    const physical = [_]PhysicalTable{.{ .id = 42, .name = "docs", .graph_indexes = &.{.{ .name = "links", .identity = .{ .incarnation = 41, .config_hash = 99 } }} }};
    var created = try plan(a, .{}, .{ .kind = .graph, .action = .create, .name = "knowledge", .source_json = definition }, &physical);
    defer created.deinit(a);
    const state: State = .{ .resources = created.upserts, .next_id = created.next_id };
    const resource = state.find(.graph, 0, "knowledge").?;
    try std.testing.expectEqualStrings(definition, resource.source_json);
    try std.testing.expectEqual(@as(u64, 42), resource.graph_tables[0].table_id);
    try std.testing.expectEqualStrings("docs", resource.graph_tables[0].storage_name);
    var renamed = try plan(a, state, .{ .kind = .graph, .action = .rename, .name = "knowledge", .new_name = "research" }, &.{});
    defer renamed.deinit(a);
    try std.testing.expectEqual(resource.id, renamed.upserts[0].id);
    try std.testing.expectEqualStrings(definition, renamed.upserts[0].source_json);
    try std.testing.expectEqual(@as(u64, 42), renamed.upserts[0].graph_tables[0].table_id);
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const execution = try graphForExecution(region.allocator(), renamed.upserts[0]);
    try std.testing.expectEqual(@as(u64, 42), execution.labels[0].table_id);
    try std.testing.expectEqual(@as(u64, 41), execution.relationships[0].identity.?.incarnation);
    try std.testing.expectEqual(@as(u64, 99), execution.relationships[0].identity.?.config_hash);
    var updated = try plan(a, state, .{ .kind = .graph, .action = .set_definition, .name = "knowledge", .source_json = definition, .expected_graph_revision = 1 }, &physical);
    defer updated.deinit(a);
    try std.testing.expectEqual(resource.id, updated.upserts[0].id);
    try std.testing.expectEqual(@as(u64, 2), updated.upserts[0].graph_revision);
    try std.testing.expectEqual(state.next_id, updated.next_id);
    try std.testing.expectEqual(@as(u64, 2), (try graphForExecution(region.allocator(), updated.upserts[0])).revision);
    try std.testing.expectError(error.CatalogGenerationChanged, plan(a, .{ .resources = updated.upserts, .next_id = updated.next_id }, .{ .kind = .graph, .action = .set_definition, .name = "knowledge", .source_json = definition, .expected_graph_revision = 1 }, &physical));
    try std.testing.expectError(error.InvalidCatalogMutation, plan(a, state, .{ .kind = .graph, .action = .set_definition, .name = "knowledge", .source_json = definition }, &physical));
    try std.testing.expectError(error.IndexNotFound, plan(a, .{}, .{ .kind = .graph, .action = .create, .name = "missing_index", .source_json = definition }, &.{.{ .id = 42, .name = "docs" }}));
    try std.testing.expectError(error.TableNotFound, plan(a, .{}, .{ .kind = .graph, .action = .create, .name = "missing", .source_json = definition }, &.{}));
    try std.testing.expectError(error.InvalidCatalogMutation, plan(a, .{}, .{ .kind = .graph, .action = .create, .name = "bad", .source_json = "{\"labels\":[]}" }, &.{}));
    try std.testing.expectError(error.InvalidCatalogMutation, plan(a, .{}, .{ .kind = .graph, .action = .create, .name = "bad", .source_json = "{\"labels\":[{\"name\":\"D\",\"table\":\"docs\"}],\"raw_cypher\":\"MATCH (n) RETURN n\"}" }, &.{}));
}

test "graph catalog binds scoped tables by physical identity and owns bindings" {
    const a = std.testing.allocator;
    const resources = [_]Resource{
        .{ .kind = .database, .id = 5, .name = "research" },
        .{ .kind = .namespace, .id = 6, .parent_id = 5, .name = "papers" },
        .{ .kind = .table, .id = 42, .parent_id = 6, .name = "docs", .storage_name = "table:42" },
    };
    const initial: State = .{ .resources = &resources, .next_id = 50 };
    const physical = [_]PhysicalTable{.{ .id = 42, .name = "table:42" }};
    const definition = "{\"labels\":[{\"name\":\"Document\",\"table\":{\"database\":\"research\",\"namespace\":\"papers\",\"table\":\"docs\"}}]}";
    var state = try MutableState.clone(a, initial);
    defer state.deinit();
    {
        var delta = try plan(a, initial, .{ .kind = .graph, .action = .create, .name = "knowledge", .source_json = definition }, &physical);
        defer delta.deinit(a);
        var change = try state.apply(delta);
        change.finish(&state, true);
    }
    const graph_record = state.value.find(.graph, 0, "knowledge").?;
    try std.testing.expectEqual(@as(u64, 42), graph_record.graph_tables[0].table_id);
    var rename = try plan(a, state.value, .{ .kind = .table, .action = .rename, .database = "research", .namespace = "papers", .name = "docs", .new_name = "articles" }, &physical);
    defer rename.deinit(a);
    var change = try state.apply(rename);
    change.finish(&state, true);
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const graph = try graphForExecution(region.allocator(), graph_record);
    try std.testing.expectEqualStrings("table:42", graph.labels[0].table);
    try std.testing.expectEqual(@as(u64, 42), graph.labels[0].table_id);
    // A renamed mapping cannot be recreated by looking up the old name.
    try std.testing.expectError(error.TableNotFound, plan(a, state.value, .{ .kind = .graph, .action = .create, .name = "other", .source_json = definition }, &physical));
}

test "graph catalog reads retain current logical dependency names through scope renames" {
    const a = std.testing.allocator;
    const graph: Resource = .{ .kind = .graph, .id = 3, .name = "knowledge", .source_json = "{\"labels\":[{\"name\":\"Document\",\"table\":{\"database\":\"old_db\",\"namespace\":\"old_ns\",\"table\":\"old_table\"}}]}", .graph_tables = &.{.{ .label_index = 0, .table_id = 7, .storage_name = "table:immutable-7" }} };
    const state: State = .{ .revision = 11, .resources = &.{ graph, .{ .kind = .database, .id = 8, .name = "reports" }, .{ .kind = .namespace, .id = 9, .parent_id = 8, .name = "serving" }, .{ .kind = .table, .id = 7, .parent_id = 9, .name = "renamed", .storage_name = "table:immutable-7" } } };
    var index = try StateIndex.init(a, state);
    defer index.deinit(a);
    const projected = try projectRead(a, &index, .{ .kind = .graph, .name = "knowledge" });
    defer a.free(projected);
    try std.testing.expectEqual(@as(usize, 4), projected.len);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const logical = try @import("cypher").catalog.parseDefinition(arena.allocator(), graph.name, graph.id, 1, graph.source_json);
    const target = try graphLabelTarget(.{ .resources = projected }, graph.graph_tables[0], logical.labels[0]);
    try std.testing.expectEqualStrings("reports", target.database);
    try std.testing.expectEqualStrings("serving", target.namespace);
    try std.testing.expectEqualStrings("renamed", target.table);
    const physical = try graphForExecution(arena.allocator(), graph);
    try std.testing.expectEqualStrings("table:immutable-7", physical.labels[0].table);
    try std.testing.expectError(error.CatalogGenerationChanged, graphLabelTarget(state, .{ .label_index = 0, .table_id = 7, .storage_name = "table:reused" }, logical.labels[0]));
}

test "system catalog native memory ownership is durable identity and cannot be renamed away" {
    const a = std.testing.allocator;
    const owned: Resource = .{ .kind = .table, .id = 42, .parent_id = default_namespace_id, .name = "memory_team", .storage_name = "table:42", .native_service = .memory };
    const bytes = try std.json.Stringify.valueAlloc(a, owned, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(Resource, a, bytes, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(ServiceOwner.memory, decoded.value.native_service.?);
    const resources = [_]Resource{owned};
    try std.testing.expectError(error.Forbidden, plan(a, .{ .resources = &resources }, .{ .action = .rename, .kind = .table, .name = "memory_team", .new_name = "public_copy" }, &.{}));
    try std.testing.expectError(error.Forbidden, plan(a, .{ .resources = &resources }, .{ .action = .drop, .kind = .table, .name = "memory_team" }, &.{}));
    const identity: ResolvedTable = .{ .table_id = 42, .name = "table:42", .native_service = .memory };
    try std.testing.expectError(error.Forbidden, identity.requireAccess(null));
    try identity.requireAccess(.memory);
    const copy = try identity.clone(a);
    defer copy.deinit(a);
    try std.testing.expectEqual(ServiceOwner.memory, copy.native_service.?);
}

test "SQL privileges mutable catalogs own restored grants and reject dangling or duplicate objects" {
    const a = std.testing.allocator;
    const privileges = @import("privileges.zig");
    const user: privileges.Principal = .{ .kind = .user, .instance = @splat(9) };
    const source: State = .{ .revision = 1, .next_id = 4, .resources = &.{.{ .kind = .table, .id = 3, .parent_id = default_namespace_id, .name = "rows", .storage_name = "rows_physical" }}, .privileges = &.{.{ .scope = .{ .table = 3 }, .generation = 1, .owner = .bootstrap, .grants = &.{.{ .grantor = .bootstrap, .grantee = user, .privilege = .select }} }} };
    var imported = try cloneStateAlloc(a, source);
    var state = MutableState.clone(a, imported.value) catch |err| {
        imported.deinit();
        return err;
    };
    imported.deinit();
    defer state.deinit();
    try std.testing.expect(state.value.privileges[0].object().allows(&.{user}, .select));
    var wrong = source;
    wrong.privileges = &.{ source.privileges[0], source.privileges[0] };
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, wrong));
    var dangling = source.privileges[0];
    dangling.scope = .{ .table = 99 };
    wrong.privileges = &.{dangling};
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, wrong));
    var table = source.resources[0];
    table.sql_owner = user;
    wrong = source;
    wrong.resources = &.{table};
    // Restoring a creator without its ACL must fail instead of regenerating
    // grants from today's defaults. Ownership mismatches fail as corruption.
    wrong.privileges = &.{};
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, wrong));
    wrong.privileges = source.privileges;
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, wrong));
    try std.testing.checkAllAllocationFailures(a, struct {
        fn run(failing: std.mem.Allocator, input: State) !void {
            var owned = try MutableState.clone(failing, input);
            defer owned.deinit();
        }
    }.run, .{source});
}

test "SQL privileges restored roles require their authoritative membership records" {
    const a = std.testing.allocator;
    const privileges = @import("privileges.zig");
    const role: privileges.Role = .{ .id = 3, .name = "reader", .instance = @splat(1), .creator = .bootstrap };
    const encoded = try std.json.Stringify.valueAlloc(a, role, .{});
    defer a.free(encoded);
    var state: State = .{ .next_id = 4, .resources = &.{.{ .kind = .role, .id = role.id, .name = role.name, .source_json = encoded }} };
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, state));
    state.privileges = &.{.{ .scope = .{ .role = role.id }, .generation = 1, .owner = .bootstrap, .grants = &.{} }};
    var valid = try StateIndex.init(a, state);
    defer valid.deinit(a);
    try std.testing.expectEqualStrings(role.name, valid.byId(.role, role.id).?.name);
}

test "system catalog creation sources comment copies require distinct authenticated owners" {
    const guard: RelationMutationGuard = .{ .target = .{ .name = "source" }, .logical_table = "source", .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table }, .incarnation = @splat(1) };
    try validateCreationCommentSources(&.{guard}, &.{7});
    try validateCreationCommentSources(&.{guard}, &.{});
    try std.testing.expectError(error.InvalidCatalogMutation, validateCreationCommentSources(&.{}, &.{7}));
    try std.testing.expectError(error.InvalidCatalogMutation, validateCreationCommentSources(&.{guard}, &.{0}));
    try std.testing.expectError(error.InvalidCatalogMutation, validateCreationCommentSources(&.{guard}, &.{8}));
    try std.testing.expectError(error.InvalidCatalogMutation, validateCreationCommentSources(&.{ guard, guard }, &.{ 7, 7 }));
}

test "system catalog creation sources validate bounded independent read owners" {
    const a = std.testing.allocator;
    const guard: RelationMutationGuard = .{ .target = .{ .name = "source" }, .logical_table = "source", .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table }, .incarnation = @splat(1) };
    var request: Request = .{ .mutation = .{ .kind = .table, .action = .create, .name = "destination" }, .creation_sources = &.{guard}, .creation_revision = 0 };
    try request.validateBinding();
    const bytes = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(Request, a, bytes, .{});
    defer decoded.deinit();
    try decoded.value.validateBinding();
    try std.testing.expectEqualStrings("source", decoded.value.creation_sources[0].target.name);
    request.creation_sources = &.{ guard, guard };
    try std.testing.expectError(error.InvalidCatalogMutation, request.validateBinding());
    const excess: [17]RelationMutationGuard = @splat(guard);
    request.creation_sources = &excess;
    try std.testing.expectError(error.CatalogCommandTooLarge, request.validateBinding());
    request.creation_sources = &.{guard};
    request.mutation.action = .drop;
    try std.testing.expectError(error.InvalidCatalogMutation, request.validateBinding());
    request.creation_sources = &.{};
    request.creation_revision = null;
    try request.validateBinding();
    const ordinary = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(ordinary);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "creation_sources") == null);
}

fn relationRenameGuardOwnershipCase(a: std.mem.Allocator) !void {
    const guard: RelationMutationGuard = .{
        .target = .{ .name = "items" },
        .logical_table = "items",
        .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table },
        .incarnation = @splat(1),
        .object_renames = &.{ .{ .kind = .constraint, .from = "old_key", .to = "new_key" }, .{ .kind = .index, .from = "old_key", .to = "new_key" } },
    };
    var copy = try guard.clone(a);
    defer copy.deinitOwned(a);
    try std.testing.expect(copy.object_renames.ptr != guard.object_renames.ptr);
    try std.testing.expect(copy.object_renames[0].from.ptr != guard.object_renames[0].from.ptr);
    const bytes = try std.json.Stringify.valueAlloc(a, copy, .{});
    defer a.free(bytes);
    var parsed = try record_reader.parseFromSlice(RelationMutationGuard, a, bytes, .{});
    defer parsed.deinit();
    try parsed.value.validate();
    try std.testing.expectEqualDeep(guard.object_renames, parsed.value.object_renames);
    try std.testing.expectError(error.InvalidCatalogMutation, validateCreationSources(&.{guard}));
    try std.testing.expectError(error.InvalidCatalogMutation, (ObjectAnnotationRead{ .guard = guard, .key = .{ .kind = .constraint, .name = "old_key" } }).validate());
}

test "catalog object rename guards own explicit handoffs preserve canonical legacy wires and release failed allocations" {
    try relationRenameGuardOwnershipCase(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, relationRenameGuardOwnershipCase, .{});
}

pub fn requireLogicalRelationDelta(a: std.mem.Allocator, reader: anytype, delta: Delta) !void {
    var removed: std.AutoHashMapUnmanaged(u64, Resource) = .empty;
    defer removed.deinit(a);
    for (delta.removes) |claim| if (claim.kind == .table) {
        const actual = (try reader.byId(.table, claim.id)) orelse return error.CatalogGenerationChanged;
        if (actual.sql_relation_id != claim.sql_relation_id) return error.CatalogGenerationChanged;
        const oid = actual.sql_relation_id orelse continue;
        const slot = try removed.getOrPut(a, oid);
        if (slot.found_existing) return error.InvalidCatalogMutation;
        slot.value_ptr.* = actual;
    };
    var selected: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer selected.deinit(a);
    for (delta.upserts) |record| {
        try record.validateLogicalRelationId();
        if (record.kind != .table) continue;
        const prior = try reader.byId(.table, record.id);
        const logical = record.sql_relation_id orelse {
            if (prior) |value| if (value.sql_relation_id != null) return error.InvalidCatalogMutation;
            continue;
        };
        if ((try selected.getOrPut(a, logical)).found_existing) return error.InvalidCatalogMutation;
        if (prior != null and prior.?.sql_relation_id != null) {
            if (prior.?.sql_relation_id.? != logical) return error.InvalidCatalogMutation;
        } else {
            try requireRelationOid(logical);
            if (removed.get(logical)) |removed_prior| {
                if (removed_prior.id == record.id or removed_prior.parent_id != record.parent_id or !std.mem.eql(u8, removed_prior.name, record.name)) return error.InvalidCatalogMutation;
            } else {
                // No caller may donate an archived or canceled object's OID.
                // A fresh allocation consumes the current counter; a staged
                // publication must rejoin its exact retained reservation.
                const fresh = logical >= reader.nextCatalogId() and logical < delta.next_id;
                const reserved = if (@hasDecl(@TypeOf(reader), "reservedLogicalRelation")) try reader.reservedLogicalRelation(record) else false;
                if (!fresh and !reserved) return error.InvalidCatalogMutation;
            }
        }
        if (try reader.tableByLogicalRelationId(logical)) |logical_owner| if (logical_owner.id != record.id) {
            if (record.sql_relation_id == null or !removed.contains(logical)) return error.InvalidCatalogMutation;
        };
    }
}

test "SQL logical relation identity is canonical unique and survives physical swaps and rollback" {
    const a = std.testing.allocator;
    const original: Resource = .{ .kind = .table, .id = 7, .sql_relation_id = 7, .parent_id = 2, .name = "items", .storage_name = "physical:7" };
    const bytes = try std.json.Stringify.valueAlloc(a, original, .{});
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "sql_relation_id") != null);
    var next = try original.withPhysicalRelationId(11);
    next.storage_name = "physical:11";
    try std.testing.expectEqual(@as(u64, 7), next.effectiveLogicalRelationId());
    var mutable = try MutableState.clone(a, .{ .next_id = 12, .resources = &.{original} });
    defer mutable.deinit();
    var removed = [_]Resource{original};
    var replacement = [_]Resource{next};
    var changed = try mutable.apply(.{ .removes = &removed, .upserts = &replacement, .next_id = 12 });
    try std.testing.expectEqual(@as(u64, 11), mutable.index.tableByLogicalRelationId(7).?.id);
    try std.testing.expect(mutable.index.byId(.table, 7) == null);
    changed.finish(&mutable, false);
    try std.testing.expectEqual(@as(u64, 7), mutable.index.tableByLogicalRelationId(7).?.id);
    changed = try mutable.apply(.{ .removes = &removed, .upserts = &replacement, .next_id = 12 });
    changed.finish(&mutable, true);
    var duplicate = next;
    duplicate.id = 13;
    duplicate.name = "copy";
    duplicate.storage_name = "physical:13";
    var duplicate_records = [_]Resource{duplicate};
    try std.testing.expectError(error.InvalidCatalogMutation, mutable.apply(.{ .removes = &.{}, .upserts = &duplicate_records, .next_id = 14 }));
    var cold = try StateIndex.init(a, mutable.value);
    defer cold.deinit(a);
    try std.testing.expectEqual(@as(u64, 11), cold.tableByLogicalRelationId(7).?.id);
    try std.testing.expectEqual(@as(?u64, 7), (try next.withPhysicalRelationId(7)).sql_relation_id);
    var changed_id = next;
    changed_id.sql_relation_id = 8;
    var changed_id_records = [_]Resource{changed_id};
    try std.testing.expectError(error.InvalidCatalogMutation, mutable.apply(.{ .removes = &.{}, .upserts = &changed_id_records, .next_id = 14 }));
    var bad_kind = next;
    bad_kind.kind = .database;
    try std.testing.expectError(error.InvalidCatalogRecord, bad_kind.validateLogicalRelationId());
    var shadow = original;
    shadow.name = "shadow";
    shadow.storage_name = "physical:shadow";
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, .{ .next_id = 14, .resources = &.{ next, shadow } }));
}

test "SQL relation OIDs consume catalog slots independently of unsigned physical identities" {
    const a = std.testing.allocator;
    const physical = std.math.maxInt(u64) - 1;
    const request: Mutation = .{ .action = .create, .kind = .table, .name = "items", .table_id = physical, .storage_name = "opaque:first" };
    var legacy = try plan(a, .{}, request, &.{});
    defer legacy.deinit(a);
    try std.testing.expect(legacy.upserts[0].sql_relation_id == null);
    try std.testing.expectEqual(@as(u64, 4), legacy.next_id);
    var state = try MutableState.clone(a, .{});
    defer state.deinit();
    var created = try planSqlOids(a, state.value, request, &.{});
    defer created.deinit(a);
    try std.testing.expectEqual(@as(u64, 3), created.upserts[0].effectiveLogicalRelationId());
    try std.testing.expectEqual(@as(u64, physical), created.upserts[0].id);
    var applied = try state.apply(created);
    applied.finish(&state, true);
    const prior = state.index.byId(.table, physical).?;
    var successor = try prior.withPhysicalRelationId(physical - 1);
    successor.storage_name = "opaque:next";
    var removed = [_]Resource{prior};
    var upserts = [_]Resource{successor};
    applied = try state.apply(.{ .upserts = &upserts, .removes = &removed, .next_id = state.value.next_id });
    applied.finish(&state, false);
    try std.testing.expectEqual(@as(u64, physical), state.index.tableByLogicalRelationId(3).?.id);
    applied = try state.apply(.{ .upserts = &upserts, .removes = &removed, .next_id = state.value.next_id });
    applied.finish(&state, true);
    try std.testing.expectEqual(@as(u64, physical - 1), state.index.tableByLogicalRelationId(3).?.id);
    try std.testing.expectError(error.CatalogGenerationChanged, planWithTopology(a, MemoryReader{ .index = &state.index, .tables = &.{} }, state.value.next_id, .{ .action = .drop, .kind = .table, .name = "items", .table_id = prior.id, .storage_name = prior.storage_name }, true));
    var dropped = try planWithTopology(a, MemoryReader{ .index = &state.index, .tables = &.{} }, state.value.next_id, .{ .action = .drop, .kind = .table, .name = "items", .table_id = successor.id, .storage_name = successor.storage_name }, true);
    defer dropped.deinit(a);
    applied = try state.apply(dropped);
    applied.finish(&state, true);
    var recreated = try planSqlOids(a, state.value, request, &.{});
    defer recreated.deinit(a);
    try std.testing.expectEqual(@as(u64, 4), recreated.upserts[0].effectiveLogicalRelationId());
    // Neither canceled nor archived identities can be donated by a caller.
    recreated.upserts[0].sql_relation_id = 3;
    try std.testing.expectError(error.InvalidCatalogMutation, state.apply(recreated));
    try std.testing.expectError(error.CatalogIdExhausted, planSqlOids(a, .{ .next_id = max_relation_oid + 1 }, request, &.{}));
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, .{ .next_id = 3, .resources = &.{prior} }));
}

test "SQL relation OID allocation separates physical identity and detects occupied logical counters" {
    const Reader = struct {
        pub fn tableByLogicalRelationId(_: @This(), id: u64) !?Resource {
            return if (id == 6) .{ .kind = .table, .id = 17, .sql_relation_id = 6, .parent_id = 2, .name = "occupied", .storage_name = "occupied" } else null;
        }
    };
    try std.testing.expectEqual(@as(u64, 3), try nextRelationOid(Reader{}, 3));
    try std.testing.expectError(error.InvalidCatalogRecord, nextRelationOid(Reader{}, 6));
    try std.testing.expectEqual(max_relation_oid, try nextRelationOid(Reader{}, max_relation_oid));
    try std.testing.expectError(error.CatalogIdExhausted, nextRelationOid(Reader{}, max_relation_oid + 1));
    const first: Resource = .{ .kind = .table, .id = 3, .sql_relation_id = 7, .parent_id = 2, .name = "first", .storage_name = "physical:3" };
    const second: Resource = .{ .kind = .table, .id = 7, .sql_relation_id = 8, .parent_id = 2, .name = "second", .storage_name = "physical:7" };
    var index = try StateIndex.init(std.testing.allocator, .{ .next_id = 9, .resources = &.{ first, second } });
    defer index.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 3), index.tableByLogicalRelationId(7).?.id);
    try std.testing.expectEqual(@as(u64, 7), index.byId(.table, 7).?.id);
}

test "system catalog published graph kind remains before branch SQL kinds" {
    try std.testing.expectEqual(@as(u8, 0), @backingInt(Kind.database));
    try std.testing.expectEqual(@as(u8, 4), @backingInt(Kind.query_source));
    try std.testing.expectEqual(@as(u8, 5), @backingInt(Kind.graph));
    try std.testing.expect(@backingInt(Kind.view) > @backingInt(Kind.graph));
    try std.testing.expectEqual(ParentScope.global, parentScope(.graph));
    try std.testing.expectEqual(ParentScope.namespace, parentScope(.view));
}

test "system catalog security label resources preserve owned values and reject unstable table identity" {
    const a = std.testing.allocator;
    const labels = [_]security_labels.Entry{.{
        .provider = "antfly",
        .label = "internal",
        .policy_digest = security_labels.native_policy_digest,
    }};
    var resource: Resource = .{ .kind = .table, .id = 100, .name = "t", .sql_security_labels = &labels };
    try std.testing.expectError(error.InvalidCatalogRecord, resource.validateLogicalRelationId());
    resource.sql_relation_id = 7;
    try resource.validateLogicalRelationId();
    const owned = try cloneResource(a, resource);
    defer freeResource(a, owned);
    try std.testing.expect(owned.sql_security_labels[0].label.ptr != resource.sql_security_labels[0].label.ptr);
    const encoded = try std.json.Stringify.valueAlloc(a, owned, .{});
    defer a.free(encoded);
    var decoded = try std.json.parseFromSlice(Resource, a, encoded, .{});
    defer decoded.deinit();
    try decoded.value.validateLogicalRelationId();
    try std.testing.expectEqualStrings("internal", decoded.value.sql_security_labels[0].label);
    const replacement = try resource.withPhysicalRelationId(101);
    try std.testing.expectEqual(resource.sql_relation_id, replacement.sql_relation_id);
    try std.testing.expectEqualStrings("internal", replacement.sql_security_labels[0].label);
    resource.sql_security_labels = &.{};
    const unlabeled = try std.json.Stringify.valueAlloc(a, resource, .{});
    defer a.free(unlabeled);
    try std.testing.expect(std.mem.indexOf(u8, unlabeled, "sql_security_labels") == null);
}

test "system catalog ICU collation retains scoped identity across serialization and rename" {
    const a = std.testing.allocator;
    const types = @import("collations.zig");
    const record: types.Record = .{
        .reference = .{ .database_id = 1, .namespace_id = 2, .id = 3, .origin_id = @splat(5), .generation = 1 },
        .definition = .{ .locale = "und-u-ks-level2", .version = .{ .collation = .{ 153, 120, 0, 0 }, .uca = .{ 15, 1, 0, 0 } }, .owner = .auth_disabled },
    };
    const definition = try record.encode(a);
    defer a.free(definition);
    var resources = [_]Resource{
        .{ .kind = .database, .id = 1, .name = "db" },
        .{ .kind = .namespace, .id = 2, .parent_id = 1, .name = "public" },
        .{ .kind = .collation, .id = 3, .parent_id = 2, .name = "before", .source_json = definition },
    };
    const state = State{ .next_id = 4, .resources = &resources };
    var index = try StateIndex.init(a, state);
    defer index.deinit(a);
    try std.testing.expectEqualStrings("before", index.byId(.collation, 3).?.name);
    resources[2].name = "after";
    const encoded = try std.json.Stringify.valueAlloc(a, state, .{});
    defer a.free(encoded);
    var decoded = try std.json.parseFromSlice(State, a, encoded, .{});
    defer decoded.deinit();
    var renamed = try StateIndex.init(a, decoded.value);
    defer renamed.deinit(a);
    const rebound = renamed.byId(.collation, 3).?;
    try std.testing.expectEqualStrings("after", rebound.name);
    var parsed = try types.Record.decode(a, rebound.source_json);
    defer parsed.deinit();
    try record.bound().requireRecord(parsed.value);
    resources[2].parent_id = 1;
    try std.testing.expectError(error.InvalidCatalogRecord, StateIndex.init(a, state));
}

test "system catalog collation planner fences create scope and rename or drop by reference" {
    const a = std.testing.allocator;
    const types = @import("collations.zig");
    const resources = [_]Resource{
        .{ .kind = .database, .id = 1, .name = "db" },
        .{ .kind = .namespace, .id = 2, .parent_id = 1, .name = "public" },
    };
    var initial = try StateIndex.init(a, .{ .next_id = 3, .resources = &resources });
    defer initial.deinit(a);
    const reader: MemoryReader = .{ .index = &initial, .tables = &.{} };
    var declaration: types.Create = .{
        .expected_database_id = 1,
        .expected_namespace_id = 2,
        .origin_id = @splat(7),
        .definition = .{ .locale = "und-u-ks-level2", .version = .{ .collation = .{ 153, 120, 0, 0 }, .uca = .{ 15, 1, 0, 0 } }, .owner = .auth_disabled },
    };
    const declaration_json = try std.json.Stringify.valueAlloc(a, declaration, .{});
    defer a.free(declaration_json);
    const create: Mutation = .{ .kind = .collation, .action = .create, .name = "ordering", .database = "db", .source_json = declaration_json };
    try std.testing.expectError(error.CatalogRoutineAdmissionRequired, planWithReader(a, reader, 3, create));
    var created = try planCollation(a, reader, 3, create);
    defer created.deinit(a);
    var record = try types.Record.decode(a, created.upserts[0].source_json);
    defer record.deinit();
    try std.testing.expectEqual(@as(u64, 3), record.value.reference.id);
    try std.testing.expectEqual(@as(u64, 4), created.next_id);

    declaration.expected_namespace_id = 9;
    const stale_json = try std.json.Stringify.valueAlloc(a, declaration, .{});
    defer a.free(stale_json);
    var stale_create = create;
    stale_create.source_json = stale_json;
    try std.testing.expectError(error.CatalogGenerationChanged, planCollation(a, reader, 3, stale_create));

    var current = try StateIndex.init(a, .{ .next_id = 4, .resources = &(resources ++ [_]Resource{created.upserts[0]}) });
    defer current.deinit(a);
    const view: MemoryReader = .{ .index = &current, .tables = &.{} };
    var rename: Mutation = .{ .kind = .collation, .action = .rename, .name = "ordering", .new_name = "renamed", .database = "db", .expected_collation = record.value.reference };
    var renamed = try planCollation(a, view, 4, rename);
    defer renamed.deinit(a);
    try std.testing.expectEqualStrings("renamed", renamed.upserts[0].name);
    try std.testing.expectEqualStrings(created.upserts[0].source_json, renamed.upserts[0].source_json);
    rename.expected_collation.?.origin_id[0] ^= 1;
    try std.testing.expectError(error.CatalogGenerationChanged, planCollation(a, view, 4, rename));

    const drop: Mutation = .{ .kind = .collation, .action = .drop, .name = "ordering", .database = "db", .expected_collation = record.value.reference };
    try std.testing.expectError(error.CatalogRoutineAdmissionRequired, planCollation(a, view, 4, drop));
}
