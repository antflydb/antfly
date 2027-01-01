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

//! SQL DDL lowers into the existing native catalog/schema authority.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const stable_sort = @import("../common/stable_sort.zig");
const ast = @import("ast.zig");
const catalog = @import("catalog.zig");

pub const Output = struct { command_tag: []const u8, mutation_outcome: ?catalog.MutationOutcome, receipt: ?catalog.DdlReceipt = null, catalog_receipt: ?catalog.CatalogOperationReceipt = null };

pub fn accepts(statement: ast.Statement) bool {
    return switch (statement) {
        .create_table, .drop_table, .catalog_ddl, .policy_ddl => true,
        else => false,
    };
}

fn generatedConstraintNamesAlloc(a: std.mem.Allocator, create: ast.CreateTable) ![]const []const u8 {
    var count: usize = 0;
    for (create.constraints) |constraint| if (constraint.generatedConstraintName() != null) {
        count += 1;
    };
    if (count == 0) return &.{};
    const result = try a.alloc([]const u8, count);
    var index: usize = 0;
    for (create.constraints) |constraint| if (constraint.generatedConstraintName()) |name| {
        result[index] = name;
        index += 1;
    };
    return result;
}

/// Classify the response before consulting any backend or effectful provider.
/// Trigger attachments intentionally have no column schema_change.
fn commandTag(statement: ast.Statement) ![]const u8 {
    return switch (statement) {
        .create_table => "CREATE TABLE",
        .drop_table => "DROP TABLE",
        .policy_ddl => |ddl| switch (ddl.action) {
            .create => if (ddl.tenant_key != null) "ALTER TABLE" else "CREATE POLICY",
            .alter => "ALTER POLICY",
            .drop => "DROP POLICY",
            .enable => "ALTER TABLE ENABLE ROW LEVEL SECURITY",
            .disable => "ALTER TABLE DISABLE ROW LEVEL SECURITY",
        },
        .catalog_ddl => |ddl| if (ddl.replication) |replication| tag: {
            try replication.validateClassification(ddl);
            break :tag replication.commandTag();
        } else if (ddl.kind == .publication or ddl.kind == .subscription) return error.InvalidSqlSyntax else if (ddl.partition != null) tag: {
            if (ddl.kind != .table or ddl.action != .alter_schema or ddl.schema_change != null or ddl.trigger != null) return error.InvalidSqlSyntax;
            break :tag "ALTER TABLE";
        } else if (ddl.trigger) |trigger| tag: {
            if (ddl.kind != .table or ddl.action != .alter_schema or ddl.schema_change != null) return error.InvalidSqlSyntax;
            break :tag switch (trigger.operation) {
                .create => "CREATE TRIGGER",
                .drop => "DROP TRIGGER",
            };
        } else if (ddl.authorization) |intent| switch (intent.operation) {
            .grant => switch (intent.scope) {
                .defaults => "ALTER DEFAULT PRIVILEGES",
                .roles => "GRANT ROLE",
                else => "GRANT",
            },
            .revoke => switch (intent.scope) {
                .defaults => "ALTER DEFAULT PRIVILEGES",
                .roles => "REVOKE ROLE",
                else => "REVOKE",
            },
            .create_role => "CREATE ROLE",
            .drop_role => "DROP ROLE",
        } else switch (ddl.action) {
            .maintenance => switch ((ddl.maintenance orelse return error.InvalidSqlSyntax).operation) {
                .vacuum => "VACUUM",
                .analyze => "ANALYZE",
                .reindex => "REINDEX",
                .cluster => "CLUSTER",
            },
            .comment => "COMMENT",
            .security_label => "SECURITY LABEL",
            .populate => return error.UnsupportedSqlExecution,
            .setting_default => if (ddl.kind == .database) "ALTER DATABASE" else "ALTER ROLE",
            .alter_sequence => "ALTER SEQUENCE",
            .truncate => "TRUNCATE TABLE",
            .alter_schema => if (ddl.kind == .extension) "ALTER EXTENSION" else if (ddl.kind == .named_type) (if (ddl.named_type_kind == .domain) "ALTER DOMAIN" else "ALTER TYPE") else switch (ddl.schema_change orelse return error.InvalidSqlSyntax) {
                .create_index => "CREATE INDEX",
                .drop_index => "DROP INDEX",
                else => "ALTER TABLE",
            },
            .create => switch (ddl.kind) {
                .database => "CREATE DATABASE",
                .namespace => "CREATE SCHEMA",
                .tablespace => "CREATE TABLESPACE",
                .index => "CREATE INDEX",
                .view => "CREATE VIEW",
                .role => "CREATE ROLE",
                .sequence => "CREATE SEQUENCE",
                .function => "CREATE FUNCTION",
                .procedure => "CREATE PROCEDURE",
                .operator => "CREATE OPERATOR",
                .aggregate => "CREATE AGGREGATE",
                .cast => "CREATE CAST",
                .extension => "CREATE EXTENSION",
                .collation => "CREATE COLLATION",
                .named_type => if (ddl.named_type_kind == .domain) "CREATE DOMAIN" else "CREATE TYPE",
                .table, .publication, .subscription => return error.InvalidSqlSyntax,
            },
            .drop => switch (ddl.kind) {
                .database => "DROP DATABASE",
                .namespace => "DROP SCHEMA",
                .tablespace => "DROP TABLESPACE",
                .index => "DROP INDEX",
                .view => if (ddl.materialized) "DROP MATERIALIZED VIEW" else "DROP VIEW",
                .role => "DROP ROLE",
                .sequence => "DROP SEQUENCE",
                .function => "DROP FUNCTION",
                .procedure => "DROP PROCEDURE",
                .operator => "DROP OPERATOR",
                .aggregate => "DROP AGGREGATE",
                .cast => "DROP CAST",
                .extension => "DROP EXTENSION",
                .collation => "DROP COLLATION",
                .named_type => if (ddl.named_type_kind == .domain) "DROP DOMAIN" else "DROP TYPE",
                .table, .publication, .subscription => return error.InvalidSqlSyntax,
            },
            .rename, .set_tablespace => switch (ddl.kind) {
                .database => "ALTER DATABASE",
                .namespace => "ALTER SCHEMA",
                .tablespace => "ALTER TABLESPACE",
                .table => "ALTER TABLE",
                .index => "ALTER INDEX",
                .view => "ALTER VIEW",
                .role => "ALTER ROLE",
                .sequence => "ALTER SEQUENCE",
                .function => "ALTER FUNCTION",
                .procedure => "ALTER PROCEDURE",
                .operator => "ALTER OPERATOR",
                .aggregate => "ALTER AGGREGATE",
                .cast => "ALTER CAST",
                .extension => "ALTER EXTENSION",
                .collation => "ALTER COLLATION",
                .publication, .subscription => return error.InvalidSqlSyntax,
                .named_type => if (ddl.named_type_kind == .domain) "ALTER DOMAIN" else "ALTER TYPE",
            },
        },
        else => return error.UnsupportedSqlExecution,
    };
}

pub fn execute(allocators: catalog.DdlAllocators, backend: catalog.Backend, input: ast.Statement) !Output {
    if (input == .create_table and input.create_table.managed_encryption != null) {
        if (!backend.supports_managed_table_enrollment) return error.UnsupportedSqlExecution;
        try requireManagedCreateForm(input.create_table);
    }
    if (input == .catalog_ddl and input.catalog_ddl.partition != null and !backend.supports_native_partition_membership) return error.UnsupportedSqlExecution;
    const command_tag = try commandTag(input);
    const alloc = allocators.scratch;
    var type_region = std.heap.ArenaAllocator.init(alloc);
    defer type_region.deinit();
    var statement = input;
    if (input == .create_table) {
        const needed = for (input.create_table.columns) |column| {
            if (column.named_type != null) break true;
        } else false;
        if (needed and input.create_table.like_tables.len == 0) {
            const resolver = backend.resolve_declared_types orelse return error.UnsupportedSqlExecution;
            statement.create_table = try resolver.resolve(resolver.ptr, type_region.allocator(), input.create_table);
        }
    }
    if (statement == .create_table and statement.create_table.persistence != .permanent and !backend.supports_native_relation_lifetimes)
        return error.UnsupportedSqlExecution;
    if (statement == .catalog_ddl and (statement.catalog_ddl.action == .populate or (statement.catalog_ddl.materialized and statement.catalog_ddl.action != .drop))) return error.UnsupportedSqlExecution;
    const dispatch = backend.vtable.ddl orelse return error.UnsupportedSqlExecution;
    try backend.vtable.checkpoint(backend.ptr);
    if (statement == .create_table and (statement.create_table.partition_by != null or statement.create_table.partition_of != null)) {
        if (!backend.supports_native_partition_membership or statement.create_table.like_tables.len != 0 or statement.create_table.document != null)
            return error.UnsupportedSqlExecution;
    }
    const copies_definition = statement == .create_table and statement.create_table.like_tables.len != 0;
    if (!copies_definition) if (backend.validate_persisted_expressions) |validate| try validate.validate(validate.ptr, alloc, statement);
    const preparation: @import("immutable_plan.zig").Limits = if (backend.scalar_control) |control| .{ .checkpoint = control.checkpoint, .checkpoint_context = control.ptr } else .{};
    const generated_names = if (statement == .create_table) try generatedConstraintNamesAlloc(alloc, statement.create_table) else &.{};
    defer alloc.free(generated_names);
    var column_sequences: std.ArrayList(@import("../system_catalog/column_sequences.zig").Creation) = .empty;
    defer column_sequences.deinit(alloc);
    if (statement == .create_table) for (statement.create_table.columns) |column| {
        if (column.sequence) |intent| try column_sequences.append(alloc, intent);
    };
    const request: catalog.Ddl = switch (statement) {
        .create_table => |create| .{ .create_table = if (copies_definition) copied: {
            const provider = backend.prepare_definition_copy orelse return error.UnsupportedSqlExecution;
            break :copied try provider.prepare(provider.ptr, type_region.allocator(), create, preparation);
        } else .{ .name = create.table, .partition_by = create.partition_by, .partition_of = create.partition_of, .managed_enrollment = create.managed_encryption != null, .managed_cluster_enrollment = if (create.managed_encryption) |policy| policy.cluster else null, .persistence = create.persistence, .on_commit = create.on_commit, .schema_json = if (create.partition_of != null) try alloc.dupe(u8, "{}") else try createSchemaAllocWithLimits(alloc, create, preparation), .if_not_exists = create.if_not_exists, .tablespace = create.tablespace, .generated_constraint_names = generated_names, .column_sequences = column_sequences.items } },
        .drop_table => |drop| .{ .drop_table = drop },
        .catalog_ddl => |ddl| .{ .catalog_ddl = ddl },
        .policy_ddl => |ddl| .{ .policy_ddl = ddl },
        else => return error.UnsupportedSqlExecution,
    };

    if (request == .create_table and request.create_table.existing) return .{ .command_tag = "CREATE TABLE", .mutation_outcome = null };
    defer if (request == .create_table and !copies_definition) {
        alloc.free(request.create_table.schema_json);
    };
    try backend.vtable.checkpoint(backend.ptr);
    const outcome = try dispatch(backend.ptr, allocators, request);
    if (request == .create_table and request.create_table.managed_enrollment) try requireManagedReceipt(request.create_table.name, request.create_table.managed_cluster_enrollment, outcome);
    return .{ .command_tag = if (outcome.mutation_outcome == .committed_pending or (outcome.receipt != null and outcome.receipt.?.state != .ready) or (outcome.catalog_receipt != null and (outcome.catalog_receipt.?.state == .unknown or outcome.catalog_receipt.?.state == .pending))) "DDL PENDING" else command_tag, .mutation_outcome = outcome.mutation_outcome, .receipt = outcome.receipt, .catalog_receipt = outcome.catalog_receipt };
}

/// A backend can report pending work after durable admission. A successful
/// managed CREATE must identify the actual physical enrollment, including
/// after an interrupted DDL. Never tell a client to retry a dispatched write.
fn requireManagedReceipt(name: ast.Name, cluster: ?ast.ManagedClusterEnrollment, outcome: catalog.DdlOutcome) !void {
    const receipt = outcome.receipt orelse return error.SqlMutationOutcomeUnknown;
    if (!std.mem.eql(u8, receipt.table, name.table) or receipt.database.len == 0 or receipt.namespace.len == 0)
        return error.SqlMutationOutcomeUnknown;
    if (name.database) |database| if (!std.mem.eql(u8, database, receipt.database)) return error.SqlMutationOutcomeUnknown;
    if (name.namespace) |ns| if (!std.mem.eql(u8, ns, receipt.namespace)) return error.SqlMutationOutcomeUnknown;
    if (cluster) |binding| {
        const enrollment_id = std.fmt.bytesToHex(binding.enrollment_id, .lower);
        if (!std.mem.eql(u8, receipt.idempotency_key orelse return error.SqlMutationOutcomeUnknown, &enrollment_id))
            return error.SqlMutationOutcomeUnknown;
        if (receipt.enrolled_file_id != null) return error.SqlMutationOutcomeUnknown;
    }
    if (receipt.state != .ready) return;
    const table_id = std.fmt.parseUnsigned(u64, receipt.table_id, 10) catch return error.SqlMutationOutcomeUnknown;
    if (table_id == 0) return error.SqlMutationOutcomeUnknown;
    const id = (if (cluster != null) receipt.managed_installation_digest else receipt.enrolled_file_id) orelse return error.SqlMutationOutcomeUnknown;
    if (id.len != (if (cluster != null) @as(usize, 64) else 32)) return error.SqlMutationOutcomeUnknown;
    for (id) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.SqlMutationOutcomeUnknown;
}

test "protected SQL CREATE requires an authenticated physical completion receipt" {
    const name: ast.Name = .{ .database = "clinic", .namespace = "public", .table = "reports" };
    var receipt: catalog.DdlReceipt = .{ .database = "clinic", .namespace = "public", .table = "reports", .table_id = "8", .schema_version = 1, .state = .ready };
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, requireManagedReceipt(name, null, .{}));
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, requireManagedReceipt(name, null, .{ .receipt = receipt }));
    receipt.enrolled_file_id = "00112233445566778899aabbccddeefg";
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, requireManagedReceipt(name, null, .{ .receipt = receipt }));
    receipt.enrolled_file_id = "00112233445566778899aabbccddeeff";
    try requireManagedReceipt(name, null, .{ .receipt = receipt });
    receipt.table = "other";
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, requireManagedReceipt(name, null, .{ .receipt = receipt }));
    receipt.table = "reports";
    receipt.state = .pending;
    receipt.enrolled_file_id = null;
    try requireManagedReceipt(name, null, .{ .mutation_outcome = .committed_pending, .receipt = receipt });
    const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, receipt, .{});
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "enrolled_file_id") == null);
}

/// Result belongs to the caller; temporary objects are bounded by the caller's
/// SQL statement budget. No caller-selected schema generation is introduced.
pub fn createSchemaAlloc(alloc: std.mem.Allocator, create: ast.CreateTable) anyerror![]u8 {
    return createSchemaAllocWithLimits(alloc, create, .{});
}

test "SQL document table declarations share native validation and retain exact schemas" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            var compiled = try @import("compiler.zig").compile(a,
                \\CREATE TABLE IF NOT EXISTS docs () WITH (antfly.storage_mode = 'document', antfly.default_type = 'doc', antfly.enforce_types = true)
                \\DOCUMENT SCHEMA doc AS JSON '{"type":"object","properties":{"title":{"type":"text"},"counter":{"type":"number","minimum":9007199254740993}}}'
            , .{});
            defer compiled.deinit();
            const create = compiled.statement.create_table;
            try std.testing.expect(create.if_not_exists);
            try std.testing.expectEqual(@as(usize, 0), create.columns.len);
            try std.testing.expectEqual(@as(usize, 1), create.document.?.schemas.len);
            const bytes = try createSchemaAlloc(a, create);
            defer a.free(bytes);
            var parsed = try @import("../schema/mod.zig").parseValidatedTableSchema(a, bytes);
            defer parsed.deinit(a);
            try std.testing.expectEqual(.document, parsed.storage_mode);
            try std.testing.expectEqualStrings("doc", parsed.default_type);
            try std.testing.expect(parsed.enforce_types);
            try std.testing.expectEqual(@as(usize, 1), parsed.document_schemas.len);
            var json = try std.json.parseFromSlice(std.json.Value, a, bytes, .{ .parse_numbers = false });
            defer json.deinit();
            const schemas = json.value.object.get("document_schemas").?.object;
            const minimum = schemas.get("doc").?.object.get("schema").?.object.get("properties").?.object.get("counter").?.object.get("minimum").?;
            try std.testing.expectEqualStrings("9007199254740993", minimum.number_string);
        }
    };
    try Check.run(std.testing.allocator);
    // Arena growth may resize in place on one pass and relocate on another;
    // the stable allocator keeps the allocation sequence identical.
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "SQL document table rejects invalid schemas before backend dispatch" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "{", "[]", "{\"type\":\"invalid\"}", "{\"type\":\"object\",\"properties\":42}" }) |invalid| {
        const statement = try std.fmt.allocPrint(a, "CREATE TABLE docs () WITH (antfly.storage_mode='document',antfly.default_type='doc') DOCUMENT SCHEMA doc AS JSON '{s}'", .{invalid});
        defer a.free(statement);
        var compiled = try @import("compiler.zig").compile(a, statement, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, createSchemaAlloc(a, compiled.statement.create_table));
    }
}

test "SQL document table native admission rejects reserved keyword typos without invalidating stored schemas" {
    const a = std.testing.allocator;
    const native_schema = @import("../schema/table_schema_impl.zig");
    const legacy =
        \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","x-antfly-unknown":true}}}}
    ;
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, native_schema.parseSchemaUpdateRequest(a, legacy));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, native_schema.parseCreateSchemaRequest(a, legacy));
    var stored = try native_schema.parseSchema(a, legacy);
    defer stored.deinit(a);
    const recovered = try native_schema.parseStoredCreateSchemaRequest(a, legacy);
    defer a.free(recovered);
    try std.testing.expect(std.mem.indexOf(u8, recovered, "x-antfly-unknown") != null);
    const valid =
        \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","x-antfly-include-in-all":true,"x-vendor-note":true,"default":{"dynamic_templates":"business data"},"properties":{"dynamic_templates":{"type":"string"},"title":{"type":"text","x-antfly-include-in-all":true}}}}}}
    ;
    const accepted = try native_schema.parseSchemaUpdateRequest(a, valid);
    defer a.free(accepted);
    for ([_][]const u8{
        "{\"type\":\"object\",\"dynamic_templates\":\"bad\"}",
        "{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\",\"x-antfly-typo\":true}}}",
        "{\"type\":\"object\",\"$defs\":{\"bad\":{\"type\":\"string\",\"x-antfly-typo\":true}}}",
    }) |invalid| {
        const input = try std.fmt.allocPrint(a, "{{\"document_schemas\":{{\"doc\":{{\"schema\":{s}}}}}}}", .{invalid});
        defer a.free(input);
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, native_schema.parseSchemaUpdateRequest(a, input));
    }
}

test "SQL original document table schema rejections validate before catalog mutation" {
    var corpus = try @import("parity_fixtures.zig").Corpus.init(std.testing.allocator);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0780", "sql-0783", "sql-0784" }) |id| {
        const original = try corpus.get(id);
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, original.sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, createSchemaAlloc(std.testing.allocator, compiled.statement.create_table));
    }
}

fn coveringConstraintDeclaration(backing: std.mem.Allocator) !void {
    var arena = std.heap.ArenaAllocator.init(backing);
    defer arena.deinit();
    const a = arena.allocator();
    const compiler = @import("compiler.zig");
    const schema_api = @import("../schema/mod.zig");
    var create = try compiler.compile(a, "CREATE TABLE items(id bigint, label text, CONSTRAINT covered PRIMARY KEY(id) INCLUDE(label,label,id))", .{});
    defer create.deinit();
    const bytes = try createSchemaAlloc(a, create.statement.create_table);
    var parsed = try schema_api.parseValidatedTableSchema(a, bytes);
    defer parsed.deinit(a);
    const runtime = try schema_api.deriveRuntimeTableSchema(a, parsed);
    defer @import("../storage/schema.zig").freeSchema(a, runtime);
    const uniques = try parsed.relationalUniqueDefinitions(a);
    try std.testing.expectEqual(@as(usize, 1), uniques.len);
    try std.testing.expectEqual(@as(usize, 1), uniques[0].columns.len);
    try std.testing.expectEqualStrings("id", uniques[0].columns[0]);
    // Declared payloads retain PostgreSQL's duplicate-column spelling. The
    // native ordinal cover is compact and never widens the key domain.
    try std.testing.expectEqual(@as(usize, 3), uniques[0].include_columns.len);
    const physical = (try parsed.relationalIndexDefinitions(a)).?;
    try std.testing.expectEqual(@as(usize, 1), physical.len);
    try std.testing.expectEqualStrings("covered", physical[0].name);
    try std.testing.expectEqual(@as(usize, 1), physical[0].keys.len);
    try std.testing.expectEqual(@as(usize, 1), physical[0].include_columns.len);
    try std.testing.expectEqualStrings("label", physical[0].include_columns[0]);
    for (runtime.relational_columns) |column| {
        if (std.mem.eql(u8, column.name, "label")) try std.testing.expect(column.allows_null);
        if (std.mem.eql(u8, column.name, "id")) try std.testing.expect(!column.allows_null);
    }
    const paths = try @import("catalog.zig").IndexDefinition.deriveLeaky(a, a, parsed, runtime);
    try std.testing.expectEqual(@as(usize, 1), paths.len);
    try std.testing.expectEqualStrings("label", paths[0].include_columns[0]);
    var candidate = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .parse_numbers = false });
    var rename = try compiler.compile(a, "ALTER TABLE items RENAME CONSTRAINT covered TO renamed", .{});
    defer rename.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(a, &candidate, rename.statement.catalog_ddl));
    const renamed = try std.json.Stringify.valueAlloc(a, candidate, .{});
    var successor = try schema_api.parseValidatedTableSchema(a, renamed);
    defer successor.deinit(a);
    try std.testing.expectEqualStrings("renamed", (try successor.relationalIndexDefinitions(a)).?[0].name);
    var drop = try compiler.compile(a, "ALTER TABLE items DROP CONSTRAINT renamed", .{});
    defer drop.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(a, &candidate, drop.statement.catalog_ddl));
    var removed = try schema_api.parseValidatedTableSchema(a, try std.json.Stringify.valueAlloc(a, candidate, .{}));
    defer removed.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), removed.coveringConstraintCount());
    try std.testing.expectEqual(@as(usize, 0), (try removed.relationalUniqueDefinitions(a)).len);
    try std.testing.expect((try removed.relationalIndexDefinitions(a)) == null);
}

test "SQL covering constraints share native access paths without widening key semantics" {
    try coveringConstraintDeclaration(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, coveringConstraintDeclaration, .{});
}

test "SQL covering constraint normalization preserves different payloads and validates missing columns" {
    const a = std.testing.allocator;
    var create = try @import("compiler.zig").compile(a, "CREATE TABLE items(id bigint, label text, UNIQUE(id), UNIQUE(id) INCLUDE(label))", .{});
    defer create.deinit();
    try std.testing.expectEqual(@as(usize, 2), create.statement.create_table.constraints.len);
    var invalid = try @import("compiler.zig").compile(a, "CREATE TABLE items(id bigint, UNIQUE(id) INCLUDE(missing))", .{});
    defer invalid.deinit();
    try std.testing.expectError(error.UndefinedColumn, createSchemaAlloc(a, invalid.statement.create_table));
}

test "SQL covering constraint native partial membership remains identical on both access paths" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var create = try @import("compiler.zig").compile(a, "CREATE TABLE items(id bigint, label text, CONSTRAINT covered UNIQUE(id) INCLUDE(label))", .{});
    defer create.deinit();
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, try createSchemaAlloc(a, create.statement.create_table), .{});
    const predicate = try std.json.parseFromSliceLeaky(std.json.Value, a, "[{\"column\":\"id\",\"op\":\"gte\",\"value\":0}]", .{});
    try schema.object.getPtr("unique_constraints").?.array.items[0].object.put(a, "where", predicate);
    var parsed = try @import("../schema/mod.zig").parseValidatedTableSchema(a, try std.json.Stringify.valueAlloc(a, schema, .{}));
    defer parsed.deinit(a);
    const physical = (try parsed.relationalIndexDefinitions(a)).?[0];
    const unique = (try parsed.relationalUniqueDefinitions(a))[0];
    try std.testing.expectEqual(@as(usize, 1), physical.where.len);
    try std.testing.expectEqual(@as(usize, 1), unique.where.len);
    try std.testing.expectEqualStrings("id", physical.where[0].field);
    try std.testing.expectEqual(unique.where[0].op, physical.where[0].op);
    try std.testing.expectEqualStrings(unique.where[0].value_json.?, physical.where[0].value_json.?);
    try std.testing.expectEqualStrings("label", physical.include_columns[0]);
}

fn documentSchemaAlloc(alloc: std.mem.Allocator, create: ast.CreateTable, document: ast.DocumentTable, limits: @import("immutable_plan.zig").Limits) anyerror![]u8 {
    if (create.columns.len != 0 or create.constraints.len != 0) return error.InvalidSqlSyntax;
    if (document.schemas.len > 1) return error.UnsupportedSqlShape;
    if (document.schemas.len != 0 and (document.default_type == null or document.default_type.?.len == 0)) return error.SqlInvalidParameterValue;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var definitions: std.json.ObjectMap = .empty;
    for (document.schemas) |definition| {
        if (limits.checkpoint) |check| try check(limits.checkpoint_context);
        if (definition.name.len == 0 or definitions.contains(definition.name)) return error.SqlInvalidParameterValue;
        const schema = std.json.parseFromSliceLeaky(std.json.Value, a, definition.schema_json, .{ .parse_numbers = false }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidSchemaUpdateRequest,
        };
        if (schema != .object) return error.InvalidSchemaUpdateRequest;
        var wrapper: std.json.ObjectMap = .empty;
        try wrapper.put(a, "schema", schema);
        try definitions.put(a, definition.name, .{ .object = wrapper });
    }
    if (document.default_type) |name| if (name.len != 0 and !definitions.contains(name)) return error.SqlInvalidParameterValue;
    const bytes = try std.json.Stringify.valueAlloc(a, .{
        .storage_mode = "document",
        .default_type = document.default_type orelse "",
        .enforce_types = document.enforce_types,
        .document_schemas = std.json.Value{ .object = definitions },
    }, .{});
    // The same native validator used by public table creation owns JSON Schema
    // semantics. SQL does not implement a second schema dialect or weaken it.
    const validated = @import("../schema/mod.zig").parseSchemaUpdateRequest(alloc, bytes) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidSchemaUpdateRequest,
    };
    errdefer alloc.free(validated);
    if (limits.checkpoint) |check| try check(limits.checkpoint_context);
    return validated;
}

pub fn createSchemaAllocWithLimits(alloc: std.mem.Allocator, create: ast.CreateTable, limits: @import("immutable_plan.zig").Limits) anyerror![]u8 {
    if (create.like_tables.len != 0) return error.UnsupportedSqlExecution;
    return createSchemaFromDefinitionsAlloc(alloc, create, &.{}, limits);
}

fn requireManagedCreateForm(create: ast.CreateTable) !void {
    if (create.if_not_exists or create.persistence != .permanent or create.tablespace != null or create.on_commit != null or create.partition_by != null or
        create.partition_of != null or create.constraints.len != 0 or create.like_tables.len != 0 or create.document != null) return error.UnsupportedSqlShape;
}

fn managedSchemaAlloc(alloc: std.mem.Allocator, create: ast.CreateTable, policy: ast.ManagedEncryption, limits: @import("immutable_plan.zig").Limits) ![]u8 {
    try requireManagedCreateForm(create);
    if (policy.grants_json.len > 8192) return error.SqlInvalidParameterValue;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const grants = std.json.parseFromSliceLeaky(std.json.Value, a, policy.grants_json, .{ .duplicate_field_behavior = .@"error" }) catch |err| return if (err == error.OutOfMemory) err else error.SqlInvalidParameterValue;
    if (grants != .object) return error.SqlInvalidParameterValue;
    if (!policy.relational) {
        if (create.columns.len != 0) return error.UnsupportedSqlShape;
        return std.json.Stringify.valueAlloc(alloc, .{ .storage_mode = "protected_document", .managed_encryption = grants }, .{});
    }
    if (create.columns.len == 0 or create.columns.len > 64) return error.UnsupportedSqlShape;
    var properties: std.json.ObjectMap = .empty;
    var required: std.ArrayList([]const u8) = .empty;
    for (create.columns) |column| {
        if (limits.checkpoint) |check| try check(limits.checkpoint_context);
        if (column.nullable or column.default_expression != null or column.generated_expression != null or column.sequence != null or
            column.references != null or column.named_type != null or column.enum_view != null or column.domain_view != null or column.numeric_modifier != null) return error.UnsupportedSqlShape;
        const kind: []const u8 = switch (column.type) {
            .string => if (column.element_type == .text) "keyword" else return error.UnsupportedSqlShape,
            .integer => if (column.element_type == .int64) "integer" else return error.UnsupportedSqlShape,
            .boolean => if (column.element_type == .boolean) "boolean" else return error.UnsupportedSqlShape,
            .bytea => if (column.element_type == null) "blob" else return error.UnsupportedSqlShape,
            else => return error.UnsupportedSqlShape,
        };
        if (properties.contains(column.name)) return error.DuplicateSqlColumn;
        var property: std.json.Value = .{ .object = .empty };
        try property.object.put(a, "type", .{ .string = kind });
        try properties.put(a, column.name, property);
        try required.append(a, column.name);
    }
    return std.json.Stringify.valueAlloc(alloc, .{
        .storage_mode = "protected_relational",
        .version = @as(u32, 1),
        .default_type = "row",
        .managed_encryption = grants,
        .document_schemas = .{ .row = .{ .schema = .{ .type = "object", .properties = std.json.Value{ .object = properties }, .required = required.items, .additionalProperties = false } } },
    }, .{});
}

test "SQL managed table creation emits an explicit enrollment only for its native owner" {
    const a = std.testing.allocator;
    const grants = "'{\"field\":\"notes\",\"read_role\":\"r\",\"write_role\":\"w\",\"decrypt_role\":\"d\"}'";
    const options = " WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption=" ++ grants ++ ")";
    const compiler = @import("compiler.zig");
    var table = try compiler.compile(a, "CREATE TABLE entries(n BIGINT NOT NULL, label TEXT NOT NULL, active BOOLEAN NOT NULL, notes BYTEA NOT NULL)" ++ options, .{});
    defer table.deinit();
    const encoded = try createSchemaAlloc(a, table.statement.create_table);
    defer a.free(encoded);
    var schema = try std.json.parseFromSlice(std.json.Value, a, encoded, .{});
    defer schema.deinit();
    try std.testing.expectEqualStrings("protected_relational", schema.value.object.get("storage_mode").?.string);
    try std.testing.expectEqualStrings("notes", schema.value.object.get("managed_encryption").?.object.get("field").?.string);
    const properties = schema.value.object.get("document_schemas").?.object.get("row").?.object.get("schema").?.object.get("properties").?.object;
    try std.testing.expectEqualStrings("blob", properties.get("notes").?.object.get("type").?.string);
    var unused: u8 = 0;
    const ordinary: catalog.Backend = .{ .ptr = &unused, .vtable = undefined };
    try std.testing.expectError(error.UnsupportedSqlExecution, execute(.{ .result = a, .scratch = a }, ordinary, table.statement));
    inline for (.{ "INTEGER NOT NULL", "BIGINT", "TEXT NOT NULL DEFAULT 'x'", "UUID NOT NULL" }) |definition| {
        var invalid = try compiler.compile(a, "CREATE TABLE invalid(value " ++ definition ++ ", notes BYTEA NOT NULL)" ++ options, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.UnsupportedSqlShape, createSchemaAlloc(a, invalid.statement.create_table));
    }
    try std.testing.expectError(error.InvalidSqlSyntax, compiler.compile(a, "CREATE TABLE invalid() WITH (antfly.storage_mode='protected_document')", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compiler.compile(a, "CREATE TABLE IF NOT EXISTS entries(notes BYTEA NOT NULL)" ++ options, .{}));
}

/// Definitions are borrowed from the request's pinned catalog cut in LIKE
/// order. Only declarations enter the destination; physical layouts, policies,
/// generation state and counters are owned by ordinary native publication.
pub fn createSchemaFromDefinitionsAlloc(alloc: std.mem.Allocator, create: ast.CreateTable, definitions: []const std.json.Value, limits: @import("immutable_plan.zig").Limits) anyerror![]u8 {
    return createSchemaFromDefinitionsAndSequencesAlloc(alloc, create, definitions, &.{}, limits);
}

pub fn createSchemaFromDefinitionsAndSequencesAlloc(alloc: std.mem.Allocator, create: ast.CreateTable, definitions: []const std.json.Value, sequences: []const @import("../system_catalog/column_sequences.zig").Creation, limits: @import("immutable_plan.zig").Limits) anyerror![]u8 {
    if (create.managed_encryption) |policy| {
        if (definitions.len != 0 or sequences.len != 0) return error.UnsupportedSqlExecution;
        return managedSchemaAlloc(alloc, create, policy, limits);
    }
    if (create.partition_of != null) return error.UnsupportedSqlExecution;
    // Physical row layout is independent of relation lifetime. The DDL
    // backend, rather than this schema encoder, owns lifetime admission.
    if (create.persistence != .temporary and create.on_commit != null) return error.InvalidSqlRelationPersistence;
    if (definitions.len != create.like_tables.len or definitions.len > 16) return error.InvalidSqlBackendResponse;
    if (limits.checkpoint) |check| try check(limits.checkpoint_context);
    if (create.document) |document| return documentSchemaAlloc(alloc, create, document.*, limits);
    if (create.columns.len == 0 and definitions.len == 0) return error.UnsupportedSqlShape;
    if (create.columns.len > 256) return error.SqlLimitExceeded;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var properties: std.json.ObjectMap = .empty;
    var required: std.ArrayList([]const u8) = .empty;
    var generated: std.ArrayList(std.json.Value) = .empty;
    var source_index: usize = 0;
    for (0..create.columns.len + 1) |offset| {
        while (source_index < definitions.len and create.like_tables[source_index].column_offset == offset) : (source_index += 1) {
            if (limits.checkpoint) |check| try check(limits.checkpoint_context);
            try @import("definition_copy.zig").appendProperties(a, &properties, &required, definitions[source_index], create.like_tables[source_index].options);
        }
        if (offset == create.columns.len) break;
        const column = create.columns[offset];
        if (limits.checkpoint) |check| try check(limits.checkpoint_context);
        const primary = primary: {
            for (create.constraints) |constraint| {
                if (constraint != .add_unique or !constraint.add_unique.primary) continue;
                for (constraint.add_unique.columns) |key| if (std.mem.eql(u8, key, column.name)) break :primary true;
            }
            break :primary false;
        };
        const nullable = column.nullable and !primary;
        if (std.mem.eql(u8, column.name, "_id")) return error.DuplicateSqlColumn;
        if (properties.contains(column.name)) return error.DuplicateSqlColumn;
        try properties.put(a, column.name, try columnProperty(a, column, nullable));
        if (!nullable) try required.append(a, column.name);
        if (column.generated_expression != null) {
            if (column.default_expression != null) return error.InvalidSqlSyntax;
            try generated.append(a, try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, .{ .column = column.name, .expression = @as(?u8, null) }, .{}), .{}));
        }
    }
    if (source_index != definitions.len) return error.InvalidSqlBackendResponse;
    if (properties.count() == 0 or properties.count() > 256) return error.SqlLimitExceeded;
    const base = try std.json.Stringify.valueAlloc(a, .{
        .storage_mode = "relational",
        .default_type = "row",
        .column_defaults = @as([]const std.json.Value, &.{}),
        .generated_columns = generated.items,
        .document_schemas = .{ .row = .{ .schema = .{ .type = "object", .properties = std.json.Value{ .object = properties }, .required = required.items, .additionalProperties = false } } },
    }, .{});
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, base, .{ .parse_numbers = false });
    var type_records: std.ArrayList(catalog.named_types.Record) = .empty;
    var type_ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
    for (definitions) |definition| if (definition.object.get("named_types")) |directory| {
        var registry = try catalog.named_layouts.Registry.parseValue(a, directory);
        defer registry.deinit();
        for (registry.records) |record| {
            if (!(try type_ids.getOrPut(a, record.identity.id)).found_existing)
                try type_records.append(a, try record.cloneOwned(a));
        }
    };
    for (create.columns) |column| {
        var domain = column.domain_view;
        while (domain) |view| : (domain = view.parent) {
            const identity = view.identity orelse return error.InvalidSqlBackendResponse;
            if (!(try type_ids.getOrPut(a, identity.id)).found_existing) try type_records.append(a, .{ .identity = identity, .owner = .auth_disabled, .definition = .{ .domain = view.definition } });
        }
        if (column.enum_view) |view| if (!(try type_ids.getOrPut(a, view.record.identity.id)).found_existing) try type_records.append(a, view.record);
    }
    if (type_records.items.len != 0) {
        stable_sort.sort(catalog.named_types.Record, type_records.items, {}, struct {
            fn less(_: void, lhs: catalog.named_types.Record, rhs: catalog.named_types.Record) bool {
                return lhs.identity.id < rhs.identity.id;
            }
        }.less);
        try catalog.named_layouts.canonicalizeSchemaLeaky(a, &schema, type_records.items);
    }
    for (definitions, create.like_tables) |definition, intent| {
        if (limits.checkpoint) |check| try check(limits.checkpoint_context);
        try @import("definition_copy.zig").appendDecorations(a, &schema, definition, intent.options, create.table.table, sequences);
    }
    // Bind only after every declared base/generated name is present. Forward
    // base references work; any generated-to-generated reference is rejected.
    var generated_index: usize = 0;
    for (create.columns) |column| {
        if (limits.checkpoint) |check| try check(limits.checkpoint_context);
        if (column.default_expression) |expression| {
            const lowered = try @import("schema_expression.zig").lowerAssignmentWithLimits(a, schema, expression, column, false, limits);
            try schema.object.getPtr("column_defaults").?.array.append(try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, .{ .column = column.name, .expression = lowered }, .{}), .{ .parse_numbers = false }));
        }
        if (column.generated_expression) |expression| {
            const lowered = try @import("schema_expression.zig").lowerAssignmentWithLimits(a, schema, expression, column, true, limits);
            try schema.object.getPtr("generated_columns").?.array.items[generated_index].object.put(a, "expression", lowered);
            generated_index += 1;
        }
    }
    for (create.constraints) |constraint| {
        switch (constraint) {
            .add_unique, .add_check, .add_foreign_key => {},
            else => return error.InvalidSqlSyntax,
        }
        _ = try @import("schema_ddl.zig").applyCandidateWithLimits(a, &schema, .{ .name = create.table, .kind = .table, .action = .alter_schema, .schema_change = constraint }, limits);
    }
    return std.json.Stringify.valueAlloc(alloc, schema, .{});
}

test "SQL transaction clock defaults share owned instants fence readers and preserve restored values" {
    const a = std.testing.allocator;
    const Allocator = std.mem.Allocator;
    const schema = @import("../storage/schema.zig");
    const checks = @import("../schema/relational_checks.zig");
    const Plan = @import("../schema/relational_expression.zig").Plan;
    const Clock = @import("../sql/statement_clock.zig");
    const Check = struct {
        fn run(alloc: Allocator) !void {
            var compiled = try @import("../sql/compiler.zig").compile(alloc, "CREATE TABLE clocked (a timestamptz DEFAULT now(), b timestamptz DEFAULT CURRENT_TIMESTAMP(3), c timestamptz DEFAULT transaction_timestamp(), n bigint DEFAULT 7)", .{});
            defer compiled.deinit();
            const definition = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(alloc, compiled.statement.create_table);
            defer alloc.free(definition);
            var validator = try @import("../schema/mod.zig").CompiledTableValidator.init(alloc, definition);
            defer validator.deinit(alloc);
            const table = validator.execution.expressions.?.table;
            try std.testing.expect(table.requires_clock_defaults);
            var declaration = try @import("../schema/mod.zig").parseValidatedTableSchema(alloc, definition);
            defer declaration.deinit(alloc);
            var binding_arena = std.heap.ArenaAllocator.init(alloc);
            defer binding_arena.deinit();
            const columns = try @import("document_row.zig").deriveRelationalColumnsLeaky(binding_arena.allocator(), alloc, declaration, table);
            for (columns) |column| {
                try std.testing.expect(column.defaulted);
                try std.testing.expectEqual(!std.mem.eql(u8, column.name, "n"), column.clock_defaulted);
            }

            try std.testing.expectEqual(@as(u32, 34), schema.requiredReaderVersion(table));
            const bytes = try schema.serializeSchema(alloc, table);
            defer alloc.free(bytes);
            const restored = try schema.deserializeSchema(alloc, bytes);
            defer schema.freeSchema(alloc, restored);
            try std.testing.expect(restored.requires_clock_defaults);
            try std.testing.expect(!(@import("../common/schema_readers.zig").ReaderCapabilities{ .semantic_ceiling = 33, .encoding_ceiling = 33 }).supports(schema.readerRequirementsForSchema(table)));
            var document = try std.json.parseFromSlice(std.json.Value, alloc, "{}", .{});
            defer document.deinit();
            if (validator.prepareValue(document.arena.allocator(), alloc, &document.value)) |_| return error.TestUnexpectedResult else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(@as(anyerror, error.SqlClockUnavailable), err);
            }
            const instant = try Clock.Instant.fromUnixMicroseconds(1_706_704_496_123_456);
            const preparation = validator.forPreparation(.{ .io = std.testing.io, .transaction_start = instant });
            try preparation.prepareValue(document.arena.allocator(), alloc, &document.value);
            try std.testing.expectEqual(instant.unixNanoseconds().?, checks.signedDateTime(document.value.object.get("a").?).?);
            try std.testing.expectEqual(instant.unixNanoseconds().?, checks.signedDateTime(document.value.object.get("c").?).?);
            try std.testing.expectEqual((try instant.withPrecision(3)).unixNanoseconds().?, checks.signedDateTime(document.value.object.get("b").?).?);
            // A cold validator needs no execution clock to verify saved rows.
            var reopened = try @import("../schema/mod.zig").CompiledTableValidator.init(alloc, definition);
            defer reopened.deinit(alloc);
            try reopened.validateValue(alloc, &document.value);
            const before = try std.json.Stringify.valueAlloc(alloc, document.value, .{});
            defer alloc.free(before);
            try validator.forPreparation(.{ .io = std.testing.io, .transaction_start = try Clock.Instant.fromUnixMicroseconds(0) }).prepareValue(document.arena.allocator(), alloc, &document.value);
            const after = try std.json.Stringify.valueAlloc(alloc, document.value, .{});
            defer alloc.free(after);
            try std.testing.expectEqualStrings(before, after);
            var node = try std.json.parseFromSlice(std.json.Value, alloc, "{\"op\":\"transaction_timestamp\"}", .{});
            defer node.deinit();
            if (Plan.init(alloc, table, node.value, .datetime)) |unexpected| {
                var plan = unexpected;
                plan.deinit();
                return error.TestUnexpectedResult;
            } else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(@as(anyerror, error.InvalidRelationalExpressionType), err);
            }
        }
    };
    try Check.run(a);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Check.run, .{});
}

test "SQL original combined table declaration lowers all defaults and constraints together" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    const original = try corpus.get("sql-0669");
    var compiled = try @import("compiler.zig").compile(a, original.sql, .{});
    defer compiled.deinit();
    try std.testing.expectEqual(@as(usize, 7), compiled.statement.create_table.columns.len);
    const bytes = try createSchemaAlloc(a, compiled.statement.create_table);
    defer a.free(bytes);
    var parsed = try @import("../schema/mod.zig").parseValidatedTableSchema(a, bytes);
    defer parsed.deinit(a);
    try std.testing.expectEqual(.relational, parsed.storage_mode);
    try std.testing.expectEqualStrings("row", parsed.default_type);
    var validator = try @import("../schema/mod.zig").CompiledTableValidator.init(a, bytes);
    defer validator.deinit(a);
    var overflow = try std.json.parseFromSlice(std.json.Value, a, "{\"id\":\"00000000-0000-4000-8000-000000000001\",\"tenant_id\":\"ABC\",\"quantity\":10000000000000000}", .{ .parse_numbers = false });
    defer overflow.deinit();
    try std.testing.expectError(error.RelationalExpressionOverflow, validator.prepareValue(overflow.arena.allocator(), a, &overflow.value));
    const scalar = @import("scalar.zig");
    const columns = try a.alloc(scalar.Column, compiled.statement.create_table.columns.len);
    defer a.free(columns);
    for (columns, compiled.statement.create_table.columns) |*out, column| out.* = .{ .name = column.name, .type = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier };
    var reference = try std.json.parseFromSlice(struct { cases: []const struct { read_sql: []const u8 } }, a, @import("parity_fixtures.zig").table_contract_reference, .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    var query = try @import("compiler.zig").compile(a, reference.value.cases[0].read_sql, .{});
    defer query.deinit();
    for (query.statement.select.columns) |projection| if (projection.expression) |expression| {
        var program = try scalar.bind(a, expression, columns, &.{}, .{});
        program.deinit();
    };
}

test "SQL NUMERIC modifier declarations publish exact constrained column identity" {
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "CREATE TABLE constrained (n numeric(4,2))", .{});
    defer compiled.deinit();
    const column = compiled.statement.create_table.columns[0];
    try std.testing.expectEqual(@as(u16, 4), column.numeric_modifier.?.precision);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const property = try columnProperty(arena.allocator(), column, true);
    const resolved = try @import("schema_columns.zig").column("n", property);
    try std.testing.expectEqual(column.numeric_modifier, resolved.numeric_modifier);
}

pub fn columnProperty(alloc: std.mem.Allocator, column: ast.Column, nullable: bool) !std.json.Value {
    if (column.domain_view) |view| {
        var base = column;
        base.domain_view = null;
        var property = try columnProperty(alloc, base, nullable);
        const id = (view.identity orelse return error.InvalidSqlBackendResponse).id;
        try property.object.put(alloc, "x-antfly-sql-type-id", .{ .integer = std.math.cast(i64, id) orelse return error.InvalidSqlNamedType });
        return property;
    }
    if (column.type == .enumeration) {
        const view = column.enum_view orelse return error.UnsupportedSqlExecution;
        if (column.element_type != null or column.numeric_modifier != null) return error.InvalidSqlBackendResponse;
        return std.json.parseFromSliceLeaky(std.json.Value, alloc, try std.json.Stringify.valueAlloc(alloc, .{ .type = "sql_enum", .@"x-antfly-sql-type-id" = view.record.identity.id, .nullable = nullable }, .{}), .{});
    }
    if (column.numeric_modifier != null and ((column.type != .number and column.type != .array) or column.element_type != .numeric)) return error.UnsupportedSqlShape;
    if (column.type == .array and column.element_type == null) return error.UnsupportedSqlShape;
    const bytes = if (column.type == .uuid)
        try std.json.Stringify.valueAlloc(alloc, .{ .type = "keyword", .nullable = nullable, .format = "uuid" }, .{})
    else
        try std.json.Stringify.valueAlloc(alloc, .{
            .type = switch (column.type) {
                .void => return error.SqlInvalidTableDefinition,
                .enumeration => unreachable,
                .bytea => "blob",
                .array => "sql_array",
                .numrange => "numrange",
                .daterange => "daterange",
                .tsrange => "tsrange",
                .tstzrange => "tstzrange",
                .string => "keyword",
                .uuid => unreachable,
                .integer => "integer",
                .number => "number",
                .boolean => "boolean",
                .datetime => "datetime",
                .json => "json",
            },
            .nullable = nullable,
        }, .{});
    var property = try std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{});
    if (column.element_type) |kind| try property.object.put(alloc, "x-antfly-sql-type", .{ .string = @tagName(kind) });
    if (column.numeric_modifier) |modifier| {
        try modifier.validate();
        const value = try std.json.parseFromSliceLeaky(std.json.Value, alloc, try std.json.Stringify.valueAlloc(alloc, modifier, .{}), .{});
        try property.object.put(alloc, "x-antfly-sql-numeric-modifier", value);
    }
    return property;
}

pub fn bindDefault(alloc: std.mem.Allocator, value: ast.Value, kind: ast.ColumnType, element: ?@import("array/value.zig").ElementType) !std.json.Value {
    const describe = @import("describe.zig");
    const literal = try describe.bindLiteral(alloc, value, kind);
    return (try describe.coerceDatum(alloc, .{ .value = literal, .sql_null = literal == .null }, kind, element)).value;
}

/// PostgreSQL retains assignment casts on numeric defaults. Their overflow is
/// an INSERT/UPDATE DEFAULT failure, not a schema-publication failure. Keep
/// the source literal separate from its target domain in the durable plan.
pub fn defaultExpression(alloc: std.mem.Allocator, value: ast.Value, kind: ast.ColumnType, element: ?@import("array/value.zig").ElementType) !std.json.Value {
    if (kind == .array and value == .null) return std.json.parseFromSliceLeaky(std.json.Value, alloc, try std.json.Stringify.valueAlloc(alloc, .{
        .op = "literal",
        .type = "sql_array",
        .sql_type = @tagName(element orelse return error.UnsupportedSqlShape),
        .value = @as(?u8, null),
    }, .{}), .{});
    if (kind == .array) return error.UnsupportedSqlShape;
    if (value == .numeric and (kind == .integer or kind == .number)) {
        const target = element orelse if (kind == .integer) @as(@import("array/value.zig").ElementType, .int64) else .float64;
        const source = try @import("schema_expression.zig").numericLiteral(alloc, .{ .string = value.numeric });
        // Keep the exact source and assignment domain separate. Overflow and
        // rounding belong to mutation execution, just as for integer defaults.
        return std.json.parseFromSliceLeaky(std.json.Value, alloc, try std.json.Stringify.valueAlloc(alloc, .{
            .op = "cast",
            .type = if (target == .numeric) "numeric" else @tagName(kind),
            .sql_type = @tagName(target),
            .args = &[_]std.json.Value{source},
        }, .{}), .{ .parse_numbers = false });
    }
    const numeric = (kind == .integer and value == .integer) or (kind == .number and (value == .integer or value == .number));
    if (numeric) {
        const source: ast.ColumnType = if (value == .integer) .integer else .number;
        const source_type: @import("array/value.zig").ElementType = if (value == .integer) (if (std.math.cast(i32, value.integer) != null) .int32 else .int64) else .float64;
        const literal: std.json.Value = if (value == .integer) .{ .integer = value.integer } else .{ .float = value.number };
        const target_type: @import("array/value.zig").ElementType = element orelse if (kind == .integer) .int64 else .float64;
        return std.json.parseFromSliceLeaky(std.json.Value, alloc, try std.json.Stringify.valueAlloc(alloc, .{
            .op = "cast",
            .type = if (target_type == .numeric) "numeric" else @tagName(kind),
            .sql_type = @tagName(target_type),
            .args = &.{.{ .op = "literal", .type = @tagName(source), .sql_type = @tagName(source_type), .value = literal }},
        }, .{}), .{ .parse_numbers = false });
    }
    if (kind == .number and element == .numeric and (value == .null or value == .string))
        return @import("schema_expression.zig").numericLiteral(alloc, if (value == .null) .null else .{ .string = value.string });
    const literal = try bindDefault(alloc, value, kind, element);
    return std.json.parseFromSliceLeaky(std.json.Value, alloc, try std.json.Stringify.valueAlloc(alloc, .{ .op = "literal", .type = if (kind == .uuid) "string" else @tagName(kind), .value = literal }, .{}), .{ .parse_numbers = false });
}

test "SQL view DDL describes without mutation and forwards one exact catalog intent" {
    const Probe = struct {
        calls: usize = 0,
        fn checkpoint(_: *anyopaque) !void {}
        fn ddl(raw: *anyopaque, _: catalog.DdlAllocators, request: catalog.Ddl) !catalog.DdlOutcome {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(.catalog_ddl, std.meta.activeTag(request));
            const command = request.catalog_ddl;
            try std.testing.expectEqual(.view, command.kind);
            if (command.action == .create) {
                try std.testing.expectEqualStrings("SELECT id FROM things", command.view_definition.?.query_sql);
                try std.testing.expect(command.view_definition.?.security_invoker);
            }
            self.calls += 1;
            return .{};
        }
    };
    const cases = [_]struct { sql: []const u8, tag: []const u8 }{
        .{ .sql = "CREATE VIEW v WITH (security_invoker=true) AS SELECT id FROM things", .tag = "CREATE VIEW" },
        .{ .sql = "ALTER VIEW v RENAME TO renamed", .tag = "ALTER VIEW" },
        .{ .sql = "DROP VIEW IF EXISTS v CASCADE", .tag = "DROP VIEW" },
    };
    for (cases) |case| {
        var probe: Probe = .{};
        const backend: catalog.Backend = .{ .ptr = &probe, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Probe.checkpoint, .ddl = Probe.ddl } };
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const bound = try @import("describe.zig").bind(a, backend, &compiled, &.{});
        try std.testing.expect(bound.table == null);
        try std.testing.expectEqual(@as(usize, 0), bound.columns.len);
        try std.testing.expectEqual(@as(usize, 0), probe.calls);
        const output = try execute(.{ .result = a, .scratch = a }, backend, compiled.statement);
        try std.testing.expectEqualStrings(case.tag, output.command_tag);
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
    }
}

test "SQL DDL generated name hints use one bounded allocation and borrow compiler-owned names" {
    const Probe = struct {
        fn run(a: std.mem.Allocator, create: ast.CreateTable) !void {
            const names = try generatedConstraintNamesAlloc(a, create);
            defer a.free(names);
            try std.testing.expectEqual(@as(usize, 2), names.len);
            try std.testing.expect(names[0].ptr == create.constraints[0].generatedConstraintName().?.ptr);
            try std.testing.expect(names[1].ptr == create.constraints[1].generatedConstraintName().?.ptr);
        }
    };
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "CREATE TABLE t (id BIGINT PRIMARY KEY, email TEXT UNIQUE)", .{});
    defer compiled.deinit();
    try Probe.run(std.testing.allocator, compiled.statement.create_table);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{compiled.statement.create_table});
    var explicit = try @import("compiler.zig").compile(std.testing.allocator, "CREATE TABLE t (id BIGINT CONSTRAINT sql_primary_0 PRIMARY KEY)", .{});
    defer explicit.deinit();
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const names = try generatedConstraintNamesAlloc(failing.allocator(), explicit.statement.create_table);
    try std.testing.expectEqual(@as(usize, 0), names.len);
}

test "SQL DDL carries generated name provenance outside the editable public schema" {
    const Fake = struct {
        expected: []const []const u8,
        calls: usize = 0,
        fn ddl(raw: *anyopaque, allocators: catalog.DdlAllocators, request: catalog.Ddl) !catalog.DdlOutcome {
            const a = allocators.scratch;
            const self: *@This() = @ptrCast(@alignCast(raw));
            const create = request.create_table;
            try std.testing.expectEqual(self.expected.len, create.generated_constraint_names.len);
            for (self.expected, create.generated_constraint_names) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
            try std.testing.expect(std.mem.indexOf(u8, create.schema_json, "name_generated") == null);
            try std.testing.expect(std.mem.indexOf(u8, create.schema_json, "generated_constraint_names") == null);
            const schema = try std.json.parseFromSlice(std.json.Value, a, create.schema_json, .{});
            defer schema.deinit();
            try std.testing.expectEqualStrings("relational", schema.value.object.get("storage_mode").?.string);
            self.calls += 1;
            return .{ .mutation_outcome = .committed };
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    const cases = [_]struct { sql: []const u8, generated: []const []const u8 }{
        .{ .sql = "CREATE TABLE t (id BIGINT PRIMARY KEY, email TEXT UNIQUE)", .generated = &.{ "sql_primary_0", "sql_unique_1" } },
        .{ .sql = "CREATE TABLE t (id BIGINT CONSTRAINT sql_primary_0 PRIMARY KEY, email TEXT CONSTRAINT sql_unique_1 UNIQUE)", .generated = &.{} },
        .{ .sql = "CREATE TABLE t (id BIGINT, PRIMARY KEY (id), CHECK (id > 0))", .generated = &.{ "sql_constraint_0", "sql_constraint_1" } },
        .{ .sql = "CREATE TABLE t (id BIGINT CHECK (id > 0))", .generated = &.{"sql_inline_0"} },
        .{ .sql = "CREATE TABLE t (id BIGINT PRIMARY KEY, email TEXT CONSTRAINT sql_primary_0 UNIQUE)", .generated = &.{"sql_generated_0"} },
        .{ .sql = "CREATE TABLE t (id BIGINT UNIQUE, CONSTRAINT sql_unique_0 CHECK (id > 0), CONSTRAINT sql_generated_0 CHECK (id < 100))", .generated = &.{"sql_generated_1"} },
        .{ .sql = "CREATE TABLE t (id BIGINT CHECK (id > 0), CONSTRAINT sql_inline_0 UNIQUE (id))", .generated = &.{"sql_generated_0"} },
        .{ .sql = "CREATE TABLE t (id BIGINT, CHECK (id > 0), CONSTRAINT sql_constraint_0 UNIQUE (id))", .generated = &.{"sql_generated_0"} },
        .{ .sql = "CREATE TABLE t (id BIGINT REFERENCES parent (id), CONSTRAINT sql_inline_0 CHECK (id > 0))", .generated = &.{"sql_generated_0"} },
        .{ .sql = "CREATE TABLE t (id BIGINT CONSTRAINT sql_unique_1 UNIQUE, email TEXT UNIQUE)", .generated = &.{"sql_generated_0"} },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        var fake: Fake = .{ .expected = case.generated };
        const result = try execute(.{ .result = arena.allocator(), .scratch = std.testing.allocator }, .{ .ptr = &fake, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .ddl = Fake.ddl, .checkpoint = Fake.checkpoint } }, compiled.statement);
        try std.testing.expectEqual(@as(usize, 1), fake.calls);
        try std.testing.expectEqualStrings("CREATE TABLE", result.command_tag);
    }
}

test "SQL DDL internal label disambiguation preserves explicit constraints and allocation safety" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE t (id BIGINT PRIMARY KEY, email TEXT CONSTRAINT sql_primary_0 UNIQUE, CONSTRAINT sql_generated_0 CHECK (id > 0))", .{});
            defer compiled.deinit();
            const create = compiled.statement.create_table;
            try std.testing.expectEqualStrings("sql_generated_1", create.constraints[0].generatedConstraintName().?);
            try std.testing.expectEqualStrings("sql_primary_0", create.constraints[1].add_unique.name);
            try std.testing.expect(create.constraints[1].generatedConstraintName() == null);
            try std.testing.expectEqualStrings("sql_generated_0", create.constraints[2].add_check.name);
            try std.testing.expect(create.constraints[2].generatedConstraintName() == null);
            const bytes = try createSchemaAlloc(a, create);
            defer a.free(bytes);
            const parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
            defer parsed.deinit();
            const uniques = parsed.value.object.get("unique_constraints").?.array.items;
            try std.testing.expectEqual(@as(usize, 2), uniques.len);
            try std.testing.expectEqualStrings("sql_generated_1", uniques[0].object.get("name").?.string);
            try std.testing.expectEqualStrings("sql_primary_0", uniques[1].object.get("name").?.string);
            try std.testing.expectEqualStrings("sql_generated_0", parsed.value.object.get("checks").?.array.items[0].object.get("name").?.string);
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL DDL duplicate explicit constraint names remain definite rejection" {
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "CREATE TABLE t (id BIGINT UNIQUE, CONSTRAINT repeated CHECK (id > 0), CONSTRAINT repeated CHECK (id < 100))", .{});
    defer compiled.deinit();
    try std.testing.expectError(error.SqlConstraintAlreadyExists, createSchemaAlloc(std.testing.allocator, compiled.statement.create_table));
}

test "SQL generated immutable planning cancellation never dispatches CREATE or publishes ALTER candidates" {
    const Control = struct {
        calls: usize = 0,
        dispatches: usize = 0,
        cancel_at: usize = std.math.maxInt(usize),
        fn check(raw: ?*anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const current = self.calls;
            self.calls += 1;
            if (current == self.cancel_at) return error.Cancelled;
        }
        fn checkpoint(raw: *anyopaque) anyerror!void {
            try check(raw);
        }
        fn dispatch(raw: *anyopaque, _: catalog.DdlAllocators, _: catalog.Ddl) !catalog.DdlOutcome {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.dispatches += 1;
            return .{ .mutation_outcome = .committed };
        }
        fn backend(self: *@This()) catalog.Backend {
            return .{ .ptr = self, .scalar_control = .{ .ptr = self, .checkpoint = check }, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .ddl = dispatch, .checkpoint = checkpoint } };
        }
    };
    const a = std.testing.allocator;
    var created = try @import("compiler.zig").compile(a, "CREATE TABLE t (s TEXT, g TEXT GENERATED ALWAYS AS (CASE WHEN s IS NULL THEN lower('OK') ELSE lower(s) END) STORED)", .{});
    defer created.deinit();
    var control: Control = .{};
    _ = try execute(.{ .result = a, .scratch = a }, control.backend(), created.statement);
    try std.testing.expectEqual(@as(usize, 1), control.dispatches);
    const create_calls = control.calls;
    for (0..create_calls) |cut| {
        control = .{ .cancel_at = cut };
        try std.testing.expectError(error.Cancelled, execute(.{ .result = a, .scratch = a }, control.backend(), created.statement));
        try std.testing.expectEqual(@as(usize, 0), control.dispatches);
        try std.testing.expectEqual(cut + 1, control.calls);
    }
    var base = try @import("compiler.zig").compile(a, "CREATE TABLE t (s TEXT)", .{});
    defer base.deinit();
    const baseline = try createSchemaAlloc(a, base.statement.create_table);
    defer a.free(baseline);
    var added = try @import("compiler.zig").compile(a, "ALTER TABLE t ADD COLUMN g TEXT GENERATED ALWAYS AS (CASE WHEN s IS NULL THEN lower('OK') ELSE lower(s) END) STORED", .{});
    defer added.deinit();
    var alter_calls: usize = 0;
    var cut: usize = 0;
    while (cut == 0 or cut <= alter_calls) : (cut += 1) {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        var schema = try std.json.parseFromSliceLeaky(std.json.Value, owned, baseline, .{ .parse_numbers = false });
        control = .{ .cancel_at = if (cut == 0) std.math.maxInt(usize) else cut - 1 };
        const limits: @import("immutable_plan.zig").Limits = .{ .checkpoint = Control.check, .checkpoint_context = &control };
        if (cut == 0) {
            try std.testing.expect(try @import("schema_ddl.zig").applyWithLimits(owned, &schema, added.statement.catalog_ddl, limits));
            alter_calls = control.calls;
        } else {
            try std.testing.expectError(error.Cancelled, @import("schema_ddl.zig").applyWithLimits(owned, &schema, added.statement.catalog_ddl, limits));
            try std.testing.expectEqualStrings(baseline, try std.json.Stringify.valueAlloc(owned, schema, .{}));
            try std.testing.expectEqual(cut, control.calls);
        }
    }
}

test "SQL DDL normalizes equivalent index constraints without merging different policies" {
    const cases = [_]struct { sql: []const u8, count: usize, primary: bool = false, explicit: ?[]const u8 = null }{
        .{ .sql = "CREATE TABLE t (id BIGINT PRIMARY KEY UNIQUE)", .count = 1, .primary = true },
        .{ .sql = "CREATE TABLE t (id BIGINT UNIQUE PRIMARY KEY)", .count = 1, .primary = true },
        .{ .sql = "CREATE TABLE t (id BIGINT PRIMARY KEY CONSTRAINT named UNIQUE)", .count = 1, .primary = true, .explicit = "named" },
        .{ .sql = "CREATE TABLE t (id BIGINT CONSTRAINT named UNIQUE PRIMARY KEY)", .count = 1, .primary = true, .explicit = "named" },
        .{ .sql = "CREATE TABLE t (id BIGINT CONSTRAINT first UNIQUE CONSTRAINT second UNIQUE)", .count = 1, .explicit = "first" },
        .{ .sql = "CREATE TABLE t (id BIGINT UNIQUE CONSTRAINT named UNIQUE)", .count = 1, .explicit = "named" },
        .{ .sql = "CREATE TABLE t (a BIGINT, b BIGINT, UNIQUE (a, b), UNIQUE (b, a))", .count = 2 },
        .{ .sql = "CREATE TABLE t (id BIGINT UNIQUE NULLS DISTINCT UNIQUE NULLS NOT DISTINCT)", .count = 2 },
        .{ .sql = "CREATE TABLE t (id BIGINT UNIQUE DEFERRABLE INITIALLY IMMEDIATE UNIQUE DEFERRABLE INITIALLY DEFERRED)", .count = 2 },
        .{ .sql = "CREATE TABLE t (id BIGINT UNIQUE UNIQUE DEFERRABLE)", .count = 2 },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        const create = compiled.statement.create_table;
        try std.testing.expectEqual(case.count, create.constraints.len);
        if (case.count == 1) {
            try std.testing.expectEqual(case.primary, create.constraints[0].add_unique.primary);
            if (case.explicit) |explicit| {
                try std.testing.expectEqualStrings(explicit, create.constraints[0].add_unique.name);
                try std.testing.expect(create.constraints[0].generatedConstraintName() == null);
            }
        }
        const bytes = try createSchemaAlloc(std.testing.allocator, create);
        defer std.testing.allocator.free(bytes);
        const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, bytes, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(case.count, parsed.value.object.get("unique_constraints").?.array.items.len);
    }
}

test "SQL DDL equivalent index normalization transfers explicit provenance with allocation safety" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE t (id BIGINT UNIQUE CONSTRAINT selected UNIQUE PRIMARY KEY, CHECK (id > 0))", .{});
            defer compiled.deinit();
            const create = compiled.statement.create_table;
            try std.testing.expectEqual(@as(usize, 2), create.constraints.len);
            try std.testing.expect(create.constraints[0].add_unique.primary);
            try std.testing.expectEqualStrings("selected", create.constraints[0].add_unique.name);
            try std.testing.expect(create.constraints[0].generatedConstraintName() == null);
            const bytes = try createSchemaAlloc(a, create);
            defer a.free(bytes);
            const names = try generatedConstraintNamesAlloc(a, create);
            defer a.free(names);
            try std.testing.expectEqual(@as(usize, 1), names.len);
            try std.testing.expectEqualStrings(create.constraints[1].generatedConstraintName().?, names[0]);
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL DDL redundant declarations do not amplify published constraint schemas" {
    const a = std.testing.allocator;
    var baseline: ?[]u8 = null;
    defer if (baseline) |bytes| a.free(bytes);
    for ([_]usize{ 64, 1024 }) |count| {
        var sql = std.Io.Writer.Allocating.init(a);
        defer sql.deinit();
        try sql.writer.writeAll("CREATE TABLE t (id BIGINT PRIMARY KEY");
        for (0..count) |index| try sql.writer.print(" CONSTRAINT u{d} UNIQUE", .{index});
        try sql.writer.writeAll(")");
        var compiled = try @import("compiler.zig").compile(a, sql.written(), .{});
        defer compiled.deinit();
        const create = compiled.statement.create_table;
        try std.testing.expectEqual(@as(usize, 1), create.constraints.len);
        try std.testing.expect(create.constraints[0].add_unique.primary);
        try std.testing.expectEqualStrings("u0", create.constraints[0].add_unique.name);
        const bytes = try createSchemaAlloc(a, create);
        if (baseline) |expected| {
            defer a.free(bytes);
            try std.testing.expectEqualStrings(expected, bytes);
        } else baseline = bytes;
    }
}

test "SQL DDL distinct-index normalization growth is allocation safe" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator, source: []const u8) !void {
            var compiled = try @import("compiler.zig").compile(a, source, .{});
            defer compiled.deinit();
            try std.testing.expectEqual(@as(usize, 32), compiled.statement.create_table.constraints.len);
        }
    };
    var sql = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer sql.deinit();
    try sql.writer.writeAll("CREATE TABLE t (");
    for (0..32) |index| try sql.writer.print("{s}c{d} BIGINT UNIQUE", .{ if (index == 0) "" else ", ", index });
    try sql.writer.writeAll(")");
    try Fixture.run(std.testing.allocator, sql.written());
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{sql.written()});
}

test "SQL TRUNCATE lowers complete table set and honest durable admission receipt" {
    const Fake = struct {
        fn ddl(_: *anyopaque, _: catalog.DdlAllocators, request: catalog.Ddl) !catalog.DdlOutcome {
            const input = request.catalog_ddl;
            try std.testing.expectEqual(@as(usize, 2), input.truncate_tables.len);
            try std.testing.expect(input.cascade and input.restart_identity);
            try std.testing.expectEqualStrings("first", input.truncate_tables[0].table);
            return .{ .mutation_outcome = null, .receipt = .{ .database = "default", .namespace = "public", .table = "first", .table_id = "1", .schema_version = 1, .state = .admission_unknown, .restore_job_id = "42" } };
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    var sentinel: u8 = 0;
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "TRUNCATE TABLE first, second RESTART IDENTITY CASCADE", .{});
    defer compiled.deinit();
    const result = try execute(.{ .result = std.testing.allocator, .scratch = std.testing.allocator }, .{ .ptr = &sentinel, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .ddl = Fake.ddl, .checkpoint = Fake.checkpoint } }, compiled.statement);
    try std.testing.expectEqualStrings("DDL PENDING", result.command_tag);
    try std.testing.expect(result.mutation_outcome == null);
    try std.testing.expectEqualStrings("42", result.receipt.?.restore_job_id.?);
    var continued = try @import("compiler.zig").compile(std.testing.allocator, "TRUNCATE first CONTINUE IDENTITY RESTRICT", .{});
    defer continued.deinit();
    try std.testing.expect(!continued.statement.catalog_ddl.restart_identity and !continued.statement.catalog_ddl.cascade);
}

test "SQL DDL lowers exact defaults nullability and native relational types" {
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "CREATE TABLE items (id BIGINT NOT NULL, name TEXT, amount BIGINT DEFAULT 9007199254740993)", .{});
    defer compiled.deinit();
    const bytes = try createSchemaAlloc(std.testing.allocator, compiled.statement.create_table);
    defer std.testing.allocator.free(bytes);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, bytes, .{ .parse_numbers = false });
    defer parsed.deinit();
    try std.testing.expect(parsed.value.object.get("version") == null);
    try std.testing.expectEqualStrings("9007199254740993", parsed.value.object.get("column_defaults").?.array.items[0].object.get("expression").?.object.get("args").?.array.items[0].object.get("value").?.number_string);
    try std.testing.expectEqualStrings("id", parsed.value.object.get("document_schemas").?.object.get("row").?.object.get("schema").?.object.get("required").?.array.items[0].string);
}

test "SQL precise scalar DDL preserves CREATE ALTER default assignment casts" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE widths (n smallint DEFAULT 32767, f real DEFAULT 0.1, b bigint DEFAULT 9007199254740993)", .{});
    defer compiled.deinit();
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, try createSchemaAlloc(a, compiled.statement.create_table), .{});
    const properties = schema.object.get("document_schemas").?.object.get("row").?.object.get("schema").?.object.get("properties").?.object;
    try std.testing.expectEqualStrings("int16", properties.get("n").?.object.get("x-antfly-sql-type").?.string);
    try std.testing.expectEqualStrings("float32", properties.get("f").?.object.get("x-antfly-sql-type").?.string);
    const defaults = schema.object.get("column_defaults").?.array.items;
    try std.testing.expectEqualStrings("float32", defaults[1].object.get("expression").?.object.get("sql_type").?.string);
    const source = defaults[1].object.get("expression").?.object.get("args").?.array.items[0];
    try std.testing.expectEqualStrings("numeric", source.object.get("type").?.string);
    try std.testing.expectEqualStrings("0.1", source.object.get("value").?.string);
    for ([_][]const u8{ "CREATE TABLE bad (n smallint DEFAULT 32768)", "CREATE TABLE bad (n integer DEFAULT 2147483648)" }) |sql| {
        var bad = try @import("compiler.zig").compile(a, sql, .{});
        defer bad.deinit();
        _ = try createSchemaAlloc(a, bad.statement.create_table);
    }
    var alter = try @import("compiler.zig").compile(a, "ALTER TABLE widths ALTER COLUMN n SET DEFAULT 32768", .{});
    defer alter.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(a, &schema, alter.statement.catalog_ddl));
    try std.testing.expectEqualStrings("int16", schema.object.get("column_defaults").?.array.items[2].object.get("expression").?.object.get("sql_type").?.string);
}

test "SQL ALTER DEFAULT uses explicit builtin identity with nullable union schemas" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"u":{"type":["string","null"],"x-antfly-sql-type":"uuid"},"n":{"type":["integer","null"],"x-antfly-sql-type":"int16"}},"additionalProperties":false}}}}
    , .{});
    var valid = try @import("compiler.zig").compile(alloc, "ALTER TABLE widths ALTER COLUMN u SET DEFAULT '{A0EEBC999C0B4EF8BB6D6BB9BD380A11}'", .{});
    defer valid.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(alloc, &schema, valid.statement.catalog_ddl));
    try std.testing.expectEqualStrings("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", schema.object.get("column_defaults").?.array.items[0].object.get("expression").?.object.get("value").?.string);
    var numeric = try @import("compiler.zig").compile(alloc, "ALTER TABLE widths ALTER COLUMN n SET DEFAULT 32768", .{});
    defer numeric.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(alloc, &schema, numeric.statement.catalog_ddl));
    const assignment = schema.object.get("column_defaults").?.array.items[1].object.get("expression").?;
    try std.testing.expectEqualStrings("cast", assignment.object.get("op").?.string);
    try std.testing.expectEqualStrings("int16", assignment.object.get("sql_type").?.string);
    try std.testing.expectEqualStrings("32768", assignment.object.get("args").?.array.items[0].object.get("value").?.number_string);
}

test "SQL expression DDL binds defaults and generated columns against the complete candidate" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var created = try @import("compiler.zig").compile(a, "CREATE TABLE exprs (g integer GENERATED ALWAYS AS (CASE WHEN n IS NULL THEN 0 ELSE CAST(n AS integer)+1 END) STORED, n smallint DEFAULT (32767+1), label text DEFAULT lower('READY'), slug text GENERATED ALWAYS AS (lower(label)||'-ok') STORED)", .{});
    defer created.deinit();
    const bytes = try createSchemaAlloc(a, created.statement.create_table);
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .parse_numbers = false });
    try std.testing.expectEqual(@as(usize, 2), schema.object.get("generated_columns").?.array.items.len);
    try std.testing.expectEqualStrings("int16", schema.object.get("column_defaults").?.array.items[0].object.get("expression").?.object.get("sql_type").?.string);
    for ([_][]const u8{
        "ALTER TABLE exprs ALTER COLUMN n SET DEFAULT (2+3)",
        "ALTER TABLE exprs ADD COLUMN h bigint GENERATED ALWAYS AS (n*2) STORED NOT NULL",
        "ALTER TABLE exprs ADD COLUMN extra integer DEFAULT (4*5) NOT NULL",
        "ALTER TABLE exprs ADD COLUMN rounded real DEFAULT CAST(0.1+0.2 AS double precision)",
    }) |sql| {
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(try @import("schema_ddl.zig").apply(a, &schema, compiled.statement.catalog_ddl));
    }
    try std.testing.expectEqual(@as(usize, 3), schema.object.get("generated_columns").?.array.items.len);
    const before = try std.json.Stringify.valueAlloc(a, schema, .{});
    for ([_]struct { sql: []const u8, failure: anyerror }{
        .{ .sql = "ALTER TABLE exprs ADD COLUMN bad integer GENERATED ALWAYS AS (g+1) STORED", .failure = error.SqlInvalidGenerationExpression },
        .{ .sql = "ALTER TABLE exprs ADD COLUMN bad integer GENERATED ALWAYS AS (absent+1) STORED", .failure = error.UndefinedColumn },
        .{ .sql = "ALTER TABLE exprs ALTER COLUMN g SET DEFAULT 5", .failure = error.InvalidSqlSyntax },
    }) |case| {
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(case.failure, @import("schema_ddl.zig").apply(a, &schema, compiled.statement.catalog_ddl));
        try std.testing.expectEqualStrings(before, try std.json.Stringify.valueAlloc(a, schema, .{}));
    }
    var dropped = try @import("compiler.zig").compile(a, "ALTER TABLE exprs DROP COLUMN h", .{});
    defer dropped.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(a, &schema, dropped.statement.catalog_ddl));
    try std.testing.expectEqual(@as(usize, 2), schema.object.get("generated_columns").?.array.items.len);
}

test "SQL expression DDL staging unwinds every allocation fault" {
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            var created = try @import("compiler.zig").compile(a, "CREATE TABLE exprs (n smallint DEFAULT (2+3), g integer GENERATED ALWAYS AS (n+1) STORED)", .{});
            defer created.deinit();
            const bytes = try createSchemaAlloc(a, created.statement.create_table);
            var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{});
            var added = try @import("compiler.zig").compile(a, "ALTER TABLE exprs ADD COLUMN h integer GENERATED ALWAYS AS (n+2) STORED", .{});
            defer added.deinit();
            _ = try @import("schema_ddl.zig").apply(a, &schema, added.statement.catalog_ddl);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL array DDL preserves precise element identity through CREATE and ALTER" {
    var create = try @import("compiler.zig").compile(std.testing.allocator, "CREATE TABLE arrays (a int4[2][3])", .{});
    defer create.deinit();
    const created = try createSchemaAlloc(std.testing.allocator, create.statement.create_table);
    defer std.testing.allocator.free(created);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    var base = try @import("compiler.zig").compile(alloc, "CREATE TABLE arrays (id bigint)", .{});
    const candidate = try std.json.parseFromSliceLeaky(std.json.Value, alloc, created, .{});
    const properties = try @import("schema_columns.zig").properties(candidate);
    const column = try @import("schema_columns.zig").column("a", properties.object.get("a").?);
    try std.testing.expectEqual(.array, column.type);
    try std.testing.expectEqual(.int32, column.element_type.?);
    defer base.deinit();
    const original = try createSchemaAlloc(alloc, base.statement.create_table);
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, alloc, original, .{});
    var alter = try @import("compiler.zig").compile(alloc, "ALTER TABLE arrays ADD COLUMN a jsonb[]", .{});
    defer alter.deinit();
    _ = try @import("schema_ddl.zig").apply(alloc, &schema, alter.statement.catalog_ddl);
    const altered = try @import("schema_columns.zig").properties(schema);
    const added = try @import("schema_columns.zig").column("a", altered.object.get("a").?);
    try std.testing.expectEqual(.array, added.type);
    try std.testing.expectEqual(.jsonb, added.element_type.?);
}

test "SQL UUID CREATE TABLE retains typed native schema format" {
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "CREATE TABLE prepared_usage_records (id uuid)", .{});
    defer compiled.deinit();
    const bytes = try createSchemaAlloc(std.testing.allocator, compiled.statement.create_table);
    defer std.testing.allocator.free(bytes);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, bytes, .{});
    defer parsed.deinit();
    const property = parsed.value.object.get("document_schemas").?.object.get("row").?.object.get("schema").?.object.get("properties").?.object.get("id").?;
    try std.testing.expectEqualStrings("keyword", property.object.get("type").?.string);
    try std.testing.expectEqualStrings("uuid", property.object.get("format").?.string);
}

test "SQL UUID default and index DDL retain canonical value and native string key" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    var create = try @import("compiler.zig").compile(alloc, "CREATE TABLE items (id uuid)", .{});
    defer create.deinit();
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, alloc, try createSchemaAlloc(alloc, create.statement.create_table), .{});
    var default = try @import("compiler.zig").compile(alloc, "ALTER TABLE items ALTER COLUMN id SET DEFAULT '{A0EEBC999C0B4EF8BB6D6BB9BD380A11}'", .{});
    defer default.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(alloc, &schema, default.statement.catalog_ddl));
    const expression = schema.object.get("column_defaults").?.array.items[0].object.get("expression").?;
    try std.testing.expectEqualStrings("string", expression.object.get("type").?.string);
    try std.testing.expectEqualStrings("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", expression.object.get("value").?.string);
    var index = try @import("compiler.zig").compile(alloc, "CREATE INDEX items_id ON items (id)", .{});
    defer index.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(alloc, &schema, index.statement.catalog_ddl));
    const key = schema.object.get("relational_indexes").?.array.items[0].object.get("keys").?.array.items[0];
    try std.testing.expectEqualStrings("id", key.object.get("column").?.string);
}

test "SQL schema DDL preserves index ownership defaults and unrelated metadata" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var create = try @import("compiler.zig").compile(alloc, "CREATE TABLE items (id BIGINT NOT NULL, title TEXT)", .{});
    defer create.deinit();
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, try createSchemaAlloc(a, create.statement.create_table), .{ .parse_numbers = false });
    const commands = [_][]const u8{
        "CREATE UNIQUE INDEX items_id ON items (id DESC) INCLUDE (title)",
        "ALTER TABLE items ADD COLUMN enabled BOOLEAN DEFAULT TRUE",
        "ALTER TABLE items ALTER COLUMN title SET DEFAULT 'unknown'",
        "ALTER TABLE items ALTER COLUMN title DROP DEFAULT",
        "ALTER TABLE items DROP COLUMN enabled",
        "DROP INDEX items_id",
        "CREATE UNIQUE INDEX items_lower_title ON items ((lower(title))) WHERE title IS NOT NULL",
        "DROP INDEX items_lower_title",
    };
    for (commands, 0..) |command, i| {
        var compiled = try @import("compiler.zig").compile(alloc, command, .{});
        defer compiled.deinit();
        try std.testing.expect(try @import("schema_ddl.zig").apply(a, &schema, compiled.statement.catalog_ddl));
        if (i == 0) {
            try std.testing.expectEqual(@as(usize, 1), schema.object.get("relational_indexes").?.array.items.len);
            try std.testing.expectEqual(@as(usize, 1), schema.object.get("unique_constraints").?.array.items.len);
        }
        if (i == 6) {
            const constraint = schema.object.get("unique_constraints").?.array.items[0];
            try std.testing.expect(constraint.object.get("columns") == null);
            try std.testing.expectEqual(@as(usize, 1), constraint.object.get("keys").?.array.items.len);
            try std.testing.expectEqual(@as(usize, 1), constraint.object.get("where").?.array.items.len);
        }
    }
    try std.testing.expectEqual(@as(usize, 0), schema.object.get("relational_indexes").?.array.items.len);
    try std.testing.expectEqual(@as(usize, 0), schema.object.get("unique_constraints").?.array.items.len);
    try std.testing.expectEqual(@as(usize, 0), schema.object.get("column_defaults").?.array.items.len);
}

test "SQL constraints bind typed expressions and preserve composite FK actions" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var create = try @import("compiler.zig").compile(alloc, "CREATE TABLE items (id BIGINT, parent BIGINT)", .{});
    defer create.deinit();
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, try createSchemaAlloc(a, create.statement.create_table), .{ .parse_numbers = false });
    for ([_][]const u8{
        "ALTER TABLE items ADD CONSTRAINT unique_id UNIQUE (id, parent)",
        "ALTER TABLE items ADD CONSTRAINT positive CHECK (id > 0 AND parent IS NOT NULL)",
        "ALTER TABLE items ADD CONSTRAINT fk FOREIGN KEY (parent) REFERENCES parents (id) MATCH PARTIAL ON DELETE SET NULL ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED",
    }) |sql| {
        var compiled = try @import("compiler.zig").compile(alloc, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(try @import("schema_ddl.zig").apply(a, &schema, compiled.statement.catalog_ddl));
    }
    const fk = schema.object.get("foreign_keys").?.array.items[0];
    try std.testing.expectEqualStrings("partial", fk.object.get("match").?.string);
    try std.testing.expectEqualStrings("set_null", fk.object.get("on_delete").?.string);
    try std.testing.expectEqualStrings("deferred", fk.object.get("timing").?.string);
    try std.testing.expectEqualStrings("and", schema.object.get("checks").?.array.items[0].object.get("expression").?.object.get("op").?.string);
}

fn uniqueNullSchema(alloc: std.mem.Allocator) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var created = try @import("compiler.zig").compile(alloc, "CREATE TABLE items (tenant BIGINT NOT NULL, email TEXT UNIQUE NULLS NOT DISTINCT, status TEXT)", .{});
    defer created.deinit();
    const bytes = try createSchemaAlloc(alloc, created.statement.create_table);
    defer alloc.free(bytes);
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{});
    for ([_][]const u8{
        "ALTER TABLE items ADD CONSTRAINT tenant_email UNIQUE NULLS NOT DISTINCT (tenant, email) DEFERRABLE INITIALLY DEFERRED",
        "CREATE UNIQUE INDEX folded_email ON items (lower(email)) NULLS NOT DISTINCT WHERE status='active'",
        "CREATE UNIQUE INDEX ordinary_email ON items (email) NULLS DISTINCT",
    }) |sql| {
        var compiled = try @import("compiler.zig").compile(alloc, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(try @import("schema_ddl.zig").apply(a, &schema, compiled.statement.catalog_ddl));
    }
    const encoded = try std.json.Stringify.valueAlloc(a, schema, .{});
    var parsed = try @import("../schema/mod.zig").parseValidatedTableSchema(alloc, encoded);
    defer parsed.deinit(alloc);
    const definitions = try parsed.relationalUniqueDefinitions(a);
    try std.testing.expectEqual(@as(usize, 4), definitions.len);
    for (definitions[0..3]) |definition| try std.testing.expect(definition.nulls_not_distinct);
    try std.testing.expect(!definitions[3].nulls_not_distinct);
    try std.testing.expect(definitions[1].deferrable);
    try std.testing.expectEqual(.deferred, definitions[1].timing);
    try std.testing.expectEqual(@as(usize, 1), definitions[2].keys.len);
    try std.testing.expectEqual(@as(usize, 1), definitions[2].where.len);
    const wire = schema.object.get("unique_constraints").?.array.items;
    try std.testing.expectEqualStrings("index", wire[2].object.get("origin").?.string);
    try std.testing.expectEqualStrings("index", wire[3].object.get("origin").?.string);
}

test "SQL UNIQUE null semantics survive public schema lowering and allocation failure" {
    try uniqueNullSchema(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, uniqueNullSchema, .{});
}

test "SQL CREATE TABLE combines inline primary keys and named composite declarations" {
    const alloc = std.testing.allocator;
    var compiled = try @import("compiler.zig").compile(alloc, "CREATE TABLE items (id BIGINT PRIMARY KEY, parent BIGINT REFERENCES parents (id), name TEXT CONSTRAINT unique_name UNIQUE, CONSTRAINT positive CHECK (id > 0), UNIQUE (id, name))", .{});
    defer compiled.deinit();
    const encoded = try createSchemaAlloc(alloc, compiled.statement.create_table);
    defer alloc.free(encoded);
    var schema = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer schema.deinit();
    try std.testing.expectEqual(@as(usize, 3), schema.value.object.get("unique_constraints").?.array.items.len);
    try std.testing.expect(schema.value.object.get("unique_constraints").?.array.items[0].object.get("primary").?.bool);
    try std.testing.expectEqual(@as(usize, 1), schema.value.object.get("foreign_keys").?.array.items.len);
    try std.testing.expectEqual(@as(usize, 1), schema.value.object.get("checks").?.array.items.len);
    try std.testing.expectEqualStrings("id", schema.value.object.get("document_schemas").?.object.get("row").?.object.get("schema").?.object.get("required").?.array.items[0].string);
    var second = try @import("compiler.zig").compile(alloc, "ALTER TABLE items ADD CONSTRAINT another_pk PRIMARY KEY (name)", .{});
    defer second.deinit();
    try std.testing.expectError(error.SqlConstraintAlreadyExists, @import("schema_ddl.zig").apply(alloc, &schema.value, second.statement.catalog_ddl));
}

test "SQL ALTER TABLE primary key marks every key column nonnullable with one unique declaration" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const schema_alloc = arena.allocator();
    var create = try @import("compiler.zig").compile(alloc, "CREATE TABLE items (tenant BIGINT, id BIGINT, note TEXT)", .{});
    defer create.deinit();
    const encoded = try createSchemaAlloc(alloc, create.statement.create_table);
    defer alloc.free(encoded);
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, schema_alloc, encoded, .{ .parse_numbers = false });
    var invalid = try @import("compiler.zig").compile(alloc, "ALTER TABLE items ADD CONSTRAINT bad_pk PRIMARY KEY (tenant, missing)", .{});
    defer invalid.deinit();
    try std.testing.expectError(error.UndefinedColumn, @import("schema_ddl.zig").apply(schema_alloc, &schema, invalid.statement.catalog_ddl));
    try std.testing.expectEqual(true, schema.object.get("document_schemas").?.object.get("row").?.object.get("schema").?.object.get("properties").?.object.get("tenant").?.object.get("nullable").?.bool);
    try std.testing.expect(schema.object.get("unique_constraints") == null);
    var alter = try @import("compiler.zig").compile(alloc, "ALTER TABLE items ADD CONSTRAINT items_pk PRIMARY KEY (tenant, id)", .{});
    defer alter.deinit();
    try std.testing.expect(try @import("schema_ddl.zig").apply(schema_alloc, &schema, alter.statement.catalog_ddl));
    const row = schema.object.get("document_schemas").?.object.get("row").?.object.get("schema").?;
    const properties = row.object.get("properties").?.object;
    try std.testing.expectEqual(false, properties.get("tenant").?.object.get("nullable").?.bool);
    try std.testing.expectEqual(false, properties.get("id").?.object.get("nullable").?.bool);
    try std.testing.expectEqual(true, properties.get("note").?.object.get("nullable").?.bool);
    const required = row.object.get("required").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), required.len);
    try std.testing.expectEqualStrings("tenant", required[0].string);
    try std.testing.expectEqualStrings("id", required[1].string);
    const uniques = schema.object.get("unique_constraints").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), uniques.len);
    try std.testing.expectEqualStrings("items_pk", uniques[0].object.get("name").?.string);
    try std.testing.expect(uniques[0].object.get("primary").?.bool);
    var second = try @import("compiler.zig").compile(alloc, "ALTER TABLE items ADD CONSTRAINT other_pk PRIMARY KEY (note)", .{});
    defer second.deinit();
    try std.testing.expectError(error.SqlConstraintAlreadyExists, @import("schema_ddl.zig").apply(schema_alloc, &schema, second.statement.catalog_ddl));
    const final_json = try std.json.Stringify.valueAlloc(alloc, schema, .{});
    defer alloc.free(final_json);
    var validated = try @import("../schema/mod.zig").parseValidatedTableSchema(alloc, final_json);
    defer validated.deinit(alloc);
    const nullable_primary = try std.mem.replaceOwned(u8, alloc, final_json, "\"nullable\":false", "\"nullable\":true");
    defer alloc.free(nullable_primary);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, @import("../schema/mod.zig").parseValidatedTableSchema(alloc, nullable_primary));
    const optional_primary = try std.mem.replaceOwned(u8, alloc, final_json, "\"required\":[\"tenant\",\"id\"]", "\"required\":[]");
    defer alloc.free(optional_primary);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, @import("../schema/mod.zig").parseValidatedTableSchema(alloc, optional_primary));
}

test "SQL catalog DDL parser preserves qualified scope and native operations" {
    const compile = @import("compiler.zig").compile;
    for ([_]struct { sql: []const u8, kind: @FieldType(ast.CatalogDdl, "kind"), action: @FieldType(ast.CatalogDdl, "action") }{
        .{ .sql = "CREATE DATABASE IF NOT EXISTS analytics", .kind = .database, .action = .create },
        .{ .sql = "CREATE SCHEMA analytics.reporting", .kind = .namespace, .action = .create },
        .{ .sql = "CREATE TABLESPACE cold LOCATION 's3://bucket/path'", .kind = .tablespace, .action = .create },
        .{ .sql = "DROP SCHEMA IF EXISTS analytics.reporting", .kind = .namespace, .action = .drop },
        .{ .sql = "ALTER TABLE analytics.reporting.items RENAME TO renamed", .kind = .table, .action = .rename },
        .{ .sql = "ALTER DATABASE analytics SET TABLESPACE cold", .kind = .database, .action = .set_tablespace },
    }) |case| {
        var compiled = try compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(case.kind, compiled.statement.catalog_ddl.kind);
        try std.testing.expectEqual(case.action, compiled.statement.catalog_ddl.action);
    }
}

test "SQL boolean partial index predicates normalize without losing NULL membership" {
    const compiler = @import("compiler.zig");
    const ddl = @import("schema_ddl.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var create = try compiler.compile(a, "CREATE TABLE threads (archived BOOLEAN NOT NULL, optional BOOLEAN, preview TEXT)", .{});
    defer create.deinit();
    const original = try createSchemaAlloc(a, create.statement.create_table);
    const cases = [_]struct { sql: []const u8, column: []const u8 = "archived", op: []const u8 = "eq", value: bool }{
        .{ .sql = "archived", .value = true },
        .{ .sql = "NOT archived", .value = false },
        .{ .sql = "NOT NOT archived", .value = true },
        .{ .sql = "archived IS TRUE", .value = true },
        .{ .sql = "archived IS FALSE", .value = false },
        .{ .sql = "archived IS NOT TRUE", .op = "is_distinct", .value = true },
        .{ .sql = "archived IS NOT FALSE", .op = "is_distinct", .value = false },
        .{ .sql = "NOT (archived = true)", .value = false },
        .{ .sql = "NOT (archived <> true)", .value = true },
        .{ .sql = "NOT (archived IS FALSE)", .op = "is_distinct", .value = false },
        .{ .sql = "optional", .column = "optional", .value = true },
        .{ .sql = "NOT optional", .column = "optional", .value = false },
        .{ .sql = "optional IS TRUE", .column = "optional", .value = true },
        .{ .sql = "optional IS FALSE", .column = "optional", .value = false },
        .{ .sql = "NOT (optional = true)", .column = "optional", .value = false },
        .{ .sql = "optional IS NOT TRUE", .column = "optional", .op = "is_distinct", .value = true },
        .{ .sql = "optional IS NOT FALSE", .column = "optional", .op = "is_distinct", .value = false },
        .{ .sql = "NOT (optional IS TRUE)", .column = "optional", .op = "is_distinct", .value = true },
        .{ .sql = "NOT (optional IS NOT FALSE)", .column = "optional", .value = false },
    };
    for (cases) |case| {
        var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, original, .{});
        var compiled = try compiler.compile(a, try std.fmt.allocPrint(a, "CREATE INDEX visible ON threads(preview) WHERE {s}", .{case.sql}), .{});
        defer compiled.deinit();
        try std.testing.expect(try ddl.apply(a, &schema, compiled.statement.catalog_ddl));
        const conditions = schema.object.get("relational_indexes").?.array.items[0].object.get("where").?.array.items;
        try std.testing.expectEqual(@as(usize, 1), conditions.len);
        try std.testing.expectEqualStrings(case.column, conditions[0].object.get("column").?.string);
        try std.testing.expectEqualStrings(case.op, conditions[0].object.get("op").?.string);
        try std.testing.expectEqual(case.value, conditions[0].object.get("value").?.bool);
    }
    for ([_][]const u8{ "archived AND preview <> ''", "NOT (NOT archived OR preview = '')" }) |predicate| {
        var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, original, .{});
        var compiled = try compiler.compile(a, try std.fmt.allocPrint(a, "CREATE UNIQUE INDEX visible ON threads(preview) WHERE {s}", .{predicate}), .{});
        defer compiled.deinit();
        try std.testing.expect(try ddl.apply(a, &schema, compiled.statement.catalog_ddl));
        const index_where = schema.object.get("relational_indexes").?.array.items[0].object.get("where").?;
        const unique_where = schema.object.get("unique_constraints").?.array.items[0].object.get("where").?;
        try std.testing.expectEqual(@as(usize, 2), index_where.array.items.len);
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, index_where, .{}), try std.json.Stringify.valueAlloc(a, unique_where, .{}));
        try std.testing.expectEqualStrings("eq", index_where.array.items[0].object.get("op").?.string);
        try std.testing.expectEqual(true, index_where.array.items[0].object.get("value").?.bool);
        try std.testing.expectEqualStrings("ne", index_where.array.items[1].object.get("op").?.string);
    }
}

test "SQL boolean partial indexes reject nonboolean columns and unsupported disjunctions" {
    const compiler = @import("compiler.zig");
    const ddl = @import("schema_ddl.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var create = try compiler.compile(a, "CREATE TABLE threads (archived BOOLEAN, preview TEXT)", .{});
    defer create.deinit();
    const original = try createSchemaAlloc(a, create.statement.create_table);
    for ([_][]const u8{ "preview", "NOT preview", "preview IS FALSE" }) |predicate| {
        var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, original, .{});
        var compiled = try compiler.compile(a, try std.fmt.allocPrint(a, "CREATE INDEX visible ON threads(preview) WHERE {s}", .{predicate}), .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlTypeMismatch, ddl.apply(a, &schema, compiled.statement.catalog_ddl));
    }
    for ([_][]const u8{ "archived OR preview = ''", "NOT (archived AND preview = '')" }) |predicate| {
        var schema = try std.json.parseFromSliceLeaky(std.json.Value, a, original, .{});
        var compiled = try compiler.compile(a, try std.fmt.allocPrint(a, "CREATE INDEX visible ON threads(preview) WHERE {s}", .{predicate}), .{});
        defer compiled.deinit();
        try std.testing.expectError(error.UnsupportedSqlShape, ddl.apply(a, &schema, compiled.statement.catalog_ddl));
    }
}

test "SQL named enum declared columns publish one owned directory without changing their input intents" {
    const a = std.testing.allocator;
    var definition = try catalog.named_types.Owned.create(a, &.{ "z", "a", "" });
    defer definition.deinit();
    const record: catalog.named_types.Record = .{ .identity = try catalog.named_types.Identity.init(17, 2, 1, @splat(8)), .definition = definition.definition, .owner = .auth_disabled };
    var view = try catalog.enum_values.View.init(a, record);
    defer view.deinit(a);
    var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE typed (state visibility, mirror public.visibility)", .{});
    defer compiled.deinit();
    const columns = try a.dupe(ast.Column, compiled.statement.create_table.columns);
    defer a.free(columns);
    for (columns) |*column| column.enum_view = &view;
    var bound = compiled.statement.create_table;
    bound.columns = columns;
    const bytes = try createSchemaAlloc(a, bound);
    defer a.free(bytes);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed.value.object.get("named_types").?.array.items.len);
    try std.testing.expect(compiled.statement.create_table.columns[0].enum_view == null);
    var validator = try @import("../schema/mod.zig").CompiledTableValidator.init(a, bytes);
    defer validator.deinit(a);
    var row = try std.json.parseFromSlice(std.json.Value, a, "{\"state\":\"z\",\"mirror\":\"a\"}", .{});
    defer row.deinit();
    try validator.prepareValue(row.arena.allocator(), a, &row.value);
    var invalid = try std.json.parseFromSlice(std.json.Value, a, "{\"state\":\"Z\"}", .{});
    defer invalid.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, validator.prepareValue(invalid.arena.allocator(), a, &invalid.value));
}

test "SQL named enum defaults generated values and CHECKs share native preparation and cold schema validation" {
    const a = std.testing.allocator;
    var definition = try catalog.named_types.Owned.create(a, &.{ "z", "a", "" });
    defer definition.deinit();
    const record: catalog.named_types.Record = .{ .identity = try catalog.named_types.Identity.init(17, 2, 1, @splat(8)), .definition = definition.definition, .owner = .auth_disabled };
    var view = try catalog.enum_values.View.init(a, record);
    defer view.deinit(a);
    var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE typed (state visibility DEFAULT 'a', mirror visibility GENERATED ALWAYS AS (state) STORED, CHECK (state < ''))", .{});
    defer compiled.deinit();
    const columns = try a.dupe(ast.Column, compiled.statement.create_table.columns);
    defer a.free(columns);
    for (columns) |*column| column.enum_view = &view;
    var bound = compiled.statement.create_table;
    bound.columns = columns;
    const bytes = try createSchemaAlloc(a, bound);
    defer a.free(bytes);
    var validator = try @import("../schema/mod.zig").CompiledTableValidator.init(a, bytes);
    defer validator.deinit(a);
    var row = try std.json.parseFromSlice(std.json.Value, a, "{}", .{});
    defer row.deinit();
    try validator.prepareValue(row.arena.allocator(), a, &row.value);
    try std.testing.expectEqualStrings("a", row.value.object.get("state").?.string);
    try std.testing.expectEqualStrings("a", row.value.object.get("mirror").?.string);
    try validator.validateValue(a, &row.value);
    var cold = try @import("../schema/mod.zig").CompiledTableValidator.init(a, bytes);
    defer cold.deinit(a);
    try cold.validateValue(a, &row.value);
    const runtime = try @import("../schema/mod.zig").deriveRuntimeTableSchema(a, validator.schema);
    defer @import("../storage/schema.zig").freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_enum_expressions);
    try std.testing.expectEqual(@as(u32, 40), @import("../storage/schema.zig").requiredReaderVersion(runtime));
    for ([_][]const u8{ "{\"state\":\"z\"}", "{\"state\":null}" }) |source| {
        var supplied = try std.json.parseFromSlice(std.json.Value, a, source, .{});
        defer supplied.deinit();
        try validator.prepareValue(supplied.arena.allocator(), a, &supplied.value);
        const state = supplied.value.object.get("state").?;
        const mirror = supplied.value.object.get("mirror").?;
        try std.testing.expectEqual(std.meta.activeTag(state), std.meta.activeTag(mirror));
        if (state == .string) try std.testing.expectEqualStrings(state.string, mirror.string);
        try cold.validateValue(a, &supplied.value);
    }
    var phased = try std.json.parseFromSlice(std.json.Value, a, "{\"state\":\"z\"}", .{});
    defer phased.deinit();
    const candidate = try validator.prepareCandidateValueWithNulls(phased.arena.allocator(), &phased.value, &.{});
    _ = try validator.prepareSelectedValueWithNulls(phased.arena.allocator(), &phased.value, candidate.fields);
    try std.testing.expectEqualStrings("z", phased.value.object.get("mirror").?.string);
    var rejected = try std.json.parseFromSlice(std.json.Value, a, "{\"state\":\"\"}", .{});
    defer rejected.deinit();
    try std.testing.expectError(error.RelationalCheckViolation, validator.prepareValue(rejected.arena.allocator(), a, &rejected.value));
}

test "SQL named enum CREATE UNIQUE retains resolved type directory and stable native constraint identities" {
    const a = std.testing.allocator;
    const types = @import("../system_catalog/named_types.zig");
    var definition = try types.Owned.create(a, &.{ "queued", "processing", "done" });
    defer definition.deinit();
    const record: types.Record = .{ .identity = try types.Identity.init(17, 2, 1, @splat(8)), .definition = definition.definition, .owner = .auth_disabled };
    var view = try catalog.enum_values.View.init(a, record);
    defer view.deinit(a);
    var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE enum_epoch_parent (id UUID PRIMARY KEY, state usage_status UNIQUE)", .{});
    defer compiled.deinit();
    var create = compiled.statement.create_table;
    const columns = try a.dupe(ast.Column, create.columns);
    defer a.free(columns);
    columns[1].enum_view = &view;
    create.columns = columns;
    const bytes = try createSchemaAlloc(a, create);
    defer a.free(bytes);
    var prepared = try @import("../schema/mod.zig").PreparedSchemaDefinition.init(a, bytes);
    defer prepared.deinit(a);
    var integrity = try @import("../schema/relational_declarations.zig").compileCatalog(a, prepared.public_schema, 7, null);
    defer integrity.deinit();
    var projection = std.heap.ArenaAllocator.init(a);
    defer projection.deinit();
    const uniques = try prepared.public_schema.relationalUniqueDefinitions(projection.allocator());
    try std.testing.expectEqual(@as(usize, 2), uniques.len);
    const before = try @import("../schema/relational_declarations.zig").definitionFingerprints(projection.allocator(), prepared.public_schema, prepared.runtime_schema);
    const added = try types.Owned.add(projection.allocator(), record.definition, "archived", .end);
    var next_record = record;
    next_record.identity.generation += 1;
    next_record.definition = added.definition;
    const json = try std.json.parseFromSliceLeaky(std.json.Value, projection.allocator(), bytes, .{});
    var before_json = json;
    try before_json.object.put(projection.allocator(), "version", .{ .integer = 1 });
    const versioned = try std.json.Stringify.valueAlloc(projection.allocator(), before_json, .{});
    const after = try catalog.named_layouts.additiveSchemaAlloc(projection.allocator(), versioned, record, next_record);
    var successor = try @import("../schema/mod.zig").PreparedSchemaDefinition.init(a, after);
    defer successor.deinit(a);
    const retained = try @import("../schema/relational_declarations.zig").definitionFingerprints(projection.allocator(), successor.public_schema, successor.runtime_schema);
    try std.testing.expectEqual(before.len, retained.len);
    for (before, retained) |prior, current| try std.testing.expectEqualDeep(prior.fingerprint, current.fingerprint);
    // Reusing labels and a physical carrier never aliases a different origin.
    var rebound = record;
    rebound.identity.origin_id[0] ^= 1;
    const old_registry = prepared.runtime_schema.named_types;
    prepared.runtime_schema.named_types = &.{rebound};
    defer prepared.runtime_schema.named_types = old_registry;
    const different = try @import("../schema/relational_declarations.zig").definitionFingerprints(projection.allocator(), prepared.public_schema, prepared.runtime_schema);
    try std.testing.expect(!std.mem.eql(u8, &before[1].fingerprint, &different[1].fingerprint));
}

test "SQL LIKE definitions copy ordered typed declarations without physical or policy ownership" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var source = try @import("compiler.zig").compile(a, "CREATE TABLE source(id BIGINT PRIMARY KEY, amount NUMERIC(9,2) DEFAULT 12.345, doubled BIGINT GENERATED ALWAYS AS (id * 2) STORED, CONSTRAINT amount_check CHECK (amount > 0), UNIQUE (amount) INCLUDE(id))", .{});
    defer source.deinit();
    const source_json = try createSchemaAlloc(a, source.statement.create_table);
    var definition = try std.json.parseFromSliceLeaky(std.json.Value, a, source_json, .{ .parse_numbers = false });
    try definition.object.put(a, "version", .{ .integer = 17 });
    try definition.object.put(a, "row_policy", .{ .string = "must-not-copy" });
    const before = try std.json.Stringify.valueAlloc(a, definition, .{});
    var clone = try @import("compiler.zig").compile(a, "CREATE TABLE cloned(prefix TEXT, LIKE source INCLUDING ALL, suffix BIGINT GENERATED ALWAYS AS (id + 1) STORED)", .{});
    defer clone.deinit();
    const encoded = try createSchemaFromDefinitionsAlloc(a, clone.statement.create_table, &.{definition}, .{});
    const copied = try std.json.parseFromSliceLeaky(std.json.Value, a, encoded, .{ .parse_numbers = false });
    const properties = try @import("schema_columns.zig").properties(copied);
    try std.testing.expectEqual(@as(usize, 5), properties.object.count());
    for ([_][]const u8{ "prefix", "id", "amount", "doubled", "suffix" }, properties.object.keys()) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expect(copied.object.get("version") == null);
    try std.testing.expect(copied.object.get("row_policy") == null);
    try std.testing.expect(copied.object.get("foreign_keys") == null);
    try std.testing.expectEqualStrings("amount_check", copied.object.get("checks").?.array.items[0].object.get("name").?.string);
    try std.testing.expectEqualStrings("cloned_pkey", copied.object.get("unique_constraints").?.array.items[0].object.get("name").?.string);
    try std.testing.expectEqualStrings("cloned_amount_id_key", copied.object.get("unique_constraints").?.array.items[1].object.get("name").?.string);
    try std.testing.expectEqual(@as(usize, 2), copied.object.get("generated_columns").?.array.items.len);
    try std.testing.expectEqual(@as(usize, 1), copied.object.get("column_defaults").?.array.items.len);
    try std.testing.expectEqualStrings(before, try std.json.Stringify.valueAlloc(a, definition, .{}));
    var plain = try @import("compiler.zig").compile(a, "CREATE TABLE plain (LIKE source INCLUDING ALL EXCLUDING ALL)", .{});
    defer plain.deinit();
    const minimal = try std.json.parseFromSliceLeaky(std.json.Value, a, try createSchemaFromDefinitionsAlloc(a, plain.statement.create_table, &.{definition}, .{}), .{});
    try std.testing.expect(minimal.object.get("checks") == null);
    try std.testing.expect(minimal.object.get("unique_constraints") == null);
    try std.testing.expectEqual(@as(usize, 0), minimal.object.get("generated_columns").?.array.items.len);
    try std.testing.expectEqual(@as(usize, 0), minimal.object.get("column_defaults").?.array.items.len);
    const row = minimal.object.get("document_schemas").?.object.get("row").?.object.get("schema").?;
    try std.testing.expectEqualStrings("id", row.object.get("required").?.array.items[0].string);
    const validated = try @import("../schema/mod.zig").parseSchemaUpdateRequest(a, encoded);
    try std.testing.expect(validated.len != 0);
}

test "SQL LIKE definitions reject duplicate columns detached sources and counter copying" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var source = try @import("compiler.zig").compile(a, "CREATE TABLE source(id BIGINT NOT NULL)", .{});
    defer source.deinit();
    var definition = try std.json.parseFromSliceLeaky(std.json.Value, a, try createSchemaAlloc(a, source.statement.create_table), .{});
    var clone = try @import("compiler.zig").compile(a, "CREATE TABLE cloned (LIKE source INCLUDING ALL)", .{});
    defer clone.deinit();
    try std.testing.expectError(error.InvalidSqlBackendResponse, createSchemaFromDefinitionsAlloc(a, clone.statement.create_table, &.{}, .{}));
    var duplicate = try @import("compiler.zig").compile(a, "CREATE TABLE cloned (id TEXT, LIKE source)", .{});
    defer duplicate.deinit();
    try std.testing.expectError(error.DuplicateSqlColumn, createSchemaFromDefinitionsAlloc(a, duplicate.statement.create_table, &.{definition}, .{}));
    const binding: @import("../system_catalog/column_sequences.zig").Binding = .{ .generation = .serial, .incarnation = @splat(1), .sequence_id = 10, .namespace_id = 2, .owner = .{ .table_id = 7, .column_id = 3 }, .target = .{ .table = "source_id_seq" } };
    try definition.object.put(a, "column_defaults", try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, .{.{ .column = "id", .sequence = binding }}, .{}), .{}));
    try std.testing.expectError(error.UnsupportedSqlExecution, createSchemaFromDefinitionsAlloc(a, clone.statement.create_table, &.{definition}, .{}));
    var plain = try @import("compiler.zig").compile(a, "CREATE TABLE cloned (LIKE source EXCLUDING DEFAULTS)", .{});
    defer plain.deinit();
    _ = try createSchemaFromDefinitionsAlloc(a, plain.statement.create_table, &.{definition}, .{});
}

test "SQL LIKE definitions release every failed request preparation allocation" {
    const a = std.testing.allocator;
    var source = try @import("compiler.zig").compile(a, "CREATE TABLE source(id BIGINT PRIMARY KEY, label TEXT DEFAULT 'ready')", .{});
    defer source.deinit();
    const bytes = try createSchemaAlloc(a, source.statement.create_table);
    defer a.free(bytes);
    var definition = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
    defer definition.deinit();
    var clone = try @import("compiler.zig").compile(a, "CREATE TABLE cloned (LIKE source INCLUDING ALL)", .{});
    defer clone.deinit();
    const Probe = struct {
        fn run(backing: std.mem.Allocator, create: ast.CreateTable, value: std.json.Value) !void {
            const copied = try createSchemaFromDefinitionsAlloc(backing, create, &.{value}, .{});
            defer backing.free(copied);
        }
    };
    try Probe.run(a, clone.statement.create_table, definition.value);
    try std.testing.checkAllAllocationFailures(a, Probe.run, .{ clone.statement.create_table, definition.value });
}

test "SQL durable string lengths prepare defaults generated values checks and capability fences" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE lengths(body TEXT, n INT GENERATED ALWAYS AS (length(body)) STORED, bytes INT GENERATED ALWAYS AS (octet_length(body)) STORED, bits INT GENERATED ALWAYS AS (bit_length(body)) STORED, CHECK(length(body)>0))", .{});
    defer compiled.deinit();
    const definition = try createSchemaAlloc(a, compiled.statement.create_table);
    defer a.free(definition);
    var parsed = try @import("../schema/mod.zig").parseValidatedTableSchema(a, definition);
    defer parsed.deinit(a);
    const runtime = try @import("../schema/mod.zig").deriveRuntimeTableSchema(a, parsed);
    defer @import("../storage/schema.zig").freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_string_lengths);
    try std.testing.expectEqual(@as(u32, 42), @import("../storage/schema.zig").requiredReaderVersion(runtime));
}

test "SQL LIKE definitions require prepared fresh identity intent without copying source counter ownership" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var source = try @import("compiler.zig").compile(a, "CREATE TABLE source(id BIGINT NOT NULL)", .{});
    defer source.deinit();
    var definition = try std.json.parseFromSliceLeaky(std.json.Value, a, try createSchemaAlloc(a, source.statement.create_table), .{});
    const Binding = @import("../system_catalog/column_sequences.zig").Binding;
    const binding: Binding = .{ .generation = .always, .incarnation = @splat(1), .sequence_id = 10, .namespace_id = 2, .owner = .{ .table_id = 7, .column_id = 3 }, .target = .{ .table = "source_id_seq" } };
    try definition.object.put(a, "column_defaults", try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, .{.{ .column = "id", .sequence = binding }}, .{}), .{}));
    var clone = try @import("compiler.zig").compile(a, "CREATE TABLE cloned (LIKE source INCLUDING IDENTITY)", .{});
    defer clone.deinit();
    try std.testing.expectError(error.UnsupportedSqlExecution, createSchemaFromDefinitionsAlloc(a, clone.statement.create_table, &.{definition}, .{}));
    const encoded = try createSchemaFromDefinitionsAndSequencesAlloc(a, clone.statement.create_table, &.{definition}, &.{.{ .column = "id", .generation = .always, .options = .{ .integer = .int64, .start = 42, .increment = 3 } }}, .{});
    const prepared = try std.json.parseFromSliceLeaky(std.json.Value, a, encoded, .{});
    try std.testing.expectEqual(@as(usize, 0), prepared.object.get("column_defaults").?.array.items.len);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "source_id_seq") == null);
}

test "SQL DDL bound callbacks preserve type and expression owners through backend decoration" {
    const a = std.testing.allocator;
    const Owner = struct {
        cookie: u64 = 0x123456789,
        resolutions: usize = 0,
        validations: usize = 0,
        fn types(raw: *anyopaque, alloc: std.mem.Allocator, create: ast.CreateTable) !ast.CreateTable {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 0x123456789), self.cookie);
            self.resolutions += 1;
            var result = create;
            const columns = try alloc.dupe(ast.Column, create.columns);
            for (columns) |*column| {
                column.named_type = null;
                column.type = .string;
                column.element_type = .text;
            }
            result.columns = columns;
            return result;
        }
        fn expressions(raw: *anyopaque, _: std.mem.Allocator, _: ast.Statement) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 0x123456789), self.cookie);
            try std.testing.expectEqual(@as(usize, 1), self.resolutions);
            self.validations += 1;
        }
    };
    const Decorator = struct {
        cookie: u64 = 0x987654321,
        checkpoints: usize = 0,
        dispatches: usize = 0,
        fn checkpoint(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 0x987654321), self.cookie);
            self.checkpoints += 1;
        }
        fn dispatch(raw: *anyopaque, _: catalog.DdlAllocators, ddl: catalog.Ddl) !catalog.DdlOutcome {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 0x987654321), self.cookie);
            try std.testing.expect(ddl == .create_table);
            self.dispatches += 1;
            return .{};
        }
    };
    var owner: Owner = .{};
    var decorator: Decorator = .{};
    var backend: catalog.Backend = .{
        .ptr = &owner,
        .vtable = undefined,
        .resolve_declared_types = .{ .ptr = &owner, .resolve = Owner.types },
        .validate_persisted_expressions = .{ .ptr = &owner, .validate = Owner.expressions },
    };
    backend.ptr = &decorator;
    backend.vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Decorator.checkpoint, .ddl = Decorator.dispatch };
    var parsed = try @import("compiler.zig").compile(a, "CREATE TABLE t(c public.email)", .{});
    defer parsed.deinit();
    _ = try execute(.{ .scratch = a, .result = a }, backend, parsed.statement);
    try std.testing.expectEqual(@as(usize, 1), owner.resolutions);
    try std.testing.expectEqual(@as(usize, 1), owner.validations);
    try std.testing.expectEqual(@as(usize, 1), decorator.dispatches);
    try std.testing.expectEqual(@as(usize, 2), decorator.checkpoints);
}

fn qualifiedForeignKeyCandidates(a: std.mem.Allocator) !void {
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const scratch = region.allocator();
    const cases = [_]struct { sql: []const u8, database: ?[]const u8 = null, namespace: ?[]const u8 = null, table: []const u8 }{
        .{ .sql = "CREATE TABLE child(id bigint REFERENCES parent(id))", .table = "parent" },
        .{ .sql = "CREATE TABLE child(id bigint REFERENCES public.parent(id))", .namespace = "public", .table = "parent" },
        .{ .sql = "CREATE TABLE child(id bigint REFERENCES \"Other.Scope\".\"Parent.With.Dot\"(id))", .namespace = "Other.Scope", .table = "Parent.With.Dot" },
        .{ .sql = "CREATE TABLE child(id bigint, CONSTRAINT fk FOREIGN KEY(id) REFERENCES warehouse.public.parent(id))", .database = "warehouse", .namespace = "public", .table = "parent" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        const fk = compiled.statement.create_table.constraints[0].add_foreign_key;
        try std.testing.expectEqualDeep(case.database, fk.parent.database);
        try std.testing.expectEqualDeep(case.namespace, fk.parent.namespace);
        try std.testing.expectEqualStrings(case.table, fk.parent.table);
        const schema = try std.json.parseFromSliceLeaky(std.json.Value, scratch, try createSchemaAlloc(scratch, compiled.statement.create_table), .{});
        const parent = schema.object.get("foreign_keys").?.array.items[0].object.get("parent_table").?;
        if (case.namespace == null) {
            try std.testing.expectEqualStrings(case.table, parent.string);
        } else {
            const name = try record_reader.parseFromValueLeaky(ast.Name, scratch, parent, .{});
            try std.testing.expectEqualDeep(case.database, name.database);
            try std.testing.expectEqualDeep(case.namespace, name.namespace);
            try std.testing.expectEqualStrings(case.table, name.table);
        }
    }
    var alter = try @import("compiler.zig").compile(a, "ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY(id) REFERENCES \"Other.Scope\".parent(id)", .{});
    defer alter.deinit();
    try std.testing.expectEqualStrings("Other.Scope", alter.statement.catalog_ddl.schema_change.?.add_foreign_key.parent.namespace.?);
}

test "SQL qualified foreign key candidates retain components and quoted identity through allocation faults" {
    try qualifiedForeignKeyCandidates(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, qualifiedForeignKeyCandidates, .{});
}

test "SQL trigger DDL classifies original accepted publications before dispatch and preserves exactly one effect" {
    const a = std.testing.allocator;
    const Probe = struct {
        calls: usize = 0,
        checkpoints: usize = 0,
        pending: bool,
        fn checkpoint(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.checkpoints += 1;
        }
        fn ddl(raw: *anyopaque, _: catalog.DdlAllocators, request: catalog.Ddl) !catalog.DdlOutcome {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(request == .catalog_ddl);
            try std.testing.expect(request.catalog_ddl.trigger != null);
            try std.testing.expect(request.catalog_ddl.schema_change == null);
            self.calls += 1; // The accepted publication may not be replayed.
            return .{ .mutation_outcome = if (self.pending) .committed_pending else .committed };
        }
    };
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    const ids = [_][]const u8{ "sql-0751", "sql-0752", "sql-0753" };
    for (ids, 0..) |id, ordinal| {
        for ([_]bool{ false, true }) |pending| {
            var compiled = try @import("compiler.zig").compile(a, (try corpus.get(id)).sql, .{});
            defer compiled.deinit();
            var probe: Probe = .{ .pending = pending };
            const backend: catalog.Backend = .{ .ptr = &probe, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Probe.checkpoint, .ddl = Probe.ddl } };
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            const bound = try @import("describe.zig").bind(scratch, backend, &compiled, &.{});
            try std.testing.expect(bound.table == null);
            try std.testing.expectEqual(@as(usize, 0), probe.calls);
            const checkpoints_before = probe.checkpoints;
            const output = try execute(.{ .result = scratch, .scratch = scratch }, backend, compiled.statement);
            try std.testing.expectEqualStrings(if (pending) "DDL PENDING" else if (ordinal == 2) "DROP TRIGGER" else "CREATE TRIGGER", output.command_tag);
            try std.testing.expectEqual(if (pending) catalog.MutationOutcome.committed_pending else catalog.MutationOutcome.committed, output.mutation_outcome.?);
            try std.testing.expectEqual(@as(usize, 1), probe.calls);
            try std.testing.expectEqual(checkpoints_before + 2, probe.checkpoints);
        }
    }
}

test "SQL trigger DDL malformed response shape rejects before checkpoint or backend mutation" {
    const a = std.testing.allocator;
    const Probe = struct {
        calls: usize = 0,
        fn checkpoint(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return error.TestUnexpectedEffect;
        }
        fn ddl(raw: *anyopaque, _: catalog.DdlAllocators, _: catalog.Ddl) !catalog.DdlOutcome {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return error.TestUnexpectedEffect;
        }
    };
    var probe: Probe = .{};
    const backend: catalog.Backend = .{ .ptr = &probe, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Probe.checkpoint, .ddl = Probe.ddl } };
    var compiled = try @import("compiler.zig").compile(a, "CREATE TRIGGER a_skip BEFORE UPDATE OF n ON children FOR EACH ROW WHEN(NEW.n<0) EXECUTE FUNCTION skip_change()", .{});
    defer compiled.deinit();
    // A stale/private producer cannot leave a naked alter_schema shape and
    // discover its missing command classification after a native commit.
    compiled.statement.catalog_ddl.trigger = null;
    try std.testing.expectError(error.InvalidSqlSyntax, execute(.{ .result = a, .scratch = a }, backend, compiled.statement));
    try std.testing.expectEqual(@as(usize, 0), probe.calls);
}

test "SQL extension response classification precedes every backend effect" {
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, tag: []const u8 }{
        .{ .sql = "CREATE EXTENSION postgis VERSION '3.4.0'", .tag = "CREATE EXTENSION" },
        .{ .sql = "ALTER EXTENSION postgis UPDATE TO '3.5.0'", .tag = "ALTER EXTENSION" },
        .{ .sql = "ALTER EXTENSION postgis UPDATE", .tag = "ALTER EXTENSION" },
        .{ .sql = "DROP EXTENSION IF EXISTS postgis CASCADE", .tag = "DROP EXTENSION" },
        .{ .sql = "COMMENT ON EXTENSION vector IS 'search'", .tag = "COMMENT" },
    }) |example| {
        var compiled = try @import("compiler.zig").compile(a, example.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqualStrings(example.tag, try commandTag(compiled.statement));
    }
}

test "SQL CREATE TABLE contextual range defaults retain temporal constraint domains" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var compiled = try @import("compiler.zig").compile(a, "CREATE TABLE prices(id UUID PRIMARY KEY,sku TEXT NOT NULL,valid_from NUMERIC NOT NULL,valid_to NUMERIC NOT NULL,price NUMERIC,valid_time NUMRANGE NOT NULL DEFAULT '[5,15)',CONSTRAINT prices_sku_time_key UNIQUE(sku,valid_time WITHOUT OVERLAPS))", .{});
    defer compiled.deinit();
    const encoded = try createSchemaAlloc(a, compiled.statement.create_table);
    const schema = try std.json.parseFromSliceLeaky(std.json.Value, a, encoded, .{});
    const defaults = schema.object.get("column_defaults").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), defaults.len);
    const expression = defaults[0].object.get("expression").?;
    try std.testing.expectEqualStrings("numrange", expression.object.get("type").?.string);
    try std.testing.expectEqualStrings("[5,15)", expression.object.get("value").?.string);
}

test "SQL logical replication classifies every original DDL before dispatch" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    const tags = [_][]const u8{
        "CREATE PUBLICATION",  "CREATE PUBLICATION",  "ALTER PUBLICATION",
        "DROP PUBLICATION",    "DROP PUBLICATION",    "CREATE SUBSCRIPTION",
        "CREATE SUBSCRIPTION", "CREATE SUBSCRIPTION", "ALTER SUBSCRIPTION",
        "ALTER SUBSCRIPTION",  "DROP SUBSCRIPTION",   "DROP SUBSCRIPTION",
    };
    const ids = [_][]const u8{
        "sql-0114", "sql-0115", "sql-0116", "sql-0117", "sql-0118", "sql-0119",
        "sql-0120", "sql-0121", "sql-0122", "sql-0123", "sql-0124", "sql-0125",
    };
    for (tags, ids) |tag, id| {
        var compiled = try @import("compiler.zig").compile(a, (try corpus.get(id)).sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqualStrings(tag, try commandTag(compiled.statement));
        var malformed = compiled.statement;
        malformed.catalog_ddl.kind = .table;
        try std.testing.expectError(error.InvalidSqlSyntax, commandTag(malformed));
        malformed = compiled.statement;
        malformed.catalog_ddl.replication = null;
        try std.testing.expectError(error.InvalidSqlSyntax, commandTag(malformed));
    }
}
