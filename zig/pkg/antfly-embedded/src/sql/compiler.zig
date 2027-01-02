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

const std = @import("std");
test {
    _ = @import("relation_population.zig");
    _ = @import("routine_definition.zig");
    _ = @import("procedure.zig");
}
const sql_parser = @import("sql_parser");
const lexer = sql_parser.lexer;
const native_compile = @import("native_compile.zig");
pub const WorkControl = lexer.WorkControl;
pub const ast = @import("ast.zig");
pub const Diagnostic = @import("diagnostics.zig").Diagnostic;

pub const Limits = struct {
    max_bytes: usize = @import("resource_limits.zig").default_memory_bytes,
    max_tokens: usize = 16_384,
    max_nodes: usize = 8_192,
    max_depth: usize = 64,
    max_parameters: u32 = 1_024,
    max_insert_rows: usize = 1_000,
};

pub const PostgresInputProcedure = enum {
    array_in,
    boolin,
    int8in,
    int2in,
    int4in,
    textin,
    float4in,
    float8in,
    varcharin,
    timestamptz_in,
    numeric_in,
    uuid_in,
    jsonb_in,
    byteain,
    bpcharin,
    date_in,
    time_in,
    timetz_in,
    timestamp_in,
    interval_in,
    range_in,
    enum_in,
    domain_in,
};

/// Relation identities exposed by the PostgreSQL compatibility catalog.
pub const PostgresCatalogRelation = enum(u32) {
    pg_class = 1259,
    pg_description = 2609,
    pg_attribute = 1249,
    pg_index = 2610,
    pg_attrdef = 2604,
    pg_type = 1247,
    pg_namespace = 2615,
    pg_publication = 6104,
    pg_enum = 3501,
    pg_auth_members = 1261,
    pg_roles = 12000,
    pg_replication_slots = 12001,
};

pub const Error = std.mem.Allocator.Error || lexer.Interrupted || error{
    InvalidSqlSyntax,
    UnsupportedSqlShape,
    SqlPartitionUniqueKeyMissing,
    SqlLimitExceeded,
    InvalidSqlParameter,
    InvalidSqlNumber,
    DuplicateSqlColumn,
    DuplicateSqlAssignment,
    SqlInvalidUnicodeEscape,
    SqlInvalidTextEncoding,
    SqlInvalidParameterValue,
    SqlInvalidTextRepresentation,
    SqlNumericOutOfRange,
    SqlInvalidFunctionDefinition,
    SqlInvalidTableDefinition,
    SqlTriggerDeclaredArguments,
    SqlTriggerSqlLanguage,
    InvalidSqlTriggerDefinition,
};

test "compiler original table triggers preserve PostgreSQL statement level and replacement intent" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0751", "sql-0752", "sql-0753" }, 0..) |id, index| {
        var compiled = try compile(a, (try corpus.get(id)).sql, .{});
        defer compiled.deinit();
        const syntax = compiled.statement.catalog_ddl.trigger.?;
        try std.testing.expectEqualStrings("update_timestamp", syntax.name);
        try std.testing.expectEqualStrings("usage_records", syntax.table.table);
        if (index == 2) {
            try std.testing.expect(syntax.operation.drop.if_exists);
        } else {
            const create = syntax.operation.create;
            try std.testing.expectEqual(index == 1, create.replace);
            try std.testing.expectEqual(.before, create.timing);
            try std.testing.expectEqual(.statement, create.level);
            try std.testing.expect(create.events.update);
            try std.testing.expectEqualStrings("touch_updated_at", create.function.table);
            try std.testing.expectEqualStrings("updated_at_ns", create.arguments[0]);
        }
    }
}

test "compiler row triggers retain event selection predicate and literal arguments" {
    const a = std.testing.allocator;
    var compiled = try compile(a, "CREATE TRIGGER touch AFTER UPDATE OF value, status OR INSERT ON public.rows FOR EACH ROW WHEN (NEW.value > 0) EXECUTE FUNCTION helpers.audit('a''b', label, -42)", .{});
    defer compiled.deinit();
    const create = compiled.statement.catalog_ddl.trigger.?.operation.create;
    try std.testing.expectEqual(.row, create.level);
    try std.testing.expect(create.events.insert and create.events.update);
    try std.testing.expectEqualStrings("value", create.update_columns[0]);
    try std.testing.expectEqualStrings("status", create.update_columns[1]);
    try std.testing.expect(create.predicate != null);
    try std.testing.expectEqualStrings("helpers", create.function.namespace.?);
    try std.testing.expectEqualStrings("a'b", create.arguments[0]);
    try std.testing.expectEqualStrings("label", create.arguments[1]);
    try std.testing.expectEqualStrings("-42", create.arguments[2]);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TRIGGER touch BEFORE UPDATE OR UPDATE ON rows EXECUTE FUNCTION f()", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(a, "CREATE TRIGGER touch AFTER TRUNCATE ON rows FOR EACH ROW EXECUTE FUNCTION f()", .{}));
    try std.testing.expectError(error.DuplicateSqlColumn, compile(a, "CREATE TRIGGER touch BEFORE UPDATE OF x,x ON rows EXECUTE FUNCTION f()", .{}));
}

test "compiler table lifetimes preserve explicit ON COMMIT intent for creation and population" {
    const a = std.testing.allocator;
    for ([_]struct { clause: []const u8, action: ast.RelationPopulation.OnCommit }{
        .{ .clause = "PRESERVE ROWS", .action = .preserve_rows },
        .{ .clause = "DELETE ROWS", .action = .delete_rows },
        .{ .clause = "DROP", .action = .drop },
    }) |case| {
        const ordinary = try std.fmt.allocPrint(a, "CREATE TEMP TABLE rows (id bigint) ON COMMIT {s}", .{case.clause});
        defer a.free(ordinary);
        var compiled = try compile(a, ordinary, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(.temporary, compiled.statement.create_table.persistence);
        try std.testing.expectEqual(case.action, compiled.statement.create_table.on_commit.?);
        const population = try std.fmt.allocPrint(a, "CREATE TEMP TABLE rows ON COMMIT {s} AS SELECT 1 AS id", .{case.clause});
        defer a.free(population);
        var populated = try compile(a, population, .{});
        defer populated.deinit();
        const intent = populated.statement.catalog_ddl.population.?;
        try std.testing.expectEqual(.temporary, intent.persistence);
        try std.testing.expectEqual(case.action, intent.on_commit.?);
    }
    try std.testing.expectError(error.SqlInvalidTableDefinition, compile(a, "CREATE TABLE rows (id bigint) ON COMMIT DROP", .{}));
    try std.testing.expectError(error.SqlInvalidTableDefinition, compile(a, "CREATE UNLOGGED TABLE rows ON COMMIT DELETE ROWS AS SELECT 1 AS id", .{}));
}

test "compiler sequence originals preserve typed options and never bind ownership during parsing" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0311", "sql-0312", "sql-0313", "sql-0314", "sql-0315", "sql-0316", "sql-0317" }, 0..) |id, index| {
        const original = try corpus.get(id);
        var compiled = try compile(a, original.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(@as(u32, 0), compiled.parameter_count);
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.sequence, ddl.kind);
        try std.testing.expectEqualStrings("usage_records_id_seq", ddl.name.table);
        try std.testing.expectEqual(index == 2 or index == 4 or index == 6, ddl.conditional);
        if (index < 3) {
            try std.testing.expectEqual(.create, ddl.action);
            try std.testing.expectEqual(@as(?i64, 1), ddl.sequence_options.?.values.start);
        } else if (index < 5) try std.testing.expectEqual(.alter_sequence, ddl.action) else {
            try std.testing.expectEqual(.drop, ddl.action);
            try std.testing.expectEqual(index == 6, ddl.cascade);
            try std.testing.expectEqual(@as(usize, 1), ddl.sequence_targets.len);
            continue;
        }
        const options = ddl.sequence_options.?;
        try std.testing.expectEqual(.unchanged, options.values.owned_by);
        if (index == 1) {
            const owner = options.owned_by.column;
            try std.testing.expectEqualStrings("public", owner.table.namespace.?);
            try std.testing.expectEqualStrings("usage_records", owner.table.table);
            try std.testing.expectEqualStrings("id", owner.column);
            try std.testing.expectError(error.InvalidSequenceDefinition, options.bind(.{}));
            const bound = try options.bind(.{ .integer = .int64, .owner = .{ .table_id = 42, .column_id = 19 } });
            try std.testing.expectEqual(@as(u64, 19), bound.owned_by.column.column_id);
        } else if (index == 2) {
            try std.testing.expectEqual(@as(?i64, 32), options.cache);
            try std.testing.expectEqual(@as(?bool, false), options.values.cycle);
        } else if (index == 3) {
            try std.testing.expectEqual(@as(?i64, 1000), options.values.restart.?.value);
        } else if (index == 4) {
            try std.testing.expectEqualStrings("integer", options.data_type.?.table);
            try std.testing.expectEqual(.none, options.owned_by);
            try std.testing.expectEqual(.none, (try options.bind(.{ .integer = .int32 })).owned_by);
        }
    }
}

test "compiler sequence options preserve full width reset intent and qualified owned names" {
    const a = std.testing.allocator;
    var compiled = try compile(a, "CREATE SEQUENCE IF NOT EXISTS \"Tenant\".\"Counters\" AS int8 INCREMENT BY -9223372036854775808 MINVALUE -9223372036854775808 MAXVALUE 9223372036854775807 START WITH 100 RESTART WITH 7 CACHE 9223372036854775807 NO CYCLE OWNED BY \"default\".public.usage_records.id", .{});
    defer compiled.deinit();
    const ddl = compiled.statement.catalog_ddl;
    try std.testing.expectEqualStrings("Tenant", ddl.name.namespace.?);
    try std.testing.expectEqualStrings("Counters", ddl.name.table);
    const options = ddl.sequence_options.?;
    try std.testing.expectEqual(@as(?i64, std.math.minInt(i64)), options.values.increment);
    try std.testing.expectEqual(std.math.minInt(i64), options.values.minimum.value);
    try std.testing.expectEqual(std.math.maxInt(i64), options.values.maximum.value);
    try std.testing.expectEqual(@as(?i64, std.math.maxInt(i64)), options.cache);
    try std.testing.expectEqualStrings("default", options.owned_by.column.table.database.?);
    const sequence = @import("../system_catalog/sequences.zig");
    const record = try sequence.Record.create(try options.bind(.{ .integer = .int64, .owner = .{ .table_id = 9, .column_id = 77 } }));
    try std.testing.expectEqual(@as(i64, 100), record.definition.start);
    try std.testing.expectEqual(@as(i64, 7), record.state.last_value);
    try std.testing.expect(!record.state.is_called);
    var reset = try compile(a, "ALTER SEQUENCE public.counter RESTART NO MINVALUE NO MAXVALUE", .{});
    defer reset.deinit();
    try std.testing.expectEqual(@as(?i64, null), reset.statement.catalog_ddl.sequence_options.?.values.restart.?.value);
    try std.testing.expectEqual(.default, reset.statement.catalog_ddl.sequence_options.?.values.minimum);
    var drop = try compile(a, "DROP SEQUENCE IF EXISTS one, public.two, db.tenant.three CASCADE", .{});
    defer drop.deinit();
    try std.testing.expectEqual(@as(usize, 3), drop.statement.catalog_ddl.sequence_targets.len);
    try std.testing.expectEqualStrings("db", drop.statement.catalog_ddl.sequence_targets[2].database.?);
    var rename = try compile(a, "ALTER SEQUENCE IF EXISTS public.one RENAME TO two", .{});
    defer rename.deinit();
    try std.testing.expectEqual(.rename, rename.statement.catalog_ddl.action);
    try std.testing.expectEqualStrings("two", rename.statement.catalog_ddl.new_name.?);
}

test "compiler sequence options reject duplicates malformed integers and ambiguous ownership" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "CREATE SEQUENCE s START 1 START 2",        "CREATE SEQUENCE s CACHE 2 CACHE 3",
        "CREATE SEQUENCE s CYCLE NO CYCLE",         "CREATE SEQUENCE s NO MINVALUE MINVALUE 1",
        "CREATE SEQUENCE s MAXVALUE 9 NO MAXVALUE", "CREATE SEQUENCE s INCREMENT 1 INCREMENT 2",
        "CREATE SEQUENCE s AS bigint AS integer",   "CREATE SEQUENCE s OWNED BY NONE OWNED BY t.id",
        "CREATE SEQUENCE s RESTART 7 RESTART",      "CREATE SEQUENCE s OWNED BY t",
        "CREATE SEQUENCE s OWNED BY a.b.c.d.e",     "CREATE SEQUENCE s CACHE $1",
        "CREATE SEQUENCE s RESTART WITH",           "ALTER SEQUENCE s",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, sql, .{}));
    for ([_][]const u8{ "CREATE SEQUENCE s INCREMENT 1.0", "CREATE SEQUENCE s INCREMENT 1e0" }) |sql|
        try std.testing.expectError(error.SqlInvalidTextRepresentation, compile(a, sql, .{}));
    for ([_][]const u8{ "CREATE SEQUENCE s START 9223372036854775808", "CREATE SEQUENCE s START -9223372036854775809" }) |sql|
        try std.testing.expectError(error.SqlNumericOutOfRange, compile(a, sql, .{}));
}

test "compiler sequence binding retains catalog resolution and late value validation" {
    const a = std.testing.allocator;
    var compiled = try compile(a, "ALTER SEQUENCE missing AS tenant.integer CACHE -1", .{});
    defer compiled.deinit();
    const options = compiled.statement.catalog_ddl.sequence_options.?;
    try std.testing.expectEqualStrings("tenant", options.data_type.?.namespace.?);
    try std.testing.expectEqualStrings("integer", options.data_type.?.table);
    try std.testing.expectEqual(@as(?i64, -1), options.cache);
    try std.testing.expectError(error.InvalidSequenceDefinition, options.bind(.{ .integer = .int32 }));
    var declaration = try compile(a, "CREATE SEQUENCE counter AS pg_catalog.int4 OWNED BY tenant.records.id", .{});
    defer declaration.deinit();
    var intent = declaration.statement.catalog_ddl.sequence_options.?;
    try std.testing.expectEqualStrings("pg_catalog", intent.data_type.?.namespace.?);
    try std.testing.expectError(error.InvalidSequenceDefinition, intent.bind(.{}));
    try std.testing.expectError(error.InvalidSequenceDefinition, intent.bind(.{ .owner = .{ .table_id = 8, .column_id = 3 } }));
    try std.testing.expectError(error.InvalidSequenceDefinition, intent.bind(.{ .integer = .int32, .owner = .{ .table_id = 0, .column_id = 3 } }));
    const resolved = try intent.bind(.{ .integer = .int32, .owner = .{ .table_id = 8, .column_id = 3 } });
    try std.testing.expectEqual(@as(?@import("../system_catalog/sequences.zig").Integer, .int32), resolved.integer);
    intent.values.owned_by = .none;
    try std.testing.expectError(error.InvalidSequenceDefinition, intent.bind(.{ .integer = .int32, .owner = .{ .table_id = 8, .column_id = 3 } }));
}

test "compiler sequence type intent distinguishes quoted names from grammar aliases" {
    for ([_]struct { sql: []const u8, quoted: bool }{
        .{ .sql = "CREATE SEQUENCE counter AS INTEGER", .quoted = false },
        .{ .sql = "CREATE SEQUENCE counter AS \"integer\"", .quoted = true },
    }) |example| {
        var compiled = try compile(std.testing.allocator, example.sql, .{});
        defer compiled.deinit();
        const intent = compiled.statement.catalog_ddl.sequence_options.?;
        try std.testing.expectEqualStrings("integer", intent.data_type.?.table);
        try std.testing.expectEqual(example.quoted, intent.data_type_quoted);
    }
    const invalid: ast.SequenceOptions = .{ .data_type_quoted = true };
    try std.testing.expectError(error.InvalidSequenceDefinition, invalid.bind(.{}));
}

test "compiler sequence intent owns names and releases every failed allocation" {
    const Harness = struct {
        fn run(a: std.mem.Allocator) !void {
            var buffer: [256]u8 = undefined;
            const sql = try std.fmt.bufPrint(&buffer, "CREATE SEQUENCE tenant.\"Counter\" AS pg_catalog.int8 CACHE 32 OWNED BY tenant.\"Orders\".\"Id\"", .{});
            var compiled = try compile(a, sql, .{});
            defer compiled.deinit();
            @memset(sql, 'x');
            const ddl = compiled.statement.catalog_ddl;
            try std.testing.expectEqualStrings("Counter", ddl.name.table);
            try std.testing.expectEqualStrings("pg_catalog", ddl.sequence_options.?.data_type.?.namespace.?);
            try std.testing.expectEqualStrings("Orders", ddl.sequence_options.?.owned_by.column.table.table);
            try std.testing.expectEqualStrings("Id", ddl.sequence_options.?.owned_by.column.column);
            var drop = try compile(a, "DROP SEQUENCE one, tenant.two, db.tenant.three RESTRICT", .{});
            defer drop.deinit();
            try std.testing.expectEqual(@as(usize, 3), drop.statement.catalog_ddl.sequence_targets.len);
        }
    };
    try Harness.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "SQL document table option grammar preserves quoted names and rejects lossy mixtures" {
    const a = std.testing.allocator;
    var compiled = try compile(a,
        \\CREATE TABLE public.docs () WITH (antfly.default_type='Doc', antfly.storage_mode='document')
        \\DOCUMENT SCHEMA "Doc" AS JSON '{"type":"object","properties":{"title":{"type":"text"}}}'
    , .{});
    defer compiled.deinit();
    try std.testing.expectEqualStrings("public", compiled.statement.create_table.table.namespace.?);
    try std.testing.expectEqualStrings("Doc", compiled.statement.create_table.document.?.schemas[0].name);
    const cases = .{
        .{ error.InvalidSqlSyntax, "CREATE TABLE docs(id text,)" },
        .{ error.InvalidSqlSyntax, "CREATE TABLE docs () DOCUMENT SCHEMA doc AS JSON '{}'" },
        .{ error.InvalidSqlSyntax, "CREATE TABLE docs () WITH (antfly.default_type='doc')" },
        .{ error.InvalidSqlSyntax, "CREATE TABLE docs () WITH (antfly.storage_mode='document',antfly.enforce_types='true')" },
        .{ error.UnsupportedSqlShape, "CREATE TABLE docs(id text) WITH (antfly.storage_mode='document')" },
        .{ error.UnsupportedSqlShape, "CREATE TABLE docs () WITH (antfly.storage_mode='relational')" },
        .{ error.UnsupportedSqlShape, "CREATE TABLE docs () WITH (antfly.unknown='document')" },
        .{ error.SqlInvalidParameterValue, "CREATE TABLE docs () WITH (antfly.storage_mode='document',antfly.storage_mode='document')" },
        .{ error.SqlInvalidParameterValue, "CREATE TABLE docs () WITH (antfly.storage_mode='document',antfly.default_type='missing')" },
        .{ error.SqlInvalidParameterValue, "CREATE TABLE docs () WITH (antfly.storage_mode='document') DOCUMENT SCHEMA doc AS JSON '{}' DOCUMENT SCHEMA doc AS JSON '{}'" },
        .{ error.SqlInvalidParameterValue, "CREATE TABLE docs () WITH (antfly.storage_mode='document') DOCUMENT SCHEMA doc AS JSON '{}'" },
        .{ error.UnsupportedSqlShape, "CREATE TABLE docs () WITH (antfly.storage_mode='document',antfly.default_type='doc') DOCUMENT SCHEMA doc AS JSON '{}' DOCUMENT SCHEMA invoice AS JSON '{}'" },
    };
    inline for (cases) |case| try std.testing.expectError(case[0], compile(a, case[1], .{}));
}

test "SQL routine declaration admission consumes grammar before missing-body diagnostics" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql",
        "CREATE OR REPLACE FUNCTION f() RETURNS trigger LANGUAGE plpgsql EXTERNAL SECURITY DEFINER SET search_path TO public",
        "CREATE PROCEDURE p() LANGUAGE plpgsql",
    }) |sql| try std.testing.expectError(error.SqlInvalidFunctionDefinition, compile(a, sql, .{}));
    for ([_][]const u8{
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql TRANSFORM FOR TYPE jsonb, public.hstore",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql SECURITY",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql; SELECT 1",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql STABLE VOLATILE",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, sql, .{}));
    // A valid body is not an activated routine. Unknown languages/signatures
    // and SUPPORT names require authoritative catalog resolution, not guesses.
    for ([_][]const u8{
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE unknown_language",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(a, sql, .{}));
}

/// Immutable and schema independent: safely share a compiled statement between
/// readers, binding each execution against its own catalog snapshot and values.
/// Move-only owner; every string, literal, and node lives in this one arena.
pub const Compiled = struct {
    arena: std.heap.ArenaAllocator,
    statement: ast.Statement,
    parameter_count: u32,
    /// The statement binds settings or identity from the authorized SQL scope.
    uses_current_setting: bool = false,
    uses_current_schemas: bool = false,
    uses_pg_column_info: bool = false,
    uses_namespace_usage: bool = false,
    uses_snapshot_lsn: bool = false,
    uses_transaction_xid: bool = false,
    uses_sequences: bool = false,
    uses_advisory: bool = false,
    uses_row_locks: bool = false,

    pub fn requiresWriteAdmission(self: Compiled) bool {
        if (self.statement == .explain and !self.statement.explain.analyze) return false;
        return self.uses_row_locks or self.statement.requiresWriteAdmission();
    }

    pub fn deinit(self: *Compiled) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub fn compile(allocator: std.mem.Allocator, sql: []const u8, limits: Limits) Error!Compiled {
    var diagnostic: Diagnostic = .{};
    return compileDiagnostic(allocator, sql, limits, &diagnostic);
}

pub const CompiledScalar = struct {
    arena: std.heap.ArenaAllocator,
    expression: *const ast.Scalar,
    parameter_count: u32,

    pub fn deinit(self: *CompiledScalar) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

/// Operator commands are outside transaction/session SQL. Reuse the SQL
/// lexer and literal parser, including quoted strings and single-statement
/// validation, without sending administrative state into the plan cache.
pub const TenantPlacement = struct {
    tenant: ast.Value,
    migration: ?[]const u8 = null,
    placement_root: ?u64 = null,
    lookup_key: bool = false,
    mappings: bool = false,
    physical_id: ?u64 = null,
    retention_seconds: ?u64 = null,
    writer_check: bool = false,
    maintenance_stats: bool = false,
    worker: ?[]const u8 = null,
    mode: ?[]const u8 = null,
    expected: ?u64 = null,

    pub fn mappingLifecycle(self: TenantPlacement) bool {
        return self.mappings or self.retention_seconds != null or
            (self.migration != null and std.mem.eql(u8, self.mode orelse "", "collect"));
    }
};

fn tenantNumber(p: *Parser) Error!u64 {
    if (!p.peek(.number)) return error.InvalidSqlSyntax;
    const digits = p.tokens[p.pos].text;
    for (digits) |d| if (!std.ascii.isDigit(d)) return error.InvalidSqlSyntax;
    p.pos += 1;
    return std.fmt.parseInt(u64, digits, 10) catch return error.InvalidSqlSyntax;
}

pub fn tenantPlacement(a: std.mem.Allocator, sql: []const u8) Error!?TenantPlacement {
    if (comptime native_compile.enabled) {
        var diagnostic: Diagnostic = .{};
        return native_compile.invoke(?TenantPlacement, a, sql, .{}, &diagnostic, null);
    }
    var words = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const first = words.next() orelse return null;
    const alter = std.ascii.eqlIgnoreCase(first, "ALTER");
    if ((!alter and !std.ascii.eqlIgnoreCase(first, "SHOW")) or !std.ascii.eqlIgnoreCase(words.next() orelse return null, "TENANT")) return null;
    if (sql.len > 4096) return error.SqlLimitExceeded;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const lexed = lexer.tokenizeBoundedDiagnosticControlledAlloc(scratch.allocator(), sql, 20, null) catch return error.InvalidSqlSyntax;
    const tokens = switch (lexed) {
        .tokens => |list| list.items,
        .diagnostic => return error.InvalidSqlSyntax,
    };
    var diagnostic: Diagnostic = .{};
    var p: Parser = .{ .alloc = a, .source = sql, .tokens = tokens, .limits = .{ .max_parameters = 2 }, .diagnostic = &diagnostic, .control = null };
    if (!p.ddlWord(first) or !p.ddlWord("TENANT")) return null;
    if (!alter and p.ddlWord("MAINTENANCE")) {
        _ = p.take(.semicolon);
        if (p.pos != tokens.len) return error.InvalidSqlSyntax;
        return .{ .tenant = .null, .maintenance_stats = true };
    }
    if (!alter and p.ddlWord("WRITER")) {
        if (!p.ddlWord("ON")) return error.InvalidSqlSyntax;
        const table = try p.identifier();
        _ = p.take(.semicolon);
        if (p.pos != tokens.len) return error.InvalidSqlSyntax;
        return .{ .tenant = .null, .migration = table, .writer_check = true };
    }
    if (!p.peek(.string) and !p.peek(.placeholder)) return null;
    var result: TenantPlacement = .{ .tenant = try p.value() };
    if (result.tenant == .parameter and result.tenant.parameter != 1) return error.InvalidSqlParameter;
    if (alter and !p.keyword(.set)) return error.InvalidSqlSyntax;
    if (p.ddlWord("MIGRATION")) {
        if (!p.ddlWord("ON")) return error.InvalidSqlSyntax;
        result.migration = try p.identifier();
        if (!alter and (p.ddlWord("KEY") or blk: {
            result.mappings = p.ddlWord("MAPPINGS");
            break :blk result.mappings;
        })) {
            if (result.tenant != .parameter or !p.peek(.placeholder) or (try p.value()).parameter != 2) return error.InvalidSqlSyntax;
            result.lookup_key = !result.mappings;
        }
    } else {
        if (!p.ddlWord("PLACEMENT")) return error.InvalidSqlSyntax;
        if (!alter and p.ddlWord("AT")) {
            result.placement_root = try tenantNumber(&p);
            if (result.placement_root.? == 0) return error.InvalidSqlSyntax;
        }
    }
    if (alter) {
        try p.expect(.eq);
        if (!p.peek(.string)) return error.InvalidSqlSyntax;
        result.mode = (try p.value()).string;
        if (result.migration != null and p.ddlWord("USING")) {
            if (!p.peek(.string)) return error.InvalidSqlSyntax;
            result.worker = (try p.value()).string;
        }
    }
    const ack = alter and result.migration != null and std.mem.eql(u8, result.mode.?, "acknowledged");
    if (ack) {
        if (!p.ddlWord("RETAIN")) return error.InvalidSqlSyntax;
        result.retention_seconds = try tenantNumber(&p);
        if (result.retention_seconds.? == 0) return error.InvalidSqlSyntax;
    }
    const lifecycle = result.mappingLifecycle();
    if (lifecycle and result.worker != null) return error.InvalidSqlSyntax;
    if ((lifecycle or (alter and result.migration != null)) and p.ddlWord("AT")) {
        result.physical_id = try tenantNumber(&p);
        if (result.physical_id.? == 0) return error.InvalidSqlSyntax;
    } else if (lifecycle) {
        return error.InvalidSqlSyntax;
    }
    if ((alter or lifecycle) and p.ddlWord("IF")) {
        if (!p.ddlWord("GENERATION")) return error.InvalidSqlSyntax;
        result.expected = try tenantNumber(&p);
    } else if (result.physical_id != null) {
        return error.InvalidSqlSyntax;
    }
    _ = p.take(.semicolon);
    if (p.pos != tokens.len) return error.InvalidSqlSyntax;
    return result;
}

pub fn compileScalar(allocator: std.mem.Allocator, sql: []const u8, limits: Limits) Error!CompiledScalar {
    return compileScalarControlled(allocator, sql, limits, null);
}

/// Reserve a first block only on the native path, where growing an arena
/// calls out through the client allocator. Releasing its latest allocation
/// rewinds the arena cursor without discarding the block. Do this before
/// creating any persistent syntax and never retain scratch or token storage.
fn reserveSyntax(arena: *std.heap.ArenaAllocator, tokens: []const lexer.Token, scalar: bool) Error!void {
    const root = @import("root");
    if (comptime !@hasDecl(root, "reserve_sql_syntax") or !root.reserve_sql_syntax) return;
    if (tokens.len < 3 or (!scalar and !tokens[0].isKeyword(.select))) return;
    const bytes: usize = if (tokens.len > 12) 2048 else 768;
    const allocator = arena.allocator();
    const block = allocator.rawAlloc(bytes, .@"8", @returnAddress()) orelse return error.OutOfMemory;
    allocator.rawFree(block[0..bytes], .@"8", @returnAddress());
}

pub fn compileScalarControlled(allocator: std.mem.Allocator, sql: []const u8, limits: Limits, control: ?WorkControl) Error!CompiledScalar {
    if (comptime native_compile.enabled) {
        var diagnostic: Diagnostic = .{};
        return native_compile.invoke(CompiledScalar, allocator, sql, limits, &diagnostic, control);
    }
    if (sql.len > limits.max_bytes) return error.SqlLimitExceeded;
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    var inline_tokens: [32]lexer.Token = undefined;
    var scratch = std.heap.ArenaAllocator.init(allocator);
    defer scratch.deinit();
    const lexed = lexer.tokenizeScratch(&scratch, &inline_tokens, sql, limits.max_tokens, control) catch |err| switch (err) {
        error.Canceled, error.QueryCanceled => |e| return e,
        error.OutOfMemory => return error.OutOfMemory,
        error.SqlTokenLimitExceeded => return error.SqlLimitExceeded,
        else => return error.InvalidSqlSyntax,
    };
    const tokens = switch (lexed) {
        .tokens => |value| value,
        .diagnostic => |failure| return lexicalError(failure.kind),
    };
    var diagnostic: Diagnostic = .{};
    try reserveSyntax(&arena, tokens, true);
    var parser: Parser = .{ .alloc = arena.allocator(), .tokens = tokens, .source = sql, .limits = limits, .diagnostic = &diagnostic, .control = control };
    const expression = try parser.scalar(0, 0);
    if (parser.pos != tokens.len) return error.InvalidSqlSyntax;
    try parser.checkScalarDepth(expression, 0);
    if (control) |c| try c.checkpoint(c.ptr);
    return .{ .arena = arena, .expression = expression, .parameter_count = parser.parameter_count };
}

pub fn compileDiagnostic(allocator: std.mem.Allocator, sql: []const u8, limits: Limits, diagnostic: *Diagnostic) Error!Compiled {
    return compileDiagnosticControlled(allocator, sql, limits, diagnostic, null);
}

pub fn compileDiagnosticControlled(allocator: std.mem.Allocator, sql: []const u8, limits: Limits, diagnostic: *Diagnostic, control: ?WorkControl) Error!Compiled {
    if (comptime native_compile.enabled) return native_compile.invoke(Compiled, allocator, sql, limits, diagnostic, control);
    diagnostic.* = .{};
    if (sql.len > limits.max_bytes) {
        diagnostic.message = "SQL statement byte budget exceeded";
        return error.SqlLimitExceeded;
    }
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    const alloc = arena.allocator();
    // Token buffers and decoded lexer strings are preparation scratch. Cached
    // plans retain only semantic data, not comments/source text/token capacity.
    var inline_tokens: [32]lexer.Token = undefined;
    var scratch = std.heap.ArenaAllocator.init(allocator);
    defer scratch.deinit();
    const result = lexer.tokenizeScratch(&scratch, &inline_tokens, sql, limits.max_tokens, control) catch |err| switch (err) {
        error.QueryCanceled, error.Canceled => |e| return e,
        error.OutOfMemory => return error.OutOfMemory,
        error.SqlTokenLimitExceeded => {
            diagnostic.message = "SQL token budget exceeded";
            return error.SqlLimitExceeded;
        },
        else => return error.InvalidSqlSyntax,
    };
    const tokens = switch (result) {
        .tokens => |tokens| tokens,
        .diagnostic => |failure| {
            diagnostic.* = .{ .start = failure.source_start, .end = failure.source_end, .message = failure.message() };
            return lexicalError(failure.kind);
        },
    };
    if (tokens.len > limits.max_tokens) return error.SqlLimitExceeded;
    try reserveSyntax(&arena, tokens, false);
    var parser: Parser = .{ .alloc = alloc, .tokens = tokens, .source = sql, .limits = limits, .diagnostic = diagnostic, .control = control };
    const statement = parser.statement() catch |err| {
        // An unsupported table producer must not hide a definite grammar
        // error later in its arguments. Keep this bounded, allocation-free
        // validation off the supported-query hot path. Quoted names and
        // string contents are never reinterpreted as reserved identifiers.
        if (err == error.UnsupportedSqlShape) {
            try parser.validateReservedNamedArguments();
            try parser.validateUnsupportedDdlGrammar();
        }
        return err;
    };
    _ = parser.take(.semicolon);
    const tail_statement = if (statement == .explain) statement.explain.statement.* else statement;
    if (parser.pos != tokens.len) {
        try parser.validateReservedNamedArguments();
        try parser.validateUnsupportedDdlGrammar();
        return parser.fail(switch (tail_statement) {
            // PostgreSQL row locks belong to a SELECT producer, not to the
            // mutation itself. Likewise UPDATE/DELETE do not accept ORDER/LIMIT.
            // Never execute a valid mutation prefix while discarding its suffix.
            .lock_table, .notification => error.InvalidSqlSyntax,
            .update, .delete => if (tokens[parser.pos].isKeyword(.@"for") or
                tokens[parser.pos].isKeyword(.order) or tokens[parser.pos].isKeyword(.limit) or
                tokens[parser.pos].isKeyword(.offset) or tokens[parser.pos].isKeyword(.fetch))
                error.InvalidSqlSyntax
            else
                error.UnsupportedSqlShape,
            else => error.UnsupportedSqlShape,
        }, "unexpected trailing SQL; only one supported statement is allowed");
    }
    return .{ .arena = arena, .statement = statement, .parameter_count = parser.parameter_count, .uses_current_setting = parser.uses_current_setting, .uses_sequences = parser.uses_sequences, .uses_advisory = parser.uses_advisory, .uses_row_locks = parser.uses_row_locks, .uses_current_schemas = parser.uses_current_schemas, .uses_pg_column_info = parser.uses_pg_column_info, .uses_namespace_usage = parser.uses_namespace_usage, .uses_snapshot_lsn = parser.uses_snapshot_lsn, .uses_transaction_xid = parser.uses_transaction_xid };
}

fn lexicalError(kind: lexer.LexErrorKind) Error {
    return switch (kind) {
        .invalid_escape_sequence => error.SqlInvalidUnicodeEscape,
        .invalid_string_encoding => error.SqlInvalidTextEncoding,
        else => error.InvalidSqlSyntax,
    };
}

test "SQL PostgreSQL nondecimal integer literals preserve exact signed values" {
    const queries = [_][]const u8{ "0x_6", "0o_6", "0b_110", "0x6e0", "0XFF_FF", "-0x_8000_0000_0000_0000", "1_000" };
    const expected = [_]i64{ 6, 6, 6, 1760, 65535, std.math.minInt(i64), 1000 };
    for (queries, expected) |sql, value_| {
        var compiled = try compileScalar(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(value_, compiled.expression.literal.integer);
    }
}

test "SQL transaction timestamp syntax retains labels quoted columns and unsupported warning boundaries" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "SELECT CURRENT_TIMESTAMP", "SELECT CURRENT_TIMESTAMP(6)", "SELECT CURRENT_TIMESTAMP(0x6)", "SELECT CURRENT_TIMESTAMP(0x_6)", "SELECT CURRENT_TIMESTAMP(0o6)", "SELECT CURRENT_TIMESTAMP(0b110)" }) |sql| {
        var compiled = try compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqualStrings("current_timestamp", compiled.statement.select.columns[0].alias.?);
        try std.testing.expectEqualStrings("$current_timestamp", compiled.statement.select.columns[0].expression.?.call.name);
    }
    var quoted = try compileScalar(a, "\"current_timestamp\"", .{});
    defer quoted.deinit();
    try std.testing.expectEqualStrings("current_timestamp", quoted.expression.column);
    for ([_][]const u8{ "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP(-1)", "CURRENT_TIMESTAMP(1.5)", "CURRENT_TIMESTAMP($1)", "CURRENT_TIMESTAMP(1 + 1)" }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compileScalar(a, sql, .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compileScalar(a, "CURRENT_TIMESTAMP(7)", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compileScalar(a, "CURRENT_TIMESTAMP(0xe)", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compileScalar(a, "\"$current_timestamp\"(6)", .{}));
}

test "SQL escape string diagnostics retain PostgreSQL SQLSTATEs" {
    const a = std.testing.allocator;
    try std.testing.expectError(error.SqlInvalidUnicodeEscape, compileScalar(a, "E'\\u12'", .{}));
    try std.testing.expectError(error.SqlInvalidTextEncoding, compileScalar(a, "E'\\xFF'", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compileScalar(a, "E'\\u0000'", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compileScalar(a, "E'a' 'b'", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compileScalar(a, "E'a'\nE'b'", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compileScalar(a, "E'a'\n/* comment */'b'", .{}));
    var diagnostic: Diagnostic = .{};
    try std.testing.expectError(error.SqlInvalidUnicodeEscape, compileDiagnostic(a, "SELECT E'\\u12'", .{}, &diagnostic));
    try std.testing.expect(diagnostic.start >= 7);
    try std.testing.expect(diagnostic.end <= 14);
}

test "setting authority capture follows parsed calls, not SQL text" {
    var literal = try compile(std.testing.allocator, "SELECT 'current_setting(' AS note /* current_setting('app.tenant') */", .{});
    defer literal.deinit();
    try std.testing.expect(!literal.uses_current_setting);
    var call = try compile(std.testing.allocator, "SELECT current_setting('app.tenant')", .{});
    defer call.deinit();
    try std.testing.expect(call.uses_current_setting);
}

test "SQL MERGE compiles ordered matched and unmatched mutation arms" {
    // sql-0579, sql-0581, sql-0583, sql-0589: syntax/AST coverage only;
    // these cases remain unresolved until native atomic execution is wired.
    const sql = "MERGE INTO usage_records AS target USING source_records AS source ON target.id = source.id " ++
        "WHEN MATCHED AND target.status = 'locked' THEN DO NOTHING " ++
        "WHEN MATCHED AND lower(source.status) != lower(target.status) THEN UPDATE SET status = lower(source.status) " ++
        "WHEN MATCHED AND source.status = 'deleted' THEN DELETE " ++
        "WHEN NOT MATCHED AND source.status = 'ready' THEN INSERT (id, status) VALUES (source.id, source.status) " ++
        "WHEN NOT MATCHED THEN DO NOTHING RETURNING target.id, target.status";
    var compiled = try compile(std.testing.allocator, sql, .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement == .merge);
    const merge_statement = compiled.statement.merge;
    try std.testing.expectEqualStrings("usage_records", merge_statement.table.table);
    try std.testing.expectEqualStrings("target", merge_statement.alias.?);
    try std.testing.expect(merge_statement.source.* == .table);
    try std.testing.expectEqualStrings("source", merge_statement.source.table.alias.?);
    try std.testing.expectEqual(@as(usize, 5), merge_statement.arms.len);
    try std.testing.expect(merge_statement.arms[0].matched and merge_statement.arms[0].action == .nothing);
    try std.testing.expectEqualStrings("status", merge_statement.arms[1].action.update[0].field);
    try std.testing.expect(merge_statement.arms[2].action == .delete);
    try std.testing.expect(!merge_statement.arms[3].matched);
    try std.testing.expectEqual(@as(usize, 2), merge_statement.arms[3].action.insert.columns.len);
    try std.testing.expect(merge_statement.arms[4].action == .nothing);
    try std.testing.expectEqual(@as(usize, 2), merge_statement.returning.?.len);
}

test "SQL MERGE keeps matched available as a relation alias outside WHEN arms" {
    const a = std.testing.allocator;
    var derived = try compile(a, "SELECT count(*) FROM (SELECT payload FROM records INTERSECT ALL SELECT tag FROM labels) matched", .{});
    defer derived.deinit();
    try std.testing.expectEqualStrings("matched", derived.statement.select.source.?.derived.alias);

    var merge = try compile(a, "MERGE INTO records matched USING labels l ON matched.id = l.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN DO NOTHING", .{});
    defer merge.deinit();
    try std.testing.expectEqualStrings("matched", merge.statement.merge.alias.?);
    try std.testing.expect(merge.statement.merge.arms[0].matched);
    try std.testing.expect(!merge.statement.merge.arms[1].matched);
}

test "SQL MERGE rejects invalid arm/action and insert shapes before execution" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        "MERGE INTO t USING s ON t.id = s.id",
        "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN DELETE",
        "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN INSERT (id) VALUES (s.id)",
        "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET id = s.id, id = 3",
        "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id)",
        "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id, s.id)",
    }) |sql| {
        if (compile(alloc, sql, .{})) |result| {
            var compiled = result;
            compiled.deinit();
            return error.TestUnexpectedResult;
        } else |err| try std.testing.expect(err == error.InvalidSqlSyntax or err == error.DuplicateSqlColumn or err == error.DuplicateSqlAssignment or err == error.UnsupportedSqlShape);
    }
}

test "SQL MERGE preserves explicit DEFAULT cells for native preparation" {
    var compiled = try compile(std.testing.allocator, "MERGE INTO t USING s ON t.id=s.id WHEN MATCHED THEN UPDATE SET status=DEFAULT WHEN NOT MATCHED THEN INSERT (id,status) VALUES (s.id,DEFAULT)", .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement.merge.arms[0].action.update[0].use_default);
    try std.testing.expect(compiled.statement.merge.arms[1].action.insert.values[1] == null);
}

test "SQL MERGE follows PostgreSQL CTE recursion grammar and preserves derived sources" {
    // PostgreSQL forbids the outer WITH RECURSIVE clause on MERGE, even
    // when a particular seed would produce no recursive delta.
    const sql = "WITH RECURSIVE source_rows AS (SELECT id, status FROM usage_records " ++
        "UNION ALL SELECT child.id, child.status FROM usage_records AS child " ++
        "JOIN source_rows AS parent ON child.organization_id = parent.id) " ++
        "MERGE INTO usage_records USING source_rows ON usage_records.id = source_rows.id " ++
        "WHEN MATCHED THEN UPDATE SET status = source_rows.status";
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "WITH RECURSIVE source_rows AS (SELECT id FROM source) MERGE INTO target USING source_rows ON target.id=source_rows.id WHEN MATCHED THEN DELETE", .{}));
    var compiled = try compile(std.testing.allocator, "WITH source_rows AS (SELECT id,status FROM usage_records) MERGE INTO usage_records USING source_rows ON usage_records.id=source_rows.id WHEN MATCHED THEN UPDATE SET status=source_rows.status", .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement == .merge);
    try std.testing.expectEqual(@as(usize, 1), compiled.statement.merge.ctes.len);
    try std.testing.expect(!compiled.statement.merge.ctes[0].recursive);
    try std.testing.expect(compiled.statement.merge.source.* == .table);
    try std.testing.expectEqualStrings("source_rows", compiled.statement.merge.source.table.name.table);

    var derived = try compile(std.testing.allocator, "MERGE INTO t USING (SELECT id FROM s) AS source ON t.id = source.id WHEN MATCHED THEN DELETE", .{});
    defer derived.deinit();
    try std.testing.expect(derived.statement.merge.source.* == .derived);
    var inner = try compile(std.testing.allocator, "MERGE INTO target USING (WITH RECURSIVE walk AS (SELECT id FROM source UNION ALL SELECT child.id FROM source child JOIN walk parent ON child.parent_id=parent.id) SELECT id FROM walk) AS source ON target.id=source.id WHEN MATCHED THEN DELETE", .{});
    defer inner.deinit();
    try std.testing.expect(inner.statement.merge.source.derived.query.ctes[0].recursive);
}

test "SQL INSERT VALUES subquery source is flat at row budget" {
    const alloc = std.testing.allocator;
    var sql: std.ArrayList(u8) = .empty;
    defer sql.deinit(alloc);
    try sql.appendSlice(alloc, "INSERT INTO things (_id,n) VALUES ");
    for (0..1000) |index| {
        const row = try std.fmt.allocPrint(alloc, "{s}('r{d}',{s})", .{ if (index == 0) "" else ",", index, if (index == 0) "(SELECT 7)" else "1" });
        defer alloc.free(row);
        try sql.appendSlice(alloc, row);
    }
    var compiled = try compile(alloc, sql.items, .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement == .insert);
    const source = compiled.statement.insert.source orelse return error.TestUnexpectedResult;
    try std.testing.expect(source.generated_values);
    try std.testing.expect(source.set_operation == null);
    try std.testing.expectEqual(@as(usize, 1000), source.values_arms.len);
    for (source.values_arms) |arm| try std.testing.expectEqual(@as(usize, 2), arm.columns.len);
}

test "compiler treats TIMESTAMPTZ quoted literals as typed datetime casts" {
    var compiled = try compile(std.testing.allocator, "INSERT INTO usage_records (id, created_at_ns) VALUES ('u_typed_time', TIMESTAMPTZ '2025-01-01T01:30:00+01:30') RETURNING created_at_ns", .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement == .insert);
    const expression = compiled.statement.insert.expressions[0][1] orelse return error.TestUnexpectedResult;
    try std.testing.expect(expression.* == .cast);
    try std.testing.expectEqual(ast.ColumnType.datetime, expression.cast.type);
    try std.testing.expectEqualStrings("2025-01-01T01:30:00+01:30", expression.cast.operand.literal.string);
}

test "compiler resolves PostgreSQL catalog relation regclass literals" {
    var compiled = try compile(std.testing.allocator, "INSERT INTO identifiers (oid) VALUES ('PG_CLASS'::regclass), (CAST('pg_catalog.pg_description' AS pg_catalog.regclass)), (NULL::regclass)", .{});
    defer compiled.deinit();
    const values = compiled.statement.insert.rows;
    try std.testing.expectEqual(@as(i64, 1259), values[0][0].integer);
    try std.testing.expectEqual(@as(i64, 2609), values[1][0].integer);
    try std.testing.expectEqual(ast.ColumnType.integer, compiled.statement.insert.expressions[2][0].?.cast.type);
    try std.testing.expectError(error.SqlInvalidTextRepresentation, compile(std.testing.allocator, "SELECT 'public.pg_class'::regclass", .{}));
}

test "compiler resolves built-in input procedure regproc literals" {
    var compiled = try compile(std.testing.allocator, "INSERT INTO types (input) VALUES ('ARRAY_IN'::regproc), (CAST('pg_catalog.textin' AS pg_catalog.regproc)), (NULL::regproc)", .{});
    defer compiled.deinit();
    const values = compiled.statement.insert.rows;

    try std.testing.expectEqualStrings("array_in", values[0][0].string);
    try std.testing.expectEqualStrings("textin", values[1][0].string);
    try std.testing.expectEqual(ast.ColumnType.string, compiled.statement.insert.expressions[2][0].?.cast.type);
    try std.testing.expectError(error.SqlInvalidTextRepresentation, compile(std.testing.allocator, "SELECT 'missing'::regproc", .{}));
}

const Compiler = @This();
const Parser = if (native_compile.enabled) void else @import("antfly_sql_grammar").StatementParser(struct {
    pub const types = Compiler;
    pub const tokens = sql_parser;
    pub const sql_builtin_type = @import("../common/sql_builtin_type.zig");
    pub const column_sequences = @import("../system_catalog/column_sequences.zig");
    pub const domain_types = @import("../system_catalog/domain_types.zig");
    pub const logical_replication = @import("../system_catalog/logical_replication.zig");
    pub const named_types = @import("../system_catalog/named_types.zig");
    pub const privileges = @import("../system_catalog/privileges.zig");
    pub const sequences = @import("../system_catalog/sequences.zig");
    pub const table_partitions = @import("../system_catalog/table_partitions.zig");
    pub const advisory_effects = @import("advisory_effects.zig");
    pub const aggregate_binding = @import("aggregate_binding.zig");
    pub const arrays = @import("array/value.zig");
    pub const builtin_cast = @import("builtin_cast.zig");
    pub const cypher = @import("cypher");
    pub const graph_table = @import("graph_table.zig");
    pub const replication_ddl = @import("replication_ddl.zig");
    pub const subquery_lowering = @import("subquery_lowering.zig");
    pub const temporal = @import("temporal/value.zig");
    pub const trigger_definition = @import("trigger_definition.zig");
    pub const window_names = @import("window_names.zig");
});

test "compiler SQL COMMENT retains qualified table identity literal text and NULL removal" {
    // sql-0142: presentation is not an ALTER COLUMN or schema rewrite.
    for ([_]struct { sql: []const u8, text: ?[]const u8 }{
        .{ .sql = "COMMENT ON TABLE usage_records IS 'metered usage rows';", .text = "metered usage rows" },
        .{ .sql = "COMMENT ON TABLE appdb.public.usage_records IS 'a ''quoted'' Ω';", .text = "a 'quoted' Ω" },
        .{ .sql = "COMMENT ON TABLE usage_records IS NULL", .text = null },
        .{ .sql = "COMMENT ON TABLE usage_records IS ''", .text = "" },
    }, 0..) |case, index| {
        var compiled = try compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.table, ddl.kind);
        try std.testing.expectEqual(.comment, ddl.action);
        try std.testing.expectEqualStrings("usage_records", ddl.name.table);
        if (index == 1) {
            try std.testing.expectEqualStrings("appdb", ddl.name.database.?);
            try std.testing.expectEqualStrings("public", ddl.name.namespace.?);
        }
        if (case.text) |text| try std.testing.expectEqualStrings(text, ddl.comment_value.?) else try std.testing.expect(ddl.comment_value == null);
    }
    for ([_][]const u8{
        "COMMENT ON TABLE usage_records IS 42",
        "COMMENT ON TABLE usage_records IS $1",
        "COMMENT ON TABLE usage_records IS lower('x')",
        "COMMENT ON TABLE usage_records 'x'",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "COMMENT ON TABLE usage_records IS 'x'; SELECT 1", .{}));
}

test "compiler role defaults retain exact role database literal and RESET intent" {
    for ([_][]const u8{
        "ALTER ROLE app_writer SET app.tenant_id = 'acme'",
        "ALTER ROLE app_writer IN DATABASE appdb SET app.tenant_id = 'acme'",
        "ALTER ROLE app_writer RESET app.tenant_id",
        "ALTER ROLE app_writer SET statement_timeout = '1ms'",
        "ALTER ROLE app_writer IN DATABASE appdb SET statement_timeout = '1ms'",
        "ALTER ROLE app_writer RESET statement_timeout",
    }, 0..) |sql, index| {
        var compiled = try compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.role, ddl.kind);
        try std.testing.expectEqual(.setting_default, ddl.action);
        try std.testing.expectEqualStrings("app_writer", ddl.name.table);
        const setting = ddl.setting_default.?;
        try std.testing.expectEqualStrings(if (index < 3) "app.tenant_id" else "statement_timeout", setting.name);
        try std.testing.expectEqual(index == 1 or index == 4, setting.database != null);
        if (setting.database) |database| try std.testing.expectEqualStrings("appdb", database);
        try std.testing.expectEqual(index != 2 and index != 5, setting.value != null);
    }
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "ALTER ROLE app_writer SET app.tenant_id = current_setting('app.tenant_id')", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "ALTER ROLE app_writer SET app.tenant_id = $1", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "ALTER ROLE app_writer RESET app.tenant_id; SELECT 1", .{}));
}

test "compiler SET TRANSACTION preserves omitted characteristics" {
    var readonly = try compile(std.testing.allocator, "SET TRANSACTION READ ONLY", .{});
    defer readonly.deinit();
    try std.testing.expect(readonly.statement.set_transaction.isolation == null);
    try std.testing.expectEqual(@import("session.zig").ReadMode.read_only, readonly.statement.set_transaction.mode.?);
    var original = try compile(std.testing.allocator, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY, NOT DEFERRABLE", .{});
    defer original.deinit();
    try std.testing.expectEqual(@import("session.zig").Isolation.repeatable_read, original.statement.set_transaction.isolation.?);
    try std.testing.expectEqual(false, original.statement.set_transaction.deferrable.?);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "SET TRANSACTION", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "SET TRANSACTION READ ONLY READ WRITE", .{}));
}

test "compiler transaction DEFERRABLE only claims implemented snapshot semantics" {
    for ([_][]const u8{ "BEGIN READ WRITE DEFERRABLE", "BEGIN DEFERRABLE READ WRITE", "BEGIN NOT DEFERRABLE" }) |sql| {
        var parsed = try compile(std.testing.allocator, sql, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@import("session.zig").ReadMode.read_write, parsed.statement.begin.mode);
        try std.testing.expectEqual(parsed.statement.begin.deferrable orelse false, parsed.statement.begin.options().deferrable);
    }
    var ignored = try compile(std.testing.allocator, "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY DEFERRABLE", .{});
    defer ignored.deinit();
    try std.testing.expectEqual(@import("session.zig").Isolation.read_committed, ignored.statement.begin.isolation);
    try std.testing.expectEqual(@import("session.zig").ReadMode.read_only, ignored.statement.begin.mode);
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE", .{}));
}

test "compiler deferred uniqueness and constraint timing are explicit" {
    var declaration = try compile(std.testing.allocator, "ALTER TABLE rows ADD CONSTRAINT u UNIQUE (id) DEFERRABLE INITIALLY DEFERRED", .{});
    defer declaration.deinit();
    try std.testing.expect(declaration.statement.catalog_ddl.schema_change.?.add_unique.deferrable);
    try std.testing.expectEqualStrings("deferred", declaration.statement.catalog_ddl.schema_change.?.add_unique.timing);
    var immediate = try compile(std.testing.allocator, "ALTER TABLE rows ADD CONSTRAINT u UNIQUE (id) NOT DEFERRABLE", .{});
    defer immediate.deinit();
    try std.testing.expect(!immediate.statement.catalog_ddl.schema_change.?.add_unique.deferrable);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "ALTER TABLE rows ADD CONSTRAINT u UNIQUE (id) INITIALLY DEFERRED", .{}));
    var all = try compile(std.testing.allocator, "SET CONSTRAINTS ALL DEFERRED", .{});
    defer all.deinit();
    try std.testing.expect(all.statement.set_constraints.deferred);
    try std.testing.expectEqual(@as(usize, 0), all.statement.set_constraints.names.len);
    var named = try compile(std.testing.allocator, "SET CONSTRAINTS u, \"Other\" IMMEDIATE", .{});
    defer named.deinit();
    try std.testing.expect(!named.statement.set_constraints.deferred);
    try std.testing.expectEqualStrings("Other", named.statement.set_constraints.names[1]);
}

test "constraint name provenance distinguishes explicit identifiers from generated placeholders" {
    const cases = [_]struct { sql: []const u8, generated: []const bool }{
        .{ .sql = "CREATE TABLE t (id BIGINT PRIMARY KEY, email TEXT UNIQUE, CHECK (id > 0), FOREIGN KEY (id) REFERENCES parent (id))", .generated = &.{ true, true, true, true } },
        .{ .sql = "CREATE TABLE t (id BIGINT CONSTRAINT sql_primary_0 PRIMARY KEY, email TEXT CONSTRAINT sql_unique_1 UNIQUE, CONSTRAINT sql_constraint_2 CHECK (id > 0), CONSTRAINT sql_inline_3 FOREIGN KEY (id) REFERENCES parent (id))", .generated = &.{ false, false, false, false } },
        .{ .sql = "CREATE TABLE t (id BIGINT CHECK (id > 0) REFERENCES parent (id), email TEXT, UNIQUE (email), PRIMARY KEY (id))", .generated = &.{ true, true, true, true } },
    };
    for (cases) |case| {
        var compiled = try compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        const constraints = compiled.statement.create_table.constraints;
        try std.testing.expectEqual(case.generated.len, constraints.len);
        for (constraints, case.generated) |constraint, generated| try std.testing.expectEqual(generated, constraint.generatedConstraintName() != null);
    }
    var altered = try compile(std.testing.allocator, "ALTER TABLE t ADD CONSTRAINT sql_unique_0 UNIQUE (email)", .{});
    defer altered.deinit();
    try std.testing.expect(altered.statement.catalog_ddl.schema_change.?.generatedConstraintName() == null);
}

test "tenant SQL declarations lower to one boundary and a bounded control request" {
    var key = try compile(std.testing.allocator, "ALTER TABLE public.accounts SET TENANT KEY (org)", .{});
    defer key.deinit();
    const policy = key.statement.policy_ddl;
    try std.testing.expect(!policy.for_migration);
    var barrier = try compile(std.testing.allocator, "ALTER TABLE accounts SET TENANT KEY (org) FOR MIGRATION", .{});
    defer barrier.deinit();
    try std.testing.expect(barrier.statement.policy_ddl.for_migration);
    try std.testing.expectEqualStrings("org", policy.tenant_key.?);
    try std.testing.expect(!policy.permissive and policy.command == .all and policy.using.? == policy.with_check.?);
    try std.testing.expectEqualStrings("org", policy.using.?.binary.left.column);
    try std.testing.expectEqualStrings("auth_attribute", policy.using.?.binary.right.call.name);
    try std.testing.expectEqualStrings("tenant_id", policy.using.?.binary.right.call.args[0].literal.string);
    if (compile(std.testing.allocator, "ALTER TABLE accounts SET ENABLE ROW LEVEL SECURITY", .{})) |invalid| {
        var parsed = invalid;
        defer parsed.deinit();
        return error.TestUnexpectedResult;
    } else |err| try std.testing.expect(err == error.InvalidSqlSyntax or err == error.UnsupportedSqlShape);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const move = (try tenantPlacement(a, "alter tenant 'O''Neill' set placement = 'automatic' IF GENERATION 18446744073709551615;")).?;
    try std.testing.expectEqualStrings("O'Neill", move.tenant.string);
    try std.testing.expectEqualStrings("automatic", move.mode.?);
    try std.testing.expectEqual(std.math.maxInt(u64), move.expected.?);
    const migrate = (try tenantPlacement(a, "ALTER TENANT $1 SET MIGRATION ON \"docs\" = 'running' USING 'basic:worker' IF GENERATION 3;")).?;
    try std.testing.expectEqualStrings("docs", migrate.migration.?);
    const pinned = (try tenantPlacement(a, "ALTER TENANT $1 SET MIGRATION ON docs = 'running_mapped' USING 'basic:worker' AT 18446744073709551615 IF GENERATION 0;")).?;
    try std.testing.expect(pinned.physical_id == std.math.maxInt(u64) and pinned.expected == 0);
    try std.testing.expectEqualStrings("basic:worker", pinned.worker.?);
    const cancel = (try tenantPlacement(a, "ALTER TENANT $1 SET MIGRATION ON docs = 'canceled' AT 72 IF GENERATION 2")).?;
    try std.testing.expect(cancel.physical_id == 72 and cancel.expected == 2 and cancel.worker == null);
    const lookup = (try tenantPlacement(a, "SHOW TENANT $1 MIGRATION ON docs KEY $2")).?;
    try std.testing.expect(lookup.lookup_key);
    const page = (try tenantPlacement(a, "SHOW TENANT $1 MIGRATION ON docs MAPPINGS $2 AT 72 IF GENERATION 2;")).?;
    try std.testing.expect(page.mappings and page.expected == 2 and page.physical_id == 72);
    const ack = (try tenantPlacement(a, "ALTER TENANT $1 SET MIGRATION ON docs = 'acknowledged' RETAIN 3600 AT 72 IF GENERATION 2;")).?;
    try std.testing.expectEqual(3600, ack.retention_seconds.?);
    try std.testing.expectError(error.InvalidSqlSyntax, tenantPlacement(a, "ALTER TENANT $1 SET MIGRATION ON docs = 'collect' AT 72"));
    try std.testing.expectError(error.InvalidSqlSyntax, tenantPlacement(a, "ALTER TENANT $1 SET MIGRATION ON docs = 'acknowledged' RETAIN 0 AT 72 IF GENERATION 1"));
    try std.testing.expect((try tenantPlacement(a, "SHOW TENANT MAINTENANCE;")).?.maintenance_stats);
    try std.testing.expectError(error.InvalidSqlSyntax, tenantPlacement(a, "SHOW TENANT MAINTENANCE extra"));
    try std.testing.expect((try tenantPlacement(a, "SHOW TENANT WRITER ON docs")).?.writer_check);
    try std.testing.expectError(error.InvalidSqlSyntax, tenantPlacement(a, "SHOW TENANT $1 MIGRATION ON docs KEY $1"));
    try std.testing.expectEqualStrings("basic:worker", migrate.worker.?);
    try std.testing.expectEqual(3, migrate.expected.?);
    const show = (try tenantPlacement(a, "SHOW TENANT $1 PLACEMENT")).?;
    try std.testing.expect(show.tenant.parameter == 1 and show.mode == null and show.placement_root == null);
    const scoped = (try tenantPlacement(a, "SHOW TENANT $1 PLACEMENT AT 18446744073709551615;")).?;
    try std.testing.expectEqual(std.math.maxInt(u64), scoped.placement_root.?);
    try std.testing.expect(try tenantPlacement(a, "SHOW TENANT MIGRATION FENCE $1 ON $2") == null);
    for ([_][]const u8{
        "ALTER TENANT $1 SET PLACEMENT = 'shared'; SELECT 1",
        "ALTER TENANT $1 SET PLACEMENT = 'shared' IF GENERATION -1",
        "ALTER TENANT $1 SET PLACEMENT = 'shared' IF GENERATION 18446744073709551616",
        "SHOW TENANT $1 PLACEMENT extra",
        "SHOW TENANT $1 PLACEMENT AT 0",
        "SHOW TENANT $1 PLACEMENT AT 1 IF GENERATION 2",
        "ALTER TENANT $1 SET PLACEMENT = 'shared' AT 1",
        "ALTER TENANT $1 SET MIGRATION ON docs = 'canceled' AT 1",
        "ALTER TENANT $1 SET MIGRATION ON docs = 'running' AT 0 IF GENERATION 0",
        "ALTER TENANT $1 SET MIGRATION ON docs = 'collect' USING 'basic:copy' AT 1 IF GENERATION 1",
        "SHOW TENANT $1 MIGRATION ON docs AT 1 IF GENERATION 0",
        "ALTER TENANT $1 SET PLACEMENT = 'observe' USING 'basic:a'",
        "SHOW TENANT $1 MIGRATION ON a; DELETE FROM a",
    }) |bad| try std.testing.expectError(error.InvalidSqlSyntax, tenantPlacement(a, bad));
}

test "policy DDL parses draft definitions and never accepts publication commands" {
    var created = try compile(std.testing.allocator, "CREATE POLICY tenant_filter ON public.accounts AS RESTRICTIVE FOR UPDATE TO tenant_admin USING (tenant_id = 7) WITH CHECK (tenant_id = 7)", .{});
    defer created.deinit();
    const policy = created.statement.policy_ddl;
    try std.testing.expectEqual(.create, policy.action);
    try std.testing.expectEqualStrings("tenant_filter", policy.name);
    try std.testing.expectEqualStrings("accounts", policy.table.table);
    try std.testing.expectEqual(.update, policy.command);
    try std.testing.expect(!policy.permissive);
    try std.testing.expectEqualStrings("tenant_admin", policy.roles[0]);
    try std.testing.expect(policy.using != null and policy.with_check != null);

    var altered = try compile(std.testing.allocator, "ALTER POLICY tenant_filter ON public.accounts TO tenant_admin, auditor USING (tenant_id = 8)", .{});
    defer altered.deinit();
    try std.testing.expectEqual(.alter, altered.statement.policy_ddl.action);
    try std.testing.expect(altered.statement.policy_ddl.using_specified);
    try std.testing.expect(!altered.statement.policy_ddl.check_specified);
    try std.testing.expectEqual(@as(usize, 2), altered.statement.policy_ddl.roles.len);

    var dropped = try compile(std.testing.allocator, "DROP POLICY IF EXISTS tenant_filter ON public.accounts", .{});
    defer dropped.deinit();
    try std.testing.expect(dropped.statement.policy_ddl.if_exists);
    var enabled = try compile(std.testing.allocator, "ALTER TABLE public.accounts ENABLE ROW LEVEL SECURITY", .{});
    defer enabled.deinit();
    try std.testing.expectEqual(.enable, enabled.statement.policy_ddl.action);
    var disabled = try compile(std.testing.allocator, "ALTER TABLE public.accounts DISABLE ROW LEVEL SECURITY", .{});
    defer disabled.deinit();
    try std.testing.expectEqual(.disable, disabled.statement.policy_ddl.action);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "CREATE POLICY bad ON accounts FOR INSERT USING (true)", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "CREATE POLICY bad ON accounts FOR SELECT WITH CHECK (true)", .{}));
}

test "compiler UNIQUE null semantics retain PostgreSQL clause ordering" {
    const alloc = std.testing.allocator;
    for ([_]struct { sql: []const u8, not_distinct: bool }{
        .{ .sql = "CREATE UNIQUE INDEX email_key ON items (email) NULLS NOT DISTINCT", .not_distinct = true },
        .{ .sql = "CREATE UNIQUE INDEX email_key ON items (email) NULLS DISTINCT", .not_distinct = false },
        .{ .sql = "CREATE UNIQUE INDEX email_key ON items (lower(email)) INCLUDE (id) NULLS NOT DISTINCT WHERE email IS NULL", .not_distinct = true },
        .{ .sql = "CREATE INDEX email_lookup ON items (email) NULLS NOT DISTINCT", .not_distinct = true },
    }) |case| {
        var compiled = try compile(alloc, case.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(case.not_distinct, compiled.statement.catalog_ddl.schema_change.?.create_index.nulls_not_distinct);
    }
    for ([_]struct { sql: []const u8, not_distinct: bool }{
        .{ .sql = "CREATE TABLE items (email TEXT UNIQUE NULLS NOT DISTINCT)", .not_distinct = true },
        .{ .sql = "CREATE TABLE items (email TEXT CONSTRAINT email_key UNIQUE NULLS NOT DISTINCT DEFERRABLE INITIALLY DEFERRED)", .not_distinct = true },
        .{ .sql = "CREATE TABLE items (email TEXT, UNIQUE NULLS DISTINCT (email))", .not_distinct = false },
        .{ .sql = "CREATE TABLE items (email TEXT, CONSTRAINT email_key UNIQUE NULLS NOT DISTINCT (email))", .not_distinct = true },
    }) |case| {
        var compiled = try compile(alloc, case.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(case.not_distinct, compiled.statement.create_table.constraints[0].add_unique.nulls_not_distinct);
    }
    var altered = try compile(alloc, "ALTER TABLE items ADD CONSTRAINT email_key UNIQUE NULLS NOT DISTINCT (email) DEFERRABLE INITIALLY DEFERRED", .{});
    defer altered.deinit();
    const constraint = altered.statement.catalog_ddl.schema_change.?.add_unique;
    try std.testing.expect(constraint.nulls_not_distinct and constraint.deferrable);
    try std.testing.expectEqualStrings("deferred", constraint.timing);
    for ([_][]const u8{
        "CREATE UNIQUE INDEX bad ON items (email) NULLS NOT",
        "CREATE UNIQUE INDEX bad ON items (email) NULLS FIRST",
        "CREATE UNIQUE INDEX bad ON items (email) NULLS DISTINCT NULLS DISTINCT",
        "CREATE UNIQUE INDEX bad ON items (email) NULLS NOT DISTINCT INCLUDE (id)",
        "CREATE TABLE items (email TEXT PRIMARY KEY NULLS NOT DISTINCT)",
        "ALTER TABLE items ADD CONSTRAINT bad UNIQUE (email) NULLS NOT DISTINCT",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(alloc, sql, .{}));
}

test "compiler original uniqueness null clauses retain unchanged source contracts" {
    const alloc = std.testing.allocator;
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, @embedFile("fixtures/sql_parity_inventory.json"), .{});
    defer parsed.deinit();
    var covered: usize = 0;
    for (parsed.value.object.get("entries").?.array.items) |entry| {
        const id = entry.object.get("id").?.string;
        const not_distinct = std.mem.eql(u8, id, "sql-0692");
        const constraint = std.mem.eql(u8, id, "sql-0731");
        if (!not_distinct and !constraint and !std.mem.eql(u8, id, "sql-0706")) continue;
        var compiled = try compile(alloc, entry.object.get("sql").?.string, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        if (constraint) {
            try std.testing.expect(!ddl.schema_change.?.add_unique.nulls_not_distinct);
            try std.testing.expect(!ddl.schema_change.?.add_unique.deferrable);
            try std.testing.expectEqualStrings("immediate", ddl.schema_change.?.add_unique.timing);
            try std.testing.expectEqualStrings("usage_records", ddl.name.table);
        } else {
            try std.testing.expectEqual(not_distinct, ddl.schema_change.?.create_index.nulls_not_distinct);
            try std.testing.expect(ddl.schema_change.?.create_index.unique);
            try std.testing.expectEqualStrings("usage_records", ddl.index_table.?.table);
        }
        covered += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), covered);
    // Compiler evidence is not mounted activation or original-case credit.
}

test "compiler index DDL retains namespace ownership and distributed statement contracts" {
    var create = try compile(std.testing.allocator, "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS email_key ON ONLY tenant.accounts (lower(email)) INCLUDE (id) WHERE email IS NOT NULL", .{});
    defer create.deinit();
    const index = create.statement.catalog_ddl;
    try std.testing.expectEqual(.index, index.kind);
    try std.testing.expectEqual(.create, index.action);
    try std.testing.expect(index.concurrently and index.conditional);
    try std.testing.expectEqualStrings("email_key", index.name.table);
    try std.testing.expectEqualStrings("tenant", index.index_table.?.namespace.?);
    try std.testing.expectEqualStrings("accounts", index.index_table.?.table);
    try std.testing.expect(index.schema_change.?.create_index.unique);
    var drop = try compile(std.testing.allocator, "DROP INDEX IF EXISTS tenant.email_key, public.other_key CASCADE", .{});
    defer drop.deinit();
    const targets = drop.statement.catalog_ddl;
    try std.testing.expectEqual(.index, targets.kind);
    try std.testing.expectEqual(.drop, targets.action);
    try std.testing.expectEqual(@as(usize, 2), targets.index_targets.len);
    try std.testing.expect(targets.cascade and targets.conditional);
    try std.testing.expectEqualStrings("tenant", targets.index_targets[0].namespace.?);
    try std.testing.expectEqualStrings("other_key", targets.index_targets[1].table);
    var concurrent = try compile(std.testing.allocator, "DROP INDEX CONCURRENTLY tenant.email_key RESTRICT", .{});
    defer concurrent.deinit();
    try std.testing.expect(concurrent.statement.catalog_ddl.concurrently);
    try std.testing.expect(!concurrent.statement.catalog_ddl.cascade);
    // CREATE names inherit the table's schema; DROP is not table-bound syntax.
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "CREATE INDEX tenant.email_key ON tenant.accounts (email)", .{}));
    var scoped = try compile(std.testing.allocator, "DROP INDEX email_key ON accounts", .{});
    defer scoped.deinit();
    try std.testing.expectEqualStrings("accounts", scoped.statement.catalog_ddl.name.table);
}

test "compiler ONLY scopes exact table references across read and write statements" {
    for ([_][]const u8{
        "SELECT id FROM ONLY public.records",
        "INSERT INTO ONLY public.records (id) VALUES ('a') RETURNING id",
        "UPDATE ONLY public.records SET id='a' FROM ONLY public.refs AS s WHERE records.id=s.id",
        "DELETE FROM ONLY public.records USING ONLY public.refs AS s WHERE records.id=s.id",
        "MERGE INTO ONLY public.records AS r USING ONLY public.refs AS s ON r.id=s.id WHEN MATCHED THEN DELETE",
        "TRUNCATE ONLY public.records",
        "ALTER TABLE ONLY public.records VALIDATE CONSTRAINT c",
        "CREATE INDEX idx ON ONLY public.records (id)",
    }) |sql| {
        var compiled = try compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
    }
    var inserted = try compile(std.testing.allocator, "INSERT INTO ONLY public.records (id) VALUES ('a')", .{});
    defer inserted.deinit();
    try std.testing.expectEqualStrings("public", inserted.statement.insert.table.namespace.?);
    try std.testing.expectEqualStrings("records", inserted.statement.insert.table.table);
    var quoted = try compile(std.testing.allocator, "SELECT id FROM \"only\"", .{});
    defer quoted.deinit();
    try std.testing.expectEqualStrings("only", quoted.statement.select.table.?.table);
}

test "compiler UPDATE row assignments flatten simultaneous typed expressions" {
    var compiled = try compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = ROW((SELECT quantity FROM rows WHERE id = 'source'), 'copied') WHERE id = 'target' RETURNING id", .{});
    defer compiled.deinit();
    const assignments = compiled.statement.update.assignments;
    try std.testing.expectEqual(@as(usize, 2), assignments.len);
    try std.testing.expectEqualStrings("quantity", assignments[0].field);
    try std.testing.expect(assignments[0].expression != null);
    try std.testing.expectEqualStrings("status", assignments[1].field);
    try std.testing.expectEqualStrings("copied", assignments[1].value.string);
    var bare = try compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = (7, 'ready')", .{});
    defer bare.deinit();
    try std.testing.expectEqual(@as(i64, 7), bare.statement.update.assignments[0].value.integer);
    var defaults = try compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = ROW(DEFAULT, 'ready'), other=DEFAULT", .{});
    defer defaults.deinit();
    try std.testing.expect(defaults.statement.update.assignments[0].use_default);
    try std.testing.expect(!defaults.statement.update.assignments[1].use_default);
    try std.testing.expect(defaults.statement.update.assignments[2].use_default);
    try std.testing.expectError(error.DuplicateSqlAssignment, compile(std.testing.allocator, "UPDATE rows SET (quantity, quantity) = ROW(1, 2)", .{}));
    try std.testing.expectError(error.DuplicateSqlAssignment, compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = ROW(1, 'x'), status='y'", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = ROW(1)", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = ROW(1, 'x', 3)", .{}));
    var queried = try compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = (SELECT n, 'copied' FROM source ORDER BY n LIMIT 1)", .{});
    defer queried.deinit();
    try std.testing.expectEqual(@as(usize, 2), queried.statement.update.assignments.len);
    for (queried.statement.update.assignments) |assignment| {
        try std.testing.expect(assignment.expression.?.* == .call);
        try std.testing.expectEqualStrings("$row_scalar", assignment.expression.?.call.name);
    }
    for ([_][]const u8{
        "UPDATE rows SET (quantity,status)=(SELECT * FROM source)",
        "UPDATE rows SET (quantity,status)=(SELECT source.* FROM source)",
        "UPDATE rows SET (quantity,status)=(SELECT source.*,'copied' FROM source)",
        "UPDATE rows SET (quantity)=(SELECT COUNT(*) FROM source)",
    }) |sql| {
        var deferred = try compile(std.testing.allocator, sql, .{});
        defer deferred.deinit();
        const mutation = deferred.statement.update;
        try std.testing.expectEqual(@as(?usize, mutation.assignments.len), mutation.assignments[0].expression.?.call.subquery.?.required_output_columns);
    }
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = (SELECT n FROM source)", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "UPDATE rows SET (quantity, status) = (SELECT n, status, id FROM source)", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "WITH \"\x00$update_row_source_0\" AS (SELECT n FROM source) UPDATE rows SET (quantity, status) = (SELECT n, 'copied' FROM source)", .{}));
}

test "compiler INSERT defaults retain per-row omission beside scalar sources" {
    var values = try compile(std.testing.allocator, "INSERT INTO rows (id,status,n) VALUES ('a',DEFAULT,1),('b','set',DEFAULT)", .{});
    defer values.deinit();
    try std.testing.expectEqual(@as(usize, 2), values.statement.insert.rows.len);
    try std.testing.expect(values.statement.insert.isDefault(0, 1));
    try std.testing.expect(values.statement.insert.isDefault(1, 2));
    try std.testing.expect(!values.statement.insert.isDefault(0, 2));
    var sourced = try compile(std.testing.allocator, "INSERT INTO rows (id,status,n) VALUES ('a',DEFAULT,(SELECT 1)),('b',(SELECT 'set'),DEFAULT)", .{});
    defer sourced.deinit();
    try std.testing.expect(sourced.statement.insert.source != null);
    try std.testing.expect(sourced.statement.insert.isDefault(0, 1));
    try std.testing.expect(sourced.statement.insert.isDefault(1, 2));
    var all_default = try compile(std.testing.allocator, "INSERT INTO rows DEFAULT VALUES", .{});
    defer all_default.deinit();
    try std.testing.expectEqual(@as(usize, 1), all_default.statement.insert.rows.len);
    try std.testing.expectEqual(@as(usize, 0), all_default.statement.insert.columns.len);
}

test "compiler conditional schema ALTER preserves atomic absence admission" {
    var added = try compile(std.testing.allocator, "ALTER TABLE IF EXISTS missing_records ADD COLUMN optional_status text", .{});
    defer added.deinit();
    try std.testing.expect(added.statement.catalog_ddl.conditional);
    try std.testing.expectEqual(.alter_schema, added.statement.catalog_ddl.action);
    var dropped = try compile(std.testing.allocator, "ALTER TABLE IF EXISTS missing_records DROP COLUMN optional_status", .{});
    defer dropped.deinit();
    try std.testing.expect(dropped.statement.catalog_ddl.conditional);
    try std.testing.expectEqual(.alter_schema, dropped.statement.catalog_ddl.action);
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "ALTER TABLE IF EXISTS missing_records RENAME TO renamed_records", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "ALTER TABLE IF EXISTS missing_records SET TABLESPACE fast", .{}));
}

test "compiler reserved named argument diagnostics do not reinterpret quoted identifiers or strings" {
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "SELECT unsupported_fn(limit => 1)", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "SELECT unsupported_fn(\"limit\" => 1)", .{}));
    var text = try compile(std.testing.allocator, "SELECT 'limit => 1'", .{});
    defer text.deinit();
}

test "compiler transaction modes and quoted savepoints are explicit" {
    var begin = try compile(std.testing.allocator, "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY", .{});
    defer begin.deinit();
    try std.testing.expectEqual(@import("session.zig").Isolation.repeatable_read, begin.statement.begin.isolation);
    try std.testing.expectEqual(@import("session.zig").ReadMode.read_only, begin.statement.begin.mode);
    try std.testing.expectEqualStrings("START TRANSACTION", begin.statement.begin.commandTag());
    var ordinary = try compile(std.testing.allocator, "BEGIN WORK", .{});
    defer ordinary.deinit();
    try std.testing.expectEqualStrings("BEGIN", ordinary.statement.begin.commandTag());
    try std.testing.expectEqual(@import("session.zig").Isolation.repeatable_read, begin.statement.begin.options().isolation);
    var rollback = try compile(std.testing.allocator, "ROLLBACK TO SAVEPOINT \"Before Update\"", .{});
    defer rollback.deinit();
    try std.testing.expectEqualStrings("Before Update", rollback.statement.rollback_to_savepoint);
    var release = try compile(std.testing.allocator, "RELEASE before_update", .{});
    defer release.deinit();
    try std.testing.expectEqualStrings("before_update", release.statement.release_savepoint);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "BEGIN READ ONLY READ WRITE", .{}));
}

test "compiler owns folded and quoted identifiers and exact literals" {
    const source = try std.testing.allocator.dupe(u8, "INSERT INTO db.ns.Accounts (_id, \"UserName\", balance) VALUES ('1', 'Ada', -9223372036854775808), ('2', $1, 9223372036854775807);");
    var compiled = try compile(std.testing.allocator, source, .{});
    std.testing.allocator.free(source);
    defer compiled.deinit();
    const insert = compiled.statement.insert;
    try std.testing.expectEqualStrings("accounts", insert.table.table);
    try std.testing.expectEqualStrings("UserName", insert.columns[1]);
    try std.testing.expectEqualStrings("Ada", insert.rows[0][1].string);
    try std.testing.expectEqual(std.math.minInt(i64), insert.rows[0][2].integer);
    try std.testing.expectEqual(std.math.maxInt(i64), insert.rows[1][2].integer);
    try std.testing.expectEqual(@as(u32, 1), compiled.parameter_count);
}

test "compiler conflict row assignments preserve defaults simultaneous expressions and bounded ownership" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            var compiled = try compile(a, "INSERT INTO users (id,age) VALUES ('a',2) ON CONFLICT (id) DO UPDATE SET (name,age)=ROW(DEFAULT,users.age+excluded.age),active=true RETURNING age", .{});
            defer compiled.deinit();
            const assignments = compiled.statement.insert.conflict.?.assignments;
            try std.testing.expectEqual(@as(usize, 3), assignments.len);
            try std.testing.expectEqualStrings("name", assignments[0].field);
            try std.testing.expect(assignments[0].use_default);
            try std.testing.expectEqualStrings("age", assignments[1].field);
            try std.testing.expectEqual(ast.Scalar.Binary.add, assignments[1].expression.?.binary.op);
            try std.testing.expectEqualStrings("active", assignments[2].field);
            try std.testing.expect(assignments[2].expression.?.literal.boolean);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
    for ([_][]const u8{
        "INSERT INTO users(id) VALUES('a') ON CONFLICT(id) DO UPDATE SET (age,age)=ROW(1,2)",
        "INSERT INTO users(id) VALUES('a') ON CONFLICT(id) DO UPDATE SET (name,age)=ROW('x',2),age=3",
    }) |sql| try std.testing.expectError(error.DuplicateSqlAssignment, compile(std.testing.allocator, sql, .{}));
    for ([_][]const u8{
        "INSERT INTO users(id) VALUES('a') ON CONFLICT(id) DO UPDATE SET (name,age)=ROW('x')",
        "INSERT INTO users(id) VALUES('a') ON CONFLICT(id) DO UPDATE SET (name,age)=ROW('x',2,3)",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
}

test "compiler keeps ON CONFLICT arbiter predicate separate from update predicate" {
    var compiled = try compile(std.testing.allocator, "INSERT INTO users (email, active) VALUES ('a', true) ON CONFLICT (email) WHERE active = true DO UPDATE SET active = false WHERE users.active = true", .{});
    defer compiled.deinit();
    const conflict = compiled.statement.insert.conflict.?;
    try std.testing.expect(conflict.arbiter_predicate != null);
    try std.testing.expect(conflict.predicate != null);
    try std.testing.expect(conflict.arbiter_predicate.?.* == .binary);
    try std.testing.expectEqual(ast.Scalar.Binary.eq, conflict.arbiter_predicate.?.binary.op);
    try std.testing.expectEqual(ast.Scalar.Binary.eq, conflict.predicate.?.binary.op);
}

test "compiler keeps typed parameters and boolean precedence" {
    var compiled = try compile(std.testing.allocator, "SELECT _id, name AS display FROM public.users WHERE active = true OR age >= $1 AND NOT name IS NULL ORDER BY age DESC LIMIT $2 OFFSET 4", .{});
    defer compiled.deinit();
    const select = compiled.statement.select;
    try std.testing.expectEqualStrings("public", select.table.?.namespace.?);
    try std.testing.expectEqualStrings("display", select.columns[1].alias.?);
    try std.testing.expectEqual(@as(u32, 1), select.predicate.?.disjunction.right.conjunction.left.comparison.value.parameter);
    try std.testing.expect(select.predicate.?.disjunction.right.conjunction.right.* == .negation);
    try std.testing.expect(select.order_by[0].descending);
    try std.testing.expectEqual(@as(u32, 2), select.limit.?.parameter);
}

test "compiler pagination normalizes bounds and rejects duplicate or incomplete clauses" {
    var compiled = try compile(std.testing.allocator, "SELECT 1 OFFSET $1 ROWS FETCH NEXT $2 ROWS ONLY", .{});
    defer compiled.deinit();
    try std.testing.expectEqual(@as(u32, 1), compiled.statement.select.offset.?.parameter);
    try std.testing.expectEqual(@as(u32, 2), compiled.statement.select.limit.?.parameter);
    for ([_][]const u8{
        "SELECT 1 FETCH",
        "SELECT 1 FETCH NEXT",
        "SELECT 1 FETCH NEXT ROW",
        "SELECT 1 LIMIT 1 LIMIT 2",
        "SELECT 1 OFFSET 1 OFFSET 2",
        "SELECT 1 LIMIT ALL FETCH FIRST ROW ONLY",
        "SELECT 1 FETCH FIRST ROW ONLY LIMIT 1",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "SELECT 1 ORDER BY 1 FETCH FIRST ROW WITH TIES", .{}));
}

test "compiler preserves declarative composite and natural join keys" {
    var compiled = try compile(std.testing.allocator, "SELECT * FROM t FULL OUTER JOIN u USING (b, a) AS merged NATURAL LEFT JOIN v", .{});
    defer compiled.deinit();
    const outer = compiled.statement.select.source.?.join;
    try std.testing.expectEqual(ast.JoinKind.left, outer.kind);
    try std.testing.expect(outer.keys == .natural);
    const inner = outer.left.join;
    try std.testing.expectEqual(ast.JoinKind.full, inner.kind);
    try std.testing.expectEqualStrings("b", inner.keys.using[0]);
    try std.testing.expectEqualStrings("a", inner.keys.using[1]);
    try std.testing.expectEqualStrings("merged", inner.using_alias.?);
    try std.testing.expect(inner.condition == null);
    for ([_][]const u8{
        "SELECT * FROM t JOIN u USING ()",
        "SELECT * FROM t JOIN u USING (a,)",
        "SELECT * FROM t NATURAL CROSS JOIN u",
        "SELECT * FROM t NATURAL JOIN u ON true",
        "SELECT * FROM t NATURAL JOIN u USING (a)",
    }) |sql| {
        if (compile(std.testing.allocator, sql, .{})) |value_| {
            var value = value_;
            value.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }
}

test "compiler rejects unsupported clauses and additional statements atomically" {
    const cases = [_][]const u8{
        "SELECT * FROM t; DELETE FROM t",
        "INSERT INTO t (x) VALUES (1) ON CONFLICT DO UPDATE SET x=2",
        "DELETE FROM t RETURNING *; INSERT INTO t (x) VALUES (1)",
    };
    for (cases) |source| {
        const result = compile(std.testing.allocator, source, .{});
        if (result) |value_| {
            var value = value_;
            value.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }
}

test "compiler bounds resources and validates parameters and numbers" {
    try std.testing.expectError(error.SqlLimitExceeded, compile(std.testing.allocator, "SELECT * FROM t", .{ .max_bytes = 3 }));
    try std.testing.expectError(error.SqlLimitExceeded, compile(std.testing.allocator, "SELECT * FROM t", .{ .max_tokens = 2 }));
    try std.testing.expectError(error.SqlLimitExceeded, compile(std.testing.allocator, "SELECT a,b FROM t", .{ .max_nodes = 1 }));
    try std.testing.expectError(error.SqlLimitExceeded, compile(std.testing.allocator, "SELECT * FROM t WHERE (((a=1)))", .{ .max_depth = 2 }));
    try std.testing.expectError(error.InvalidSqlParameter, compile(std.testing.allocator, "DELETE FROM t WHERE x=$0", .{}));
    try std.testing.expectError(error.InvalidSqlParameter, compile(std.testing.allocator, "DELETE FROM t WHERE x=$1025", .{}));
    for ([_][]const u8{ "SELECT 9223372036854775808", "SELECT 1e9999" }) |sql| {
        var exact = try compile(std.testing.allocator, sql, .{});
        defer exact.deinit();
        try std.testing.expect(exact.statement.select.columns[0].expression.?.literal == .numeric);
    }
    try std.testing.expectError(error.DuplicateSqlAssignment, compile(std.testing.allocator, "UPDATE t SET x=1,X=2", .{}));
}

test "compiler preserves simple WHERE filters before GROUP BY" {
    var simple = try compile(std.testing.allocator, "SELECT count(*) FROM t WHERE visits > 0 AND active IS NOT NULL GROUP BY notes", .{});
    defer simple.deinit();
    const query = simple.statement.select;
    try std.testing.expect(query.predicate.?.* == .conjunction);
    try std.testing.expectEqualStrings("visits", query.predicate.?.conjunction.left.comparison.field);
    try std.testing.expectEqualStrings("notes", query.group_by[0].column);
    var complex = try compile(std.testing.allocator, "SELECT count(*) FROM t WHERE visits + 1 > 0 GROUP BY notes", .{});
    defer complex.deinit();
    try std.testing.expect(complex.statement.select.predicate.?.* == .scalar);
}

test "compiler DDL literal defaults and count" {
    var ddl = try compile(std.testing.allocator, "CREATE TABLE IF NOT EXISTS t (name text NOT NULL, age bigint DEFAULT 0, enabled boolean DEFAULT true)", .{});
    defer ddl.deinit();
    try std.testing.expect(ddl.statement.create_table.if_not_exists);
    try std.testing.expect(!ddl.statement.create_table.columns[0].nullable);
    try std.testing.expectEqual(@as(i64, 0), ddl.statement.create_table.columns[1].default_expression.?.literal.integer);
    var count = try compile(std.testing.allocator, "SELECT count(*) AS total FROM t", .{});
    defer count.deinit();
    try std.testing.expect(count.statement.select.count_all);
    try std.testing.expectEqualStrings("total", count.statement.select.count_alias.?);
}

test "compiler predicate modifiers preserve keyword quoting and unwind allocation faults" {
    for ([_][]const u8{ "TRUE IS \"unknown\"", "7 BETWEEN \"symmetric\" 9 AND 2", "7 BETWEEN SYMMETRIC ASYMMETRIC 9 AND 2" }) |sql| {
        if (compileScalar(std.testing.allocator, sql, .{})) |result| {
            var owned = result;
            owned.deinit();
            return error.ExpectedPredicateSyntaxFailure;
        } else |_| {}
    }
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var compiled = try compileScalar(alloc, "($1 BETWEEN SYMMETRIC $2 AND $3) IS NOT UNKNOWN", .{});
            defer compiled.deinit();
            var program = try @import("scalar.zig").bind(alloc, compiled.expression, &.{}, &.{ .integer, .integer, .integer }, .{});
            defer program.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "compiler column collations bind only exact native binary text domains" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "CREATE TABLE t (label text COLLATE \"C\" NOT NULL)",
        "CREATE TABLE t (label text NOT NULL COLLATE pg_catalog.\"POSIX\")",
        "CREATE TABLE t (labels text[] COLLATE \"C\")",
        "ALTER TABLE t ADD COLUMN label text COLLATE \"POSIX\" DEFAULT 'ABC'",
    }) |sql| {
        var compiled = try compile(a, sql, .{});
        defer compiled.deinit();
    }
    for ([_][]const u8{
        "CREATE TABLE t (label text COLLATE c)",
        "CREATE TABLE t (label text COLLATE \"en_US\")",
        "CREATE TABLE t (label text COLLATE tenant.\"C\")",
        "CREATE TABLE t (n integer COLLATE \"C\")",
        "ALTER TABLE t ADD COLUMN n uuid COLLATE \"C\"",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(a, sql, .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE t (label text COLLATE \"C\" COLLATE \"C\")", .{}));
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var compiled = try compile(alloc, "CREATE TABLE t (label text COLLATE pg_catalog.\"C\" NOT NULL UNIQUE)", .{});
            defer compiled.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Fixture.run, .{});
}

test "compiler durable defaults and stored generated columns own complete scalar trees" {
    const alloc = std.testing.allocator;
    var created = try compile(alloc, "CREATE TABLE exprs (g integer GENERATED ALWAYS AS (CASE WHEN n IS NULL THEN 0 ELSE n+1 END) STORED NOT NULL, n smallint DEFAULT (2+3) NOT NULL, label text DEFAULT lower('READY'))", .{});
    defer created.deinit();
    const columns = created.statement.create_table.columns;
    try std.testing.expect(columns[0].generated_expression.?.* == .case_when);
    try std.testing.expect(!columns[0].nullable);
    try std.testing.expect(columns[1].default_expression.?.* == .binary);
    try std.testing.expect(columns[2].default_expression.?.* == .call);
    var added = try compile(alloc, "ALTER TABLE exprs ADD COLUMN g2 bigint GENERATED ALWAYS AS (n*2) STORED NOT NULL", .{});
    defer added.deinit();
    try std.testing.expect(added.statement.catalog_ddl.schema_change.?.add_column.generated_expression.?.* == .binary);
    var changed = try compile(alloc, "ALTER TABLE exprs ALTER COLUMN n SET DEFAULT CASE WHEN true THEN 7 ELSE 9 END", .{});
    defer changed.deinit();
    try std.testing.expect(changed.statement.catalog_ddl.schema_change.?.set_default.expression.* == .case_when);
}

test "compiler persistent expression guards inspect nested parameters subqueries and references" {
    for ([_][]const u8{
        "CREATE TABLE t (n integer DEFAULT coalesce(1,$1))",
        "ALTER TABLE t ADD COLUMN n integer DEFAULT (1+$1)",
        "ALTER TABLE t ALTER COLUMN n SET DEFAULT CASE WHEN true THEN 1 ELSE $1 END",
        "CREATE TABLE t (n integer DEFAULT coalesce(1,(SELECT 2)))",
        "ALTER TABLE t ADD COLUMN n integer DEFAULT n+1",
        "CREATE TABLE t (n integer, g integer GENERATED ALWAYS AS (n+$1) STORED)",
        "CREATE TABLE t (n integer, g integer GENERATED ALWAYS AS ((SELECT 1)) STORED)",
        "CREATE TABLE t (n integer GENERATED ALWAYS AS (1) VIRTUAL)",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, sql, .{}));
    for ([_][]const u8{
        "CREATE TABLE t (n integer DEFAULT 1 GENERATED ALWAYS AS (2) STORED)",
        "ALTER TABLE t ADD COLUMN n integer GENERATED ALWAYS AS (1) STORED DEFAULT 2",
        "ALTER TABLE t ADD COLUMN n integer DEFAULT 1 DEFAULT 2",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
}

test "compiler durable expression trees unwind every allocation fault" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            var compiled = try compile(a, "CREATE TABLE exprs (g integer GENERATED ALWAYS AS (CASE WHEN n IS NULL THEN 0 ELSE n+1 END) STORED, n smallint DEFAULT (2+3), label text DEFAULT lower('READY'))", .{});
            defer compiled.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "compiler array DDL retains PostgreSQL builtin element identity without dimension constraints" {
    const Element = @import("array/value.zig").ElementType;
    const cases = .{
        .{ .declaration = "text[]", .element = Element.text, .oid = @as(u32, 1009) },
        .{ .declaration = "smallint[]", .element = Element.int16, .oid = @as(u32, 1005) },
        .{ .declaration = "int2[7]", .element = Element.int16, .oid = @as(u32, 1005) },
        .{ .declaration = "integer[]", .element = Element.int32, .oid = @as(u32, 1007) },
        .{ .declaration = "int[][]", .element = Element.int32, .oid = @as(u32, 1007) },
        .{ .declaration = "int4[2][3]", .element = Element.int32, .oid = @as(u32, 1007) },
        .{ .declaration = "bigint[]", .element = Element.int64, .oid = @as(u32, 1016) },
        .{ .declaration = "int8[0]", .element = Element.int64, .oid = @as(u32, 1016) },
        .{ .declaration = "real[]", .element = Element.float32, .oid = @as(u32, 1021) },
        .{ .declaration = "float4[]", .element = Element.float32, .oid = @as(u32, 1021) },
        .{ .declaration = "double precision[]", .element = Element.float64, .oid = @as(u32, 1022) },
        .{ .declaration = "float8[]", .element = Element.float64, .oid = @as(u32, 1022) },
        .{ .declaration = "boolean[]", .element = Element.boolean, .oid = @as(u32, 1000) },
        .{ .declaration = "bool[]", .element = Element.boolean, .oid = @as(u32, 1000) },
        .{ .declaration = "uuid[]", .element = Element.uuid, .oid = @as(u32, 2951) },
        .{ .declaration = "jsonb[]", .element = Element.jsonb, .oid = @as(u32, 3807) },
    };
    inline for (cases) |case| {
        var create = try compile(std.testing.allocator, "CREATE TABLE arrays (payload " ++ case.declaration ++ " NOT NULL)", .{});
        defer create.deinit();
        const column = create.statement.create_table.columns[0];
        try std.testing.expectEqual(ast.ColumnType.array, column.type);
        try std.testing.expectEqual(case.element, column.element_type.?);
        try std.testing.expectEqual(case.oid, column.element_type.?.arrayOid());
        try std.testing.expect(!column.nullable);
        var alter = try compile(std.testing.allocator, "ALTER TABLE arrays ADD COLUMN payload " ++ case.declaration ++ " NOT NULL", .{});
        defer alter.deinit();
        try std.testing.expectEqualDeep(column, alter.statement.catalog_ddl.schema_change.?.add_column);
    }
}

test "compiler precise DDL descriptors retain scalar storage widths" {
    var compiled = try compile(std.testing.allocator, "CREATE TABLE widths (i integer, b bigint, f double precision, j json, a jsonb[])", .{});
    defer compiled.deinit();
    const columns = compiled.statement.create_table.columns;
    try std.testing.expectEqual(@import("array/value.zig").ElementType.int32, columns[0].element_type.?);
    try std.testing.expectEqual(@import("array/value.zig").ElementType.int64, columns[1].element_type.?);
    try std.testing.expectEqual(@import("array/value.zig").ElementType.float64, columns[2].element_type.?);
    try std.testing.expectEqual(ast.ColumnType.json, columns[3].type);
    try std.testing.expect(columns[3].element_type == null);
    try std.testing.expectEqual(ast.ColumnType.array, columns[4].type);
    for ([_][]const u8{ "smallint", "real", "int2", "float4" }) |declaration| {
        const sql = try std.fmt.allocPrint(std.testing.allocator, "CREATE TABLE widths (i {s})", .{declaration});
        defer std.testing.allocator.free(sql);
        var precise = try compile(std.testing.allocator, sql, .{});
        defer precise.deinit();
        try std.testing.expect(precise.statement.create_table.columns[0].element_type != null);
    }
    for ([_][]const u8{
        "CREATE TABLE arrays (a json[])",
        "CREATE TABLE arrays (a datetime[])",
        "CREATE TABLE arrays (a \"integer\"[])",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, sql, .{}));
    for ([_][]const u8{
        "CREATE TABLE arrays (a int[)",
        "CREATE TABLE arrays (a int[1.5])",
        "CREATE TABLE arrays (a int[-1])",
        "CREATE TABLE arrays (a int[2147483648])",
        "ALTER TABLE arrays ADD COLUMN a int[2",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
}

fn arrayDdlAllocationFailureCase(alloc: std.mem.Allocator) !void {
    for ([_][]const u8{
        "CREATE TABLE arrays (a int2[2][3] NOT NULL, b jsonb[], c uuid[])",
        "ALTER TABLE arrays ADD COLUMN a double precision[][] NOT NULL",
    }) |sql| {
        var compiled = try compile(alloc, sql, .{});
        defer compiled.deinit();
    }
}

test "compiler array DDL releases all allocations on failure and retains bounded parsing" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, arrayDdlAllocationFailureCase, .{});
    try std.testing.expectError(error.SqlLimitExceeded, compile(std.testing.allocator, "CREATE TABLE arrays (a int[2][3])", .{ .max_tokens = 8 }));
}

test "compiler balances long boolean chains rather than retaining linear tree depth" {
    var source = std.ArrayList(u8).empty;
    defer source.deinit(std.testing.allocator);
    try source.appendSlice(std.testing.allocator, "SELECT * FROM t WHERE x=1");
    for (0..1023) |_| try source.appendSlice(std.testing.allocator, " AND x=1");
    var compiled = try compile(std.testing.allocator, source.items, .{ .max_depth = 16 });
    defer compiled.deinit();
    try std.testing.expect(compiled.statement.select.predicate.?.* == .conjunction);
}

test "compiler cached plan excludes comments and lexer scratch buffers" {
    var source = std.ArrayList(u8).empty;
    defer source.deinit(std.testing.allocator);
    try source.appendSlice(std.testing.allocator, "SELECT name FROM users /*");
    try source.appendNTimes(std.testing.allocator, 'x', 100_000);
    try source.appendSlice(std.testing.allocator, "*/ WHERE _id='1'");
    var compiled = try compile(std.testing.allocator, source.items, .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.arena.queryCapacity() < 4096);
}

fn allocationFailureCase(allocator: std.mem.Allocator) !void {
    var compiled = try compile(allocator, "INSERT INTO \"People\" (_id,name,age) VALUES ('a', 'Ada', $1), ('b', 'Bob', 42)", .{});
    defer compiled.deinit();
    try std.testing.expectEqualStrings("People", compiled.statement.insert.table.table);
}

test "compiler releases all owned allocations on every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, allocationFailureCase, .{});
}

test "compiler diagnostic identifies rejected trailing syntax without retained source" {
    var diagnostic: Diagnostic = .{};
    try std.testing.expectError(error.InvalidSqlSyntax, compileDiagnostic(std.testing.allocator, "SELECT * FROM t FOR UNSUPPORTED", .{}, &diagnostic));
    try std.testing.expectEqual(@as(usize, 20), diagnostic.start);
    try std.testing.expectEqual(@as(usize, 31), diagnostic.end);
    try std.testing.expectEqualStrings("expected UPDATE, NO KEY UPDATE, SHARE or KEY SHARE", diagnostic.message);
}

test "SQL original row-lock clauses on non-locking SQL surfaces reject before backend access" {
    // sql-0437: syntax can retain a SELECT locking clause, but an absent OF
    // alias must fail in binding before catalog authorization or row access.
    var invalid = try compile(std.testing.allocator, "SELECT u.id FROM usage_records AS u WHERE u.status = 'queued' FOR UPDATE OF archived_records", .{});
    defer invalid.deinit();
    var marker: u8 = 0;
    const provider: @import("locking.zig").Provider = .{ .ptr = &marker, .table = undefined, .row = undefined };
    const backend: @import("catalog.zig").Backend = .{ .ptr = &marker, .locking_provider = &provider, .vtable = &.{ .resolve = undefined, .checkpoint = undefined, .scan = undefined, .mutate = undefined } };
    try std.testing.expectError(error.UndefinedTable, @import("locking.zig").bind(std.testing.allocator, backend, &invalid, &.{}));
    // sql-0577, sql-0578, sql-0618: mutations cannot carry SELECT locking
    // clauses. Binding validates SELECT OF aliases against the source scope.
    for ([_][]const u8{
        "UPDATE usage_records SET status = 'processing' WHERE status = 'queued' FOR SHARE RETURNING id",
        "UPDATE usage_records AS u SET status = 'processing' WHERE u.status = 'queued' FOR UPDATE OF archived_records RETURNING u.id",
        "UPDATE usage_records AS target SET status = source.status FROM source_records AS source WHERE target.id = source.id FOR UPDATE OF source RETURNING target.id",
    }) |sql| {
        try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    }
}

test "SQL original duplicate point update target rejects before backend access" {
    // sql-0576
    try std.testing.expectError(error.DuplicateSqlAssignment, compile(std.testing.allocator, "UPDATE usage_records SET status = 'active', status = lower(status) WHERE id = 'u1'", .{}));
}

test "SQL original absent named conflict target rejects before row evaluation" {
    // sql-1487: existence/kind/timing are catalog binding decisions, not a
    // syntax rejection. An absent name must still fail before row evaluation.
    var compiled = try compile(std.testing.allocator, "INSERT INTO usage_records (id, status) VALUES ('u_bad_named', 'pending') ON CONFLICT ON CONSTRAINT usage_records_id_key DO NOTHING", .{});
    defer compiled.deinit();
    try std.testing.expectEqualStrings("usage_records_id_key", compiled.statement.insert.conflict.?.constraint_name.?);
    const Backend = struct {
        fn checkpoint(_: *anyopaque) !void {}
        fn generate(_: *anyopaque, _: std.mem.Allocator) ![]const u8 {
            return error.UnexpectedIdentityGeneration;
        }
        fn resolve(_: *anyopaque, _: std.mem.Allocator, _: ast.Name, _: @import("catalog.zig").Action) !@import("catalog.zig").Table {
            return .{ .id = 1, .physical_name = "usage_records", .schema_version = 1, .columns = &.{ .{ .name = "id", .path = "id", .type = .string }, .{ .name = "status", .path = "status", .type = .string } } };
        }
    };
    var backend_tag: u8 = 0;
    try std.testing.expectError(error.SqlConstraintNotFound, @import("describe.zig").describe(std.testing.allocator, .{ .ptr = &backend_tag, .vtable = &.{ .resolve = Backend.resolve, .generate_row_id = Backend.generate, .scan = undefined, .mutate = undefined, .checkpoint = Backend.checkpoint } }, &compiled, &.{}));
}

test "SQL original multi-output mutation selector rejects before backend access" {
    // sql-0616, sql-0617: IN requires one projected value even when the
    // enclosing mutation would otherwise need a target table binding.
    for ([_][]const u8{
        "UPDATE usage_records SET status = 'archived' WHERE id IN (SELECT organization_id, status FROM archived_records)",
        "DELETE FROM usage_records WHERE id IN (SELECT organization_id, status FROM archived_records)",
    }) |sql| {
        try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    }
    for ([_][]const u8{
        "SELECT (SELECT 1, 2)",
        "SELECT 1 = ANY (SELECT 1, 2)",
        "SELECT 1 IN (SELECT 1 UNION ALL SELECT 2, 3)",
    }) |sql| {
        try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    }
}

test "SQL original unsupported catalog object commands reject before backend access" {
    // Event triggers, rules, transforms, unsupported trigger forms, foreign wrappers
    // and mappings, operator classes and families, and text-search objects.
    // sql-1141, sql-1142, sql-1143, sql-1144, sql-1145, sql-1146, sql-1147.
    // sql-1148, sql-1149, sql-1151, sql-1152, sql-1156, sql-1158.
    // sql-1159, sql-1160, sql-1161.
    // sql-1162, sql-1163, sql-1164, sql-1165, sql-1166, sql-1167, sql-1168.
    // sql-1169, sql-1170, sql-1171, sql-1172, sql-1173, sql-1174, sql-1175.
    // sql-1176, sql-1177, sql-1178, sql-1179, sql-1180, sql-1181, sql-1182.
    // sql-1185, sql-1186, sql-1187, sql-1188, sql-1189, sql-1190, sql-1191, sql-1192.
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, @embedFile("fixtures/sql_parity_inventory.json"), .{});
    defer parsed.deinit();
    var covered: usize = 0;
    for (parsed.value.object.get("entries").?.array.items) |entry| {
        const id = entry.object.get("id").?.string;
        const ordinal = if (std.mem.startsWith(u8, id, "sql-")) std.fmt.parseInt(usize, id[4..], 10) catch continue else continue;
        if (ordinal < 1141 or ordinal > 1192 or ordinal == 1183 or ordinal == 1184) continue;
        // Ordinary trigger declarations now bind through the real trigger
        // catalog; their behavior is qualified by the mounted semantic gate.
        if (ordinal == 1150 or ordinal == 1153 or ordinal == 1154 or ordinal == 1155 or ordinal == 1157) continue;
        try std.testing.expectEqualStrings("rejection", entry.object.get("source_expectation").?.string);
        var diagnostic: Diagnostic = .{};
        if (compileDiagnostic(std.testing.allocator, entry.object.get("sql").?.string, .{}, &diagnostic)) |compiled| {
            var unexpected = compiled;
            unexpected.deinit();
            std.debug.print("unexpectedly compiled {s}\n", .{id});
            return error.TestUnexpectedResult;
        } else |err| {
            try std.testing.expect(err == error.InvalidSqlSyntax or err == error.UnsupportedSqlShape);
            try std.testing.expect(diagnostic.message.len > 0);
        }
        covered += 1;
    }
    try std.testing.expectEqual(@as(usize, 45), covered);
}

test "SQL original ordinary trigger declarations preserve supported catalog intents" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    // sql-1150 sql-1153 sql-1154 sql-1155 sql-1157: syntax admission alone
    // grants no catalog authority and is not execution/disposition evidence.
    for ([_][]const u8{ "sql-1150", "sql-1153", "sql-1154", "sql-1155", "sql-1157" }, 0..) |id, index| {
        var parsed = try compile(a, (try corpus.get(id)).sql, .{});
        defer parsed.deinit();
        const ddl = parsed.statement.catalog_ddl;
        try std.testing.expectEqual(.alter_schema, ddl.action);
        const syntax = ddl.trigger.?;
        const create = syntax.operation.create;
        try std.testing.expectEqualStrings("usage_records", syntax.table.table);
        try std.testing.expectEqualStrings("audit_usage", create.function.table);
        try std.testing.expectEqual(index == 0, create.timing == .after);
        try std.testing.expectEqual(index != 1, create.level == .row);
        try std.testing.expectEqual(index == 0 or index == 4, create.events.insert);
        try std.testing.expectEqual(index == 1, create.events.truncate);
        try std.testing.expectEqual(index == 2 or index == 3, create.events.update);
        try std.testing.expectEqual(index == 3, create.predicate != null);
        try std.testing.expectEqual(@as(usize, @intFromBool(index == 2)), create.update_columns.len);
        if (index == 2) try std.testing.expectEqualStrings("status", create.update_columns[0]);
        try std.testing.expectEqual(@as(usize, @intFromBool(index == 4)), create.arguments.len);
        if (index == 4) try std.testing.expectEqualStrings("audit-context", create.arguments[0]);
    }
}

test "compiler implicit projection aliases preserve clause and expression boundaries" {
    var implicit = try compile(std.testing.allocator, "SELECT id match FROM usage_records", .{});
    defer implicit.deinit();
    try std.testing.expectEqualStrings("match", implicit.statement.select.columns[0].alias.?);
    var quoted = try compile(std.testing.allocator, "SELECT id \"MixedCase\" FROM usage_records", .{});
    defer quoted.deinit();
    try std.testing.expectEqualStrings("MixedCase", quoted.statement.select.columns[0].alias.?);
    var explicit = try compile(std.testing.allocator, "SELECT id AS match FROM usage_records", .{});
    defer explicit.deinit();
    try std.testing.expectEqualStrings("match", explicit.statement.select.columns[0].alias.?);
    for ([_][]const u8{
        "SELECT id FROM usage_records WHERE id = 1",
        "SELECT id FROM usage_records GROUP BY id",
        "SELECT id FROM usage_records ORDER BY id",
        "SELECT id FROM usage_records LIMIT 2",
        "SELECT id, name FROM usage_records",
    }) |sql| {
        var statement = try compile(std.testing.allocator, sql, .{});
        defer statement.deinit();
        try std.testing.expect(statement.statement.select.columns[0].alias == null);
    }
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "SELECT id name extra FROM usage_records", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "SELECT id 42 FROM usage_records", .{}));
}

test "compiler incomplete catalog definitions report EOF and release partial allocations" {
    const Harness = struct {
        fn run(alloc: std.mem.Allocator, sql: []const u8) !void {
            var diagnostic: Diagnostic = .{};
            var compiled = compileDiagnostic(alloc, sql, .{}, &diagnostic) catch |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(error.InvalidSqlSyntax, err);
                try std.testing.expect(diagnostic.start <= sql.len and diagnostic.end <= sql.len);
                try std.testing.expect(diagnostic.message.len > 0);
                return;
            };
            defer compiled.deinit();
            return error.UnexpectedCatalogAdmission;
        }
    };
    for ([_][]const u8{
        "CREATE TABLE broken (",
        "CREATE TABLE broken (n bigint",
        "CREATE TABLE broken (n bigint NULL",
        "CREATE TABLE broken (n bigint CONSTRAINT only_name",
        "CREATE TABLE broken (n bigint CONSTRAINT only_name REFERENCES",
        "CREATE TABLE broken (n bigint PRIMARY KEY,",
        "CREATE TABLE broken (CONSTRAINT only_name",
    }) |sql| try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{sql});
}

test "compiler preserves PostgreSQL expression labels before relational lowering" {
    var operators = try compile(std.testing.allocator, "SELECT status ~ 'x', status ~* 'x', status !~ 'x', status !~* 'x' FROM usage_records", .{});
    defer operators.deinit();
    for (operators.statement.select.columns[0..2]) |projection| try std.testing.expectEqualStrings("?column?", projection.alias.?);
    for (operators.statement.select.columns[2..]) |projection| try std.testing.expect(projection.alias == null);
    var statement = try compile(std.testing.allocator, "SELECT lower(name), jsonb_typeof(metadata), CASE WHEN enabled THEN 1 ELSE 0 END, upper(name) AS display FROM usage_records", .{});
    defer statement.deinit();
    for (statement.statement.select.columns, [_][]const u8{ "lower", "jsonb_typeof", "case", "display" }) |projection, label| try std.testing.expectEqualStrings(label, projection.alias.?);
    var quoted = try compile(std.testing.allocator, "SELECT id AS \"isnull\" FROM usage_records WHERE status ISNULL AND email NOTNULL", .{});
    defer quoted.deinit();
    try std.testing.expectEqualStrings("isnull", quoted.statement.select.columns[0].alias.?);
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "SELECT id FROM usage_records WHERE status \"isnull\"", .{}));
}

test "compiler ordered-set inputs remain visible to ordinary scalar visitors" {
    var corpus = try @import("parity_fixtures.zig").Corpus.init(std.testing.allocator);
    defer corpus.deinit();
    for (560..567) |ordinal| {
        var id_buffer: [8]u8 = undefined;
        const case = try corpus.get(try std.fmt.bufPrint(&id_buffer, "sql-{d:0>4}", .{ordinal}));
        var compiled = try compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        const call = compiled.statement.select.columns[1].expression.?.call;
        try std.testing.expectEqual(@as(usize, 1), call.within_group.?.orders.len);
        try std.testing.expectEqual(@as(usize, if (ordinal == 560) 1 else 2), call.args.len);
        try std.testing.expectEqualStrings(if (ordinal == 560) "status" else "amount", call.args[call.args.len - 1].column);
        try std.testing.expectEqual(ordinal == 563 or ordinal == 564, call.within_group.?.orders[0].descending);
        if (ordinal == 562) try std.testing.expectEqual(false, call.within_group.?.orders[0].nulls_first.?);
        try std.testing.expectEqual(ordinal == 564, call.filter != null);
    }
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var compiled = try compile(alloc, "SELECT percentile_cont($1) WITHIN GROUP (ORDER BY x DESC NULLS FIRST) FILTER (WHERE flag) FROM t", .{});
            defer compiled.deinit();
            try std.testing.expectEqual(@as(u32, 1), compiled.parameter_count);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
    const nested = "SELECT mode() WITHIN GROUP (ORDER BY mode() WITHIN GROUP (ORDER BY mode() WITHIN GROUP (ORDER BY mode() WITHIN GROUP (ORDER BY 1))))";
    try std.testing.expectError(error.SqlLimitExceeded, compile(std.testing.allocator, nested, .{ .max_depth = 3 }));
}

test "compiler preserves keyword-named columns and quoted SQL-looking values" {
    var columns = try compile(std.testing.allocator, "SELECT count FROM t WHERE \"select\" = 'x''; DELETE FROM t; --'", .{});
    defer columns.deinit();
    try std.testing.expect(!columns.statement.select.count_all);
    try std.testing.expectEqualStrings("count", columns.statement.select.columns[0].field);
    try std.testing.expectEqualStrings("select", columns.statement.select.predicate.?.comparison.field);
    try std.testing.expectEqualStrings("x'; DELETE FROM t; --", columns.statement.select.predicate.?.comparison.value.string);
}

test "SQL COPY output retains format and read shape while guarding nonclient input" {
    for ([_][]const u8{
        "COPY usage_records (id, status) TO STDOUT WITH (FORMAT csv, FORCE_QUOTE *)",
        "COPY usage_records (id, status) TO STDOUT WITH (FORMAT text)",
        "COPY usage_records TO STDOUT WITH (FORMAT binary)",
        "COPY usage_records TO STDIN",
        "COPY (SELECT 1 AS n) TO STDOUT (FORMAT 'csv', HEADER on)",
        "COPY usage_records TO STDOUT (FORMAT text, HEADER 'false', NULL 'nil')",
    }) |sql| {
        var compiled = try compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(compiled.statement == .copy_to);
    }
    for ([_][]const u8{
        "COPY (DELETE FROM usage_records RETURNING *) TO STDOUT",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, sql, .{}));
    for ([_][]const u8{
        "COPY usage_records TO STDOUT (FORMAT binary, HEADER)",
        "COPY usage_records TO STDOUT (FORMAT text, QUOTE '\"')",
        "COPY usage_records TO STDOUT (FORMAT csv, DELIMITER '\"')",
        "COPY usage_records TO STDOUT (FORMAT text, FORMAT csv)",
        "COPY usage_records TO STDOUT (FORMAT csv, HEADER maybe)",
        "COPY usage_records TO STDOUT (FORMAT text, DELIMITER 'a')",
    }) |sql| try std.testing.expectError(error.SqlInvalidParameterValue, compile(std.testing.allocator, sql, .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "COPY usage_records TO STDOUT WITH", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "COPY usage_records TO STDOUT (HEADER", .{}));
    try std.testing.expectError(error.DuplicateSqlColumn, compile(std.testing.allocator, "COPY usage_records(id,id) TO STDOUT", .{}));
    try std.testing.expectError(error.DuplicateSqlColumn, compile(std.testing.allocator, "COPY usage_records TO STDOUT (FORMAT csv, FORCE_QUOTE(id,id))", .{}));
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var compiled = try compile(alloc, "COPY (SELECT $1::text AS a) TO STDOUT (FORMAT csv, NULL 'nil', FORCE_QUOTE(a))", .{});
            defer compiled.deinit();
            try std.testing.expectEqual(@as(u32, 1), compiled.parameter_count);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL compiler helper names are not a public function surface" {
    for ([_][]const u8{ "SELECT \"$array\"(1)", "SELECT \"$array_quantified\"(1, ARRAY[1], 99, TRUE)", "SELECT \"$validate\"(1)" }) |sql| {
        try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, sql, .{}));
    }
}

test "SQL incomplete value expressions report syntax errors" {
    for ([_][]const u8{ "SELECT", "SELECT 1 +", "SELECT (1 +)", "INSERT INTO items (_id) VALUES (", "UPDATE items SET n =" }) |sql| {
        try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    }
}

test "SQL search relations bind literal catalogs and explicit candidate limits" {
    for ([_][]const u8{
        "SELECT s._id FROM antfly_search('history',$1,50) AS s",
        "SELECT s._id FROM antfly_search('history',$1,limit => 50) AS s",
    }) |query| {
        var compiled = try compile(std.testing.allocator, query, .{});
        defer compiled.deinit();
        const source = compiled.statement.select.source.?.table;
        try std.testing.expectEqualStrings("history", source.name.table);
        try std.testing.expectEqualStrings("s", source.alias.?);
        try std.testing.expectEqual(@as(u32, 1), source.search.?.request.parameter);
        try std.testing.expectEqual(@as(i64, 50), source.search.?.limit.?.integer);
    }
    for ([_][]const u8{
        "SELECT * FROM antfly_search($1,$2)",
        "SELECT * FROM antfly_search('history',1)",
        "SELECT * FROM antfly_search('history','alpha',limit 50)",
    }) |query| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, query, .{}));
}

test "SQL DROP INDEX resolves catalog ownership with an optional ON clause" {
    for ([_][]const u8{ "DROP INDEX IF EXISTS recency", "DROP INDEX IF EXISTS recency;" }) |query| {
        var compiled = try compile(std.testing.allocator, query, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expect(ddl.conditional);
        try std.testing.expect(ddl.kind == .index);
        try std.testing.expectEqualStrings("recency", ddl.index_targets[0].table);
        try std.testing.expectEqualStrings("recency", ddl.schema_change.?.drop_index);
    }
    var scoped = try compile(std.testing.allocator, "DROP INDEX recency ON public.threads", .{});
    defer scoped.deinit();
    try std.testing.expectEqualStrings("threads", scoped.statement.catalog_ddl.name.table);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "CREATE INDEX recency", .{}));
}

test "SQL view DDL compiler owns qualified read intents and PostgreSQL lifecycle clauses" {
    var source = "CREATE OR REPLACE VIEW app.public.summary(record_id) WITH (security_invoker=true, security_barrier=false) AS WITH q AS (SELECT id FROM things) SELECT id FROM q;".*;
    var compiled = try compile(std.testing.allocator, &source, .{});
    defer compiled.deinit();
    @memset(&source, 'x');
    const ddl = compiled.statement.catalog_ddl;
    try std.testing.expectEqual(.view, ddl.kind);
    try std.testing.expectEqual(.create, ddl.action);
    try std.testing.expectEqualStrings("app", ddl.name.database.?);
    try std.testing.expectEqualStrings("public", ddl.name.namespace.?);
    try std.testing.expectEqualStrings("summary", ddl.name.table);
    const definition = ddl.view_definition.?;
    try std.testing.expect(definition.replace and definition.security_invoker and !definition.security_barrier);
    try std.testing.expectEqualStrings("record_id", definition.columns[0]);
    try std.testing.expectEqualStrings("WITH q AS (SELECT id FROM things) SELECT id FROM q", definition.query_sql);
    try std.testing.expectEqual(@as(usize, 1), definition.query.ctes.len);
    var rename = try compile(std.testing.allocator, "ALTER VIEW IF EXISTS public.summary RENAME TO renamed", .{});
    defer rename.deinit();
    try std.testing.expectEqual(.rename, rename.statement.catalog_ddl.action);
    try std.testing.expect(rename.statement.catalog_ddl.conditional);
    try std.testing.expectEqualStrings("renamed", rename.statement.catalog_ddl.new_name.?);
    var drop = try compile(std.testing.allocator, "DROP VIEW IF EXISTS public.renamed CASCADE", .{});
    defer drop.deinit();
    try std.testing.expectEqual(.drop, drop.statement.catalog_ddl.action);
    try std.testing.expect(drop.statement.catalog_ddl.conditional and drop.statement.catalog_ddl.cascade);
    try std.testing.expect(drop.statement.catalog_ddl.view_definition == null);
}

test "SQL view DDL compiler rejects nonexistent PostgreSQL grammar and writable parameterized bodies" {
    for ([_][]const u8{
        "CREATE VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE VIEW v AS UPDATE things SET id=1",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    try std.testing.expectError(error.SqlInvalidParameterValue, compile(std.testing.allocator, "CREATE VIEW v WITH (security_invoker=true, security_invoker=false) AS SELECT 1", .{}));
    try std.testing.expectError(error.InvalidSqlParameter, compile(std.testing.allocator, "CREATE VIEW v AS SELECT $1", .{}));
}

test "compiler leaves anonymous constraint identities for native admission" {
    var first = try compile(std.testing.allocator, "CREATE TABLE p1 (id TEXT PRIMARY KEY)", .{});
    defer first.deinit();
    try std.testing.expect(first.statement.create_table.constraints[0].generatedConstraintName() != null);
    try std.testing.expect(!first.statement.create_table.columns[0].nullable);
    var explicit = try compile(std.testing.allocator, "CREATE TABLE foo(id TEXT CONSTRAINT exact_name PRIMARY KEY)", .{});
    defer explicit.deinit();
    try std.testing.expect(explicit.statement.create_table.constraints[0].generatedConstraintName() == null);
    try std.testing.expectEqualStrings("exact_name", explicit.statement.create_table.constraints[0].add_unique.name);
    var table_key = try compile(std.testing.allocator, "CREATE TABLE foo(id TEXT, PRIMARY KEY(id))", .{});
    defer table_key.deinit();
    try std.testing.expect(!table_key.statement.create_table.columns[0].nullable);
}

test "SQL original PostgreSQL invalid grammar retains syntax diagnostics" {
    const ids = [_][]const u8{
        "sql-0021",
        "sql-0022",
        "sql-0023",
        "sql-0024",
        "sql-0025",
        "sql-0026",
        "sql-0027",
        "sql-0028",
        "sql-0029",
        "sql-0030",
        "sql-0031",
        "sql-0032",
        "sql-0033",
        "sql-0067",
        "sql-0354",
        "sql-0355",
        "sql-0682",
        "sql-0683",
        "sql-0684",
        "sql-0686",
        "sql-0687",
        "sql-0688",
        "sql-0689",
        "sql-0690",
        "sql-0691",
        "sql-0693",
        "sql-0694",
        "sql-0698",
        "sql-0846",
        "sql-0847",
        "sql-0848",
        "sql-0849",
        "sql-0850",
        "sql-0851",
        "sql-0852",
    };
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    var failures: usize = 0;
    for (ids) |id| {
        const original = try corpus.get(id);
        if (compile(a, original.sql, .{})) |value| {
            var owned = value;
            owned.deinit();
            std.debug.print("PG grammar {s}: unexpectedly compiled\n", .{id});
            failures += 1;
        } else |err| if (err != error.InvalidSqlSyntax) {
            std.debug.print("PG grammar {s}: expected InvalidSqlSyntax got {s}\n", .{ id, @errorName(err) });
            failures += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

test "compiler SQL COMMENT COLUMN binds quoted and qualified identity without schema mutation" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "COMMENT ON COLUMN usage_records.status IS 'application state'", "COMMENT ON COLUMN public.usage_records.status IS NULL", "COMMENT ON COLUMN appdb.public.usage_records.status IS ''", "COMMENT ON COLUMN \"usage_records\".\"status\" IS 'a ''quoted'' Ω'" }) |sql| {
        var compiled = try compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqualStrings("usage_records", compiled.statement.catalog_ddl.name.table);
        try std.testing.expectEqualStrings("status", compiled.statement.catalog_ddl.comment_column.?);
        try std.testing.expectEqual(@as(@FieldType(ast.CatalogDdl, "action"), .comment), compiled.statement.catalog_ddl.action);
        try std.testing.expect(compiled.statement.catalog_ddl.schema_change == null);
    }
}

test "SQL original FK NOT VALID retains independent historical validation intent" {
    const a = std.testing.allocator;
    var compiled = try compile(a, "ALTER TABLE usage_records ADD CONSTRAINT usage_records_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id) NOT VALID;", .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement.catalog_ddl.schema_change.?.add_foreign_key.not_valid);
    try std.testing.expectEqualStrings("usage_records_user_id_fkey", compiled.statement.catalog_ddl.schema_change.?.add_foreign_key.name);
}

test "compiler SQL COMMENT resource binds schema database and single quoted identifiers" {
    for ([_]struct { sql: []const u8, kind: @FieldType(ast.CatalogDdl, "kind"), name: []const u8 }{
        .{ .sql = "COMMENT ON SCHEMA public IS 'public schema';", .kind = .namespace, .name = "public" },
        .{ .sql = "COMMENT ON DATABASE appdb IS NULL", .kind = .database, .name = "appdb" },
        .{ .sql = "COMMENT ON SCHEMA \"scope.name\" IS 'a ''quoted'' Ω'", .kind = .namespace, .name = "scope.name" },
    }) |case| {
        var compiled = try compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(case.kind, ddl.kind);
        try std.testing.expectEqual(.comment, ddl.action);
        try std.testing.expectEqualStrings(case.name, ddl.name.table);
        try std.testing.expect(ddl.name.database == null and ddl.name.namespace == null and ddl.comment_column == null);
    }
    for ([_][]const u8{
        "COMMENT ON SCHEMA app.public IS 'x'",
        "COMMENT ON DATABASE app.public IS 'x'",
        "COMMENT ON SCHEMA public IS $1",
        "COMMENT ON DATABASE appdb IS lower('x')",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
}

test "SQL original multi action ALTER rejects invalid PERIOD grammar without reinterpreting identifiers" {
    // sql-0683: parse the entire original; a supported ADD COLUMN prefix is
    // neither executable by itself nor a reason to hide a later syntax error.
    var corpus = try @import("parity_fixtures.zig").Corpus.init(std.testing.allocator);
    defer corpus.deinit();
    const entry = try corpus.get("sql-0683");
    var diagnostic: Diagnostic = .{};
    try std.testing.expectError(error.InvalidSqlSyntax, compileDiagnostic(std.testing.allocator, entry.sql, .{}, &diagnostic));
    try std.testing.expectEqualStrings("PERIOD", entry.sql[diagnostic.start..diagnostic.end]);
    for ([_][]const u8{
        "ALTER TABLE t ADD COLUMN note text DEFAULT 'ADD PERIOD FOR x(a,b)', ADD COLUMN n integer",
        "ALTER TABLE t ADD COLUMN n integer CHECK (n > 0 /* ADD PERIOD FOR x(a,b) */), ADD COLUMN m integer",
        "ALTER TABLE t ADD COLUMN n integer, ADD COLUMN \"period\" text",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, sql, .{}));
}

test "SQL range temporal uniqueness retains its final column and rejects malformed clauses" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    var original = try compile(a, (try corpus.get("sql-0685")).sql, .{});
    defer original.deinit();
    const constraint = original.statement.create_table.constraints[0].add_unique;
    try std.testing.expectEqualStrings("valid_at", constraint.without_overlaps_column.?);
    try std.testing.expectEqual(@as(usize, 2), constraint.columns.len);
    var distinct = try compile(a, "CREATE TABLE t(id text,v numrange,UNIQUE(id,v),UNIQUE(id,v WITHOUT OVERLAPS))", .{});
    defer distinct.deinit();
    try std.testing.expectEqual(@as(usize, 2), distinct.statement.create_table.constraints.len);
    try std.testing.expect(distinct.statement.create_table.constraints[0].add_unique.without_overlaps_column == null);
    try std.testing.expectEqualStrings("v", distinct.statement.create_table.constraints[1].add_unique.without_overlaps_column.?);

    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE t (id text, v numrange, PRIMARY KEY(id,v WITHOUT))", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE t (id text, v numrange, PRIMARY KEY(id,v WITHOUT OVERLAPS,id))", .{}));
}

test "compiler preserves PostgreSQL cast column labels before lowering" {
    var statement = try compile(std.testing.allocator, "SELECT id::text, q.id::text::text, CAST(q.id AS text), lower(q.id)::text, q.id::text AS explicit_name FROM usage_records q", .{});
    defer statement.deinit();
    for (statement.statement.select.columns, [_][]const u8{ "id", "id", "id", "lower", "explicit_name" }) |projection, name|
        try std.testing.expectEqualStrings(name, projection.alias.?);
}

test "SQL owned sequence defaults parse serial aliases and identity options as private creation intent" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0318", "sql-0319", "sql-0320" }, 0..) |id, index| {
        const original = try corpus.get(id);
        var compiled = try compile(a, original.sql, .{});
        defer compiled.deinit();
        const table = compiled.statement.create_table;
        try std.testing.expectEqual(@as(usize, 2), table.columns.len);
        const column = table.columns[0];
        try std.testing.expectEqualStrings("id", column.name);
        try std.testing.expect(!column.nullable);
        try std.testing.expectEqual(@as(?@import("array/value.zig").ElementType, .int64), column.element_type);
        const intent = column.sequence orelse return error.MissingOwnedSequenceIntent;
        try std.testing.expectEqual(([_]@import("../system_catalog/column_sequences.zig").Generation{ .serial, .by_default, .always })[index], intent.generation);
        try std.testing.expectEqual(.unchanged, intent.options.owned_by);
        if (index == 2) {
            try std.testing.expectEqual(@as(?i64, 100), intent.options.start);
            try std.testing.expectEqual(@as(?i64, 10), intent.options.increment);
            try std.testing.expectEqual(@as(?u64, 4), intent.options.cache);
            try std.testing.expectEqual(@as(?bool, false), intent.options.cycle);
        }
    }
    for ([_][]const u8{ "smallserial", "serial2", "serial", "serial4", "bigserial", "serial8" }, 0..) |alias, index| {
        const text = try std.fmt.allocPrint(a, "CREATE TABLE t (id {s})", .{alias});
        defer a.free(text);
        var compiled = try compile(a, text, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(([_]@import("../system_catalog/sequences.zig").Integer{ .int16, .int32, .int64 })[index / 2], compiled.statement.create_table.columns[0].sequence.?.options.integer.?);
    }
    var stored = try compile(a, "CREATE TABLE t (id bigint NULL GENERATED ALWAYS AS (7) STORED)", .{});
    defer stored.deinit();
    try std.testing.expect(stored.statement.create_table.columns[0].sequence == null);
    try std.testing.expect(stored.statement.create_table.columns[0].nullable);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE t (id bigserial DEFAULT 7)", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE t (id bigserial NULL)", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE t (id bigint NULL GENERATED ALWAYS AS IDENTITY)", .{}));
}

test "compiler implicit INSERT budgets DEFAULT cells and rejects ragged rows" {
    try std.testing.expectError(error.SqlLimitExceeded, compile(std.testing.allocator, "INSERT INTO t VALUES(DEFAULT,DEFAULT,DEFAULT,DEFAULT)", .{ .max_nodes = 2 }));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "INSERT INTO t VALUES(1),(2,3)", .{}));
    var compiled = try compile(std.testing.allocator, "INSERT INTO t VALUES(DEFAULT),(DEFAULT)", .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement.insert.implicit_columns);
    try std.testing.expectEqual(@as(usize, 2), compiled.statement.insert.rows.len);
    try std.testing.expect(compiled.statement.insert.isDefault(0, 0));
    try std.testing.expect(compiled.statement.insert.isDefault(1, 0));
}

test "SQL COPY input advanced options retain owned column domains and PostgreSQL option failures" {
    const a = std.testing.allocator;
    var compiled = try compile(a, "COPY t(id,status,amount) FROM STDIN (FORMAT csv, HEADER match, FORCE_NULL(status), FORCE_NOT_NULL(status), DEFAULT 'n/a', ON_ERROR ignore, REJECT_LIMIT 10, LOG_VERBOSITY silent)", .{});
    defer compiled.deinit();
    const options = compiled.statement.copy_from.options;
    try std.testing.expect(options.header and options.header_match);
    try std.testing.expectEqualStrings("status", options.force_null_columns[0]);
    try std.testing.expectEqualStrings("n/a", options.default_string.?);
    try std.testing.expectEqual(.ignore, options.on_error);
    try std.testing.expectEqual(@as(?u64, 10), options.reject_limit);
    try std.testing.expectEqual(.silent, options.log_verbosity);
    for ([_][]const u8{
        "COPY t FROM STDIN (FORMAT csv, OIDS false)",
        "COPY t FROM STDIN (FORMAT binary, ON_ERROR ignore)",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, sql, .{}));
    for ([_][]const u8{
        "COPY t FROM STDIN (FORMAT text, FORCE_NULL(id))",
        "COPY t FROM STDIN (FORMAT csv, FORCE_QUOTE *)",
        "COPY t TO STDOUT (FORMAT csv, DEFAULT 'd')",
        "COPY t TO STDOUT (FORMAT csv, HEADER match)",
        "COPY t FROM STDIN (FORMAT csv, DEFAULT '')",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(a, sql, .{}));
    try std.testing.expectError(error.DuplicateSqlColumn, compile(a, "COPY t FROM STDIN (FORMAT csv, FORCE_NULL(id,id))", .{}));
    for ([_][]const u8{
        "COPY t TO STDOUT (ON_ERROR stop)",
        "COPY t TO STDOUT (FORMAT csv, FORCE_NULL(id))",
        "COPY t FROM STDIN (REJECT_LIMIT 1)",
        "COPY t FROM STDIN (ON_ERROR ignore, REJECT_LIMIT 0)",
    }) |sql| try std.testing.expectError(error.SqlInvalidParameterValue, compile(a, sql, .{}));
}

test "SQL relation population originals retain read producers persistence output names and publication options" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0351", "sql-0352", "sql-0353", "sql-0356", "sql-0357", "sql-0364", "sql-0365", "sql-0366", "sql-0367", "sql-0368", "sql-0567", "sql-0568", "sql-0569" }) |id| {
        const original = try corpus.get(id);
        var compiled = try compile(a, original.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.populate, ddl.action);
        const intent = ddl.population.?;
        try std.testing.expectEqualStrings(ddl.name.table, intent.name.table);
        if (std.mem.eql(u8, id, "sql-0356") or std.mem.eql(u8, id, "sql-0357")) {
            try std.testing.expectEqual(.refresh_materialized_view, intent.operation);
            try std.testing.expect(intent.query == null);
        } else try std.testing.expect(intent.query != null);
        if (std.mem.eql(u8, id, "sql-0357")) {
            try std.testing.expect(intent.concurrently);
            try std.testing.expect(!intent.with_data);
        }
        if (std.mem.eql(u8, id, "sql-0365")) try std.testing.expect(!intent.with_data);
        if (std.mem.eql(u8, id, "sql-0366") or std.mem.eql(u8, id, "sql-0367")) try std.testing.expect(intent.if_not_exists);
        if (std.mem.eql(u8, id, "sql-0367") or std.mem.eql(u8, id, "sql-0568")) try std.testing.expectEqual(.temporary, intent.persistence);
        if (std.mem.eql(u8, id, "sql-0368") or std.mem.eql(u8, id, "sql-0569")) try std.testing.expectEqual(.unlogged, intent.persistence);
        if (std.mem.eql(u8, id, "sql-0352")) {
            try std.testing.expectEqual(@as(usize, 2), intent.columns.len);
            try std.testing.expectEqualStrings("record_id", intent.columns[0]);
            try std.testing.expectEqualStrings("record_status", intent.columns[1]);
        }
    }
    for ([_][]const u8{ "sql-0358", "sql-0359" }) |id| {
        const original = try corpus.get(id);
        var compiled = try compile(a, original.sql, .{});
        defer compiled.deinit();
        try std.testing.expect(compiled.statement.catalog_ddl.materialized);
        try std.testing.expectEqual(.drop, compiled.statement.catalog_ddl.action);
    }
}

test "SQL relation population producer parsing isolates nested INTO and preserves typed source parameters" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "CREATE TABLE dst(x) AS SELECT $1::bigint WITH NO DATA",
        "CREATE TABLE dst AS WITH src AS (SELECT $1::bigint AS x) SELECT x FROM src",
        "WITH src AS (SELECT $1::bigint AS x) SELECT x INTO dst FROM src",
    }) |sql| {
        var compiled = try compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(@as(u32, 1), compiled.parameter_count);
        try std.testing.expect(compiled.statement.catalog_ddl.population.?.query != null);
    }
    for ([_][]const u8{
        "CREATE TABLE dst AS SELECT 1 INTO another",
        "CREATE MATERIALIZED VIEW dst AS SELECT 1 INTO another",
        "SELECT (SELECT 1 INTO another)",
    }) |sql| {
        if (compile(a, sql, .{})) |value| {
            var accepted = value;
            accepted.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }
    var materialized = try compile(a, "CREATE MATERIALIZED VIEW dst(a,b) AS SELECT 1,2 WITH NO DATA", .{});
    defer materialized.deinit();
    try std.testing.expectEqualStrings("SELECT 1,2", materialized.statement.catalog_ddl.population.?.query_sql.?);
}

test "SQL routine original declarations retain typed signatures names bodies and volatility" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0397", "sql-0398", "sql-0399", "sql-0400", "sql-0401", "sql-0402", "sql-0403", "sql-0404" }) |id| {
        const entry = try corpus.get(id);
        var compiled = try compile(a, entry.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(.function, compiled.statement.catalog_ddl.kind);
        const definition = compiled.statement.catalog_ddl.routine.?;
        try std.testing.expect(definition.arguments.len > 0);
        try std.testing.expect(std.mem.startsWith(u8, definition.body orelse return error.TestUnexpectedResult, "SELECT "));
        try std.testing.expectEqual(@as(u32, 0), compiled.parameter_count);
        if (std.mem.eql(u8, id, "sql-0397")) try std.testing.expectEqual(.immutable, definition.volatility);
        if (std.mem.eql(u8, id, "sql-0404")) try std.testing.expectEqualStrings("status_text", definition.arguments[0].name.?);
        if (std.mem.eql(u8, id, "sql-0401")) {
            try std.testing.expectEqual(@as(usize, 3), definition.arguments.len);
            try std.testing.expectEqual(.numeric, definition.result.?.element_type.?);
        }
    }
    var replacement = try compile(a, "CREATE OR REPLACE FUNCTION public.f(x bigint) RETURNS bigint LANGUAGE sql STRICT AS $$SELECT x+x$$", .{});
    defer replacement.deinit();
    const definition = replacement.statement.catalog_ddl.routine.?;
    try std.testing.expect(definition.replace and definition.strict);
    try std.testing.expectEqualStrings("public", replacement.statement.catalog_ddl.name.namespace.?);
    try std.testing.expectError(error.UnsupportedSqlShape, compile(a, "CREATE FUNCTION f(x bigint) RETURNS bigint LANGUAGE sql SECURITY DEFINER AS $$SELECT x$$", .{}));
}

test "compiler SQL callable comments retain exact overload identity without parsing annotation text" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "sql-0151", "sql-0152" }) |id| {
        var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
        defer corpus.deinit();
        var compiled = try compile(a, (try corpus.get(id)).sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(.comment, compiled.statement.catalog_ddl.action);
        try std.testing.expect(compiled.statement.catalog_ddl.routine_signature != null);
        try std.testing.expect(compiled.statement.catalog_ddl.comment_value != null);
    }
    var quoted = try compile(a, "COMMENT ON FUNCTION db.ns.\"f.x\"(numeric,text[]) IS 'a ''quoted'' Ω; -- payload'", .{});
    defer quoted.deinit();
    try std.testing.expectEqualStrings("f.x", quoted.statement.catalog_ddl.name.table);
    try std.testing.expectEqual(@as(usize, 2), quoted.statement.catalog_ddl.routine_signature.?.len);
    try std.testing.expectEqualStrings("a 'quoted' Ω; -- payload", quoted.statement.catalog_ddl.comment_value.?);
    for ([_][]const u8{ "COMMENT ON FUNCTION IF EXISTS f() IS 'x'", "COMMENT ON PROCEDURE p() CASCADE IS 'x'", "COMMENT ON FUNCTION f() RESTRICT IS 'x'", "COMMENT ON FUNCTION f() IS 12", "COMMENT ON FUNCTION f() IS $1" }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, sql, .{}));
}

test "compiler SQL original operator declarations retain signatures implementation and owned symbols" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0133", "sql-0134", "sql-0135" }, 0..) |id, ordinal| {
        var parsed = try compile(a, (try corpus.get(id)).sql, .{});
        defer parsed.deinit();
        const ddl = parsed.statement.catalog_ddl;
        try std.testing.expectEqual(.operator, ddl.kind);
        try std.testing.expectEqualStrings("===", ddl.name.table);
        try std.testing.expectEqual(@as(usize, 2), ddl.routine_signature.?.len);
        try std.testing.expectEqual(ordinal == 0, ddl.operator_function != null);
        try std.testing.expectEqual(ordinal == 2, ddl.conditional);
    }
    var qualified = try compile(a, "SELECT 'one' OPERATOR(public.===) 'one' AS same", .{});
    defer qualified.deinit();
    const expression = qualified.statement.select.columns[0].expression.?;
    try std.testing.expect(expression.call.operator);
    try std.testing.expectEqualStrings("public\x00===", expression.call.name);
}

test "compiler SQL original aggregate declarations retain typed transition state and retirement" {
    var corpus = try @import("parity_fixtures.zig").Corpus.init(std.testing.allocator);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0136", "sql-0137", "sql-0138" }, 0..) |identity, ordinal| {
        const original = try corpus.get(identity);
        var parsed = try compile(std.testing.allocator, original.sql, .{});
        defer parsed.deinit();
        const declared = parsed.statement.catalog_ddl;
        try std.testing.expectEqual(.aggregate, declared.kind);
        try std.testing.expectEqualStrings("first_value_text", declared.name.table);
        try std.testing.expectEqual(@as(usize, 1), declared.routine_signature.?.len);
        try std.testing.expectEqual(ast.ColumnType.string, declared.routine_signature.?[0].kind);
        if (ordinal == 0) {
            try std.testing.expectEqual(ast.ColumnType.string, declared.aggregate_definition.?.state.kind);
            try std.testing.expectEqualStrings("first_sfunc", declared.aggregate_definition.?.transition.table);
        } else try std.testing.expectEqual(ordinal == 2, declared.conditional);
    }
}

test "compiler SQL original casts retain database type pairs and conversion contexts" {
    const cases = [_][]const u8{
        "CREATE CAST (jsonb AS text) WITH FUNCTION jsonb_to_text(jsonb) AS ASSIGNMENT",
        "DROP CAST (jsonb AS text)",
        "DROP CAST IF EXISTS (jsonb AS text)",
        "CREATE CAST (jsonb AS text) WITH FUNCTION public.convert(jsonb,integer,boolean) AS IMPLICIT",
        "CREATE CAST (jsonb AS text) WITH INOUT",
    };
    for (cases, 0..) |sql, i| {
        var compiled = try compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.cast, ddl.kind);
        try std.testing.expectEqual(ast.ColumnType.json, ddl.cast_definition.?.source.kind);
        try std.testing.expectEqual(ast.ColumnType.string, ddl.cast_definition.?.target.kind);
        try std.testing.expectEqual(i == 2, ddl.conditional);
    }
}

test "compiler SQL named enum original declarations retain exact labels placement and retirement intent" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0096", "sql-0097", "sql-0098", "sql-0099", "sql-0100" }, 0..) |id, i| {
        const original = try corpus.get(id);
        var compiled = try compile(a, original.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.named_type, ddl.kind);
        try std.testing.expectEqualStrings("usage_status", ddl.name.table);
        if (i == 0) {
            try std.testing.expectEqual(@as(usize, 3), ddl.enum_definition.?.create.len);
            try std.testing.expectEqualStrings("queued", ddl.enum_definition.?.create[0]);
        } else if (i < 3) {
            try std.testing.expectEqualStrings("archived", ddl.enum_definition.?.add.label);
            try std.testing.expectEqual(i == 2, ddl.enum_definition.?.add.if_not_exists);
            if (i == 2) try std.testing.expectEqualStrings("done", ddl.enum_definition.?.add.placement.after);
        } else {
            try std.testing.expectEqual(.drop, ddl.action);
            try std.testing.expectEqual(i == 4, ddl.conditional);
            try std.testing.expectEqual(i == 4, ddl.cascade);
        }
    }
    var empty = try compile(a, "CREATE TYPE empty_enum AS ENUM ()", .{});
    defer empty.deinit();
    try std.testing.expectEqual(@as(usize, 0), empty.statement.catalog_ddl.enum_definition.?.create.len);
    var quoted = try compile(a, "CREATE TYPE public.\"Status\" AS ENUM ('','é','a''b')", .{});
    defer quoted.deinit();
    try std.testing.expectEqualStrings("Status", quoted.statement.catalog_ddl.name.table);
    try std.testing.expectEqualStrings("a'b", quoted.statement.catalog_ddl.enum_definition.?.create[2]);
}

test "SQL maintenance originals retain typed options columns and concurrency" {
    const a = std.testing.allocator;
    const cases = [_][]const u8{ "VACUUM usage_records", "VACUUM (FULL, VERBOSE, ANALYZE) usage_records", "ANALYZE usage_records", "ANALYZE VERBOSE usage_records (status, amount)", "REINDEX TABLE usage_records", "REINDEX INDEX CONCURRENTLY usage_records_status_idx" };
    for (cases, 0..) |sql, ordinal| {
        var compiled = try compile(a, sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.maintenance, ddl.action);
        const intent = ddl.maintenance.?;
        try std.testing.expectEqual(ordinal == 5, ddl.concurrently);
        try std.testing.expectEqual(ordinal == 1, intent.full);
        try std.testing.expectEqual(ordinal == 1 or ordinal == 3, intent.verbose);
        try std.testing.expectEqual(@as(usize, if (ordinal == 3) 2 else 0), intent.columns.len);
    }
}

test "compiler authorization originals preserve object membership and default privilege intent" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    const originals = [_][]const u8{ "sql-0332", "sql-0333", "sql-0334", "sql-0335", "sql-0336", "sql-0337", "sql-0338", "sql-0339", "sql-0340", "sql-0341", "sql-0342", "sql-0350" };
    for (originals, 0..) |id, i| {
        var prepared = try compile(a, (try corpus.get(id)).sql, .{});
        defer prepared.deinit();
        const ddl = prepared.statement.catalog_ddl;
        try std.testing.expectEqual(.role, ddl.kind);
        const intent = ddl.authorization.?;
        if (i < 10) try std.testing.expectEqual(@as(usize, if (i == 2 or i == 3 or i == 6) 2 else 1), intent.grantees.len);
        switch (i) {
            0 => {
                try std.testing.expectEqual(.tables, intent.scope);
                try std.testing.expectEqualStrings("usage_records", intent.tables[0].table);
                try std.testing.expectEqualSlices(@import("../system_catalog/privileges.zig").Privilege, &.{ .select, .insert }, intent.privileges);
            },
            1 => try std.testing.expectEqual(.revoke, intent.operation),
            2, 3 => {
                try std.testing.expectEqual(.roles, intent.scope);
                try std.testing.expectEqual(@as(usize, 2), intent.roles.len);
                try std.testing.expectEqual(i == 3, intent.option);
            },
            4 => try std.testing.expect(!intent.option_only),
            5 => {
                try std.testing.expect(intent.option_only and intent.cascade);
                try std.testing.expectEqual(.roles, intent.scope);
            },
            6, 7 => {
                try std.testing.expectEqual(.defaults, intent.scope);
                try std.testing.expectEqualStrings("app_owner", intent.default_owners[0]);
                try std.testing.expectEqualStrings("public", intent.schemas[0].table);
                try std.testing.expectEqual(i == 6, intent.option);
                try std.testing.expectEqual(i == 7, intent.option_only);
            },
            8, 9 => {
                try std.testing.expectEqual(.all_tables, intent.scope);
                try std.testing.expectEqualStrings("public", intent.schemas[0].table);
            },
            10 => try std.testing.expectEqual(.create_role, intent.operation),
            11 => try std.testing.expectEqual(.drop_role, intent.operation),
            else => unreachable,
        }
    }
}

test "compiler authorization rejects crossed options and owns identifiers through allocation failures" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "GRANT SELECT ON TABLE t TO r WITH ADMIN OPTION",
        "GRANT r TO s WITH GRANT OPTION",
        "REVOKE ADMIN OPTION FOR SELECT ON TABLE t FROM r",
        "REVOKE GRANT OPTION FOR r FROM s",
        "ALTER DEFAULT PRIVILEGES GRANT r TO s",
        "GRANT SELECT ON ALL TABLES t TO r",
        "GRANT SELECT ON TABLE t TO",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, sql, .{}));
    const Harness = struct {
        fn run(allocator: std.mem.Allocator) !void {
            var bytes: [256]u8 = undefined;
            const sql = try std.fmt.bufPrint(&bytes, "ALTER DEFAULT PRIVILEGES FOR ROLE \"Owner\" IN SCHEMA \"Scope\" GRANT SELECT, INSERT ON TABLES TO \"Writer\" WITH GRANT OPTION", .{});
            var prepared = try compile(allocator, sql, .{});
            defer prepared.deinit();
            @memset(sql, 'x');
            const intent = prepared.statement.catalog_ddl.authorization.?;
            try std.testing.expectEqualStrings("Owner", intent.default_owners[0]);
            try std.testing.expectEqualStrings("Scope", intent.schemas[0].table);
            try std.testing.expectEqualStrings("Writer", intent.grantees[0].role);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Harness.run, .{});
}

test "compiler authorization distinguishes PUBLIC from quoted role identities" {
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, role_name: ?[]const u8 }{
        .{ .sql = "GRANT SELECT ON TABLE t TO PUBLIC", .role_name = null },
        .{ .sql = "GRANT SELECT ON TABLE t TO \"PUBLIC\"", .role_name = "PUBLIC" },
        .{ .sql = "GRANT SELECT ON TABLE t TO \"public\"", .role_name = "public" },
        .{ .sql = "GRANT SELECT ON TABLE t TO \"Public\"", .role_name = "Public" },
    }) |input| {
        var prepared = try compile(a, input.sql, .{});
        defer prepared.deinit();
        const grantee = prepared.statement.catalog_ddl.authorization.?.grantees[0];
        if (input.role_name) |expected| try std.testing.expectEqualStrings(expected, grantee.role) else try std.testing.expectEqual(.public, grantee);
    }
    var role = try compile(a, "CREATE ROLE \"PUBLIC\"", .{});
    defer role.deinit();
    try std.testing.expectEqualStrings("PUBLIC", role.statement.catalog_ddl.authorization.?.roles[0]);
}

test "SQL named enum declarations retain qualified type intent until catalog binding" {
    var compiled = try compile(std.testing.allocator, "CREATE TABLE typed (id BIGINT PRIMARY KEY, state visibility, mirror public.\"Visibility\")", .{});
    defer compiled.deinit();
    const columns = compiled.statement.create_table.columns;
    try std.testing.expect(columns[0].named_type == null);
    try std.testing.expectEqual(.enumeration, columns[1].type);
    try std.testing.expectEqualStrings("visibility", columns[1].named_type.?.table);
    try std.testing.expect(columns[1].enum_view == null);
    try std.testing.expectEqualStrings("public", columns[2].named_type.?.namespace.?);
    try std.testing.expectEqualStrings("Visibility", columns[2].named_type.?.table);
    try std.testing.expectError(error.UnsupportedSqlExecution, @import("ddl_runtime.zig").createSchemaAlloc(std.testing.allocator, compiled.statement.create_table));
}

test "compiler SQL type annotations retain qualified names and literal payloads" {
    const a = std.testing.allocator;
    var statement = try compile(a, "COMMENT ON TYPE app.\"state.kind\" IS 'a ''quoted'' Ω; -- text'", .{});
    defer statement.deinit();
    const ddl = statement.statement.catalog_ddl;
    try std.testing.expectEqual(.named_type, ddl.kind);
    try std.testing.expectEqual(.comment, ddl.action);
    try std.testing.expectEqualStrings("app", ddl.name.namespace.?);
    try std.testing.expectEqualStrings("state.kind", ddl.name.table);
    try std.testing.expectEqualStrings("a 'quoted' Ω; -- text", ddl.comment_value.?);
    var removed = try compile(a, "COMMENT ON TYPE state IS NULL", .{});
    defer removed.deinit();
    try std.testing.expect(removed.statement.catalog_ddl.comment_value == null);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "COMMENT ON TYPE state IS 42", .{}));
}

test "SQL domain originals retain complete typed declarations and lifecycle intents" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0150", "sql-0306", "sql-0307", "sql-0308", "sql-0309", "sql-0310" }) |id| {
        const original = try corpus.get(id);
        var compiled = try compile(a, original.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.named_type, ddl.kind);
        try std.testing.expectEqual(.domain, ddl.named_type_kind);
        try std.testing.expectEqual(@as(u32, 0), compiled.parameter_count);
        if (std.mem.eql(u8, id, "sql-0306")) {
            const definition = ddl.domain_definition.?.create;
            try std.testing.expectEqual(.numeric, definition.base.element_type.?);
            try std.testing.expectEqual(@as(usize, 1), definition.checks.len);
            try std.testing.expect(definition.checks[0].expression.* == .binary);
        } else if (std.mem.eql(u8, id, "sql-0307")) {
            try std.testing.expect(!ddl.domain_definition.?.create.base.nullable);
            try std.testing.expectEqualStrings("queued", ddl.domain_definition.?.create.base.default_expression.?.literal.string);
        } else if (std.mem.eql(u8, id, "sql-0308")) {
            try std.testing.expect(ddl.domain_definition.?.set_not_null);
        } else if (std.mem.eql(u8, id, "sql-0310")) {
            try std.testing.expect(ddl.conditional and ddl.cascade);
        } else if (std.mem.eql(u8, id, "sql-0150")) {
            try std.testing.expectEqualStrings("status domain", ddl.comment_value.?);
        }
    }
}

test "SQL domain alteration parsing retains NOT VALID default and constraint distinctions" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "ALTER DOMAIN public.amount ADD CONSTRAINT bounded CHECK (VALUE < 100) NOT VALID",
        "ALTER DOMAIN public.amount VALIDATE CONSTRAINT bounded",
        "ALTER DOMAIN public.amount DROP CONSTRAINT IF EXISTS bounded CASCADE",
        "ALTER DOMAIN public.amount SET DEFAULT NULL",
        "ALTER DOMAIN public.amount DROP DEFAULT",
        "ALTER DOMAIN public.amount DROP NOT NULL",
        "CREATE DOMAIN public.child AS public.parent CHECK (VALUE IS NOT NULL)",
    }, 0..) |sql, index| {
        var compiled = try compile(a, sql, .{});
        defer compiled.deinit();
        const definition = compiled.statement.catalog_ddl.domain_definition.?;
        switch (index) {
            0 => try std.testing.expect(definition.add_check.not_valid),
            1 => try std.testing.expectEqualStrings("bounded", definition.validate_check),
            2 => try std.testing.expect(definition.drop_check.if_exists and definition.drop_check.cascade),
            3 => try std.testing.expect(definition.set_default != null),
            4 => try std.testing.expect(definition.set_default == null),
            5 => try std.testing.expect(!definition.set_not_null),
            6 => try std.testing.expectEqualStrings("parent", definition.create.base.named_type.?.table),
            else => unreachable,
        }
    }
    try std.testing.expectError(error.UnsupportedSqlShape, compile(a, "CREATE DOMAIN invalid AS text DEFAULT $1", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE DOMAIN invalid AS text NOT NULL NULL", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE DOMAIN invalid AS text CHECK (VALUE IS NOT NULL) NOT VALID", .{}));
}

test "SQL prepared transaction commands retain exact literal GIDs independently of statement preparation" {
    const cases = .{
        .{ "PREPARE TRANSACTION 'usage_batch';", ast.PreparedTransaction{ .action = .prepare, .gid = "usage_batch" } },
        .{ "COMMIT PREPARED 'usage_batch';", ast.PreparedTransaction{ .action = .commit, .gid = "usage_batch" } },
        .{ "ROLLBACK PREPARED '';", ast.PreparedTransaction{ .action = .rollback, .gid = "" } },
        .{ "PREPARE TRANSACTION 'a''b';", ast.PreparedTransaction{ .action = .prepare, .gid = "a'b" } },
    };
    inline for (cases) |item| {
        var compiled = try compile(std.testing.allocator, item[0], .{});
        defer compiled.deinit();
        try std.testing.expectEqualDeep(item[1], compiled.statement.prepared_transaction);
        try std.testing.expectEqual(@as(u32, 0), compiled.parameter_count);
    }
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "PREPARE TRANSACTION $1", .{}));
}

test "SQL LIKE declarations preserve ordered sources complete options and original identity" {
    const a = std.testing.allocator;
    var original = try compile(a, "CREATE TABLE usage_records_copy (LIKE usage_records INCLUDING ALL)", .{});
    defer original.deinit();
    const declaration = original.statement.create_table;
    try std.testing.expectEqual(@as(usize, 0), declaration.columns.len);
    try std.testing.expectEqual(@as(usize, 1), declaration.like_tables.len);
    try std.testing.expectEqualStrings("usage_records", declaration.like_tables[0].source.table);
    inline for (comptime std.meta.tags(ast.LikeOption)) |option| try std.testing.expect(@field(declaration.like_tables[0].options, @tagName(option)));
    var mixed = try compile(a, "CREATE TABLE copy (prefix bigint, LIKE public.source INCLUDING ALL EXCLUDING DEFAULTS EXCLUDING INDEXES, suffix text, LIKE other INCLUDING IDENTITY, PRIMARY KEY (source_id))", .{});
    defer mixed.deinit();
    const clauses = mixed.statement.create_table.like_tables;
    try std.testing.expectEqual(@as(usize, 2), clauses.len);
    try std.testing.expectEqual(@as(usize, 1), clauses[0].column_offset);
    try std.testing.expectEqual(@as(usize, 2), clauses[1].column_offset);
    try std.testing.expectEqualStrings("public", clauses[0].source.namespace.?);
    try std.testing.expect(!clauses[0].options.defaults and !clauses[0].options.indexes and clauses[0].options.constraints);
    try std.testing.expect(clauses[1].options.identity and !clauses[1].options.defaults);
    var last = try compile(a, "CREATE TABLE copy (LIKE source INCLUDING ALL EXCLUDING ALL INCLUDING DEFAULTS)", .{});
    defer last.deinit();
    const flags = last.statement.create_table.like_tables[0].options;
    inline for (comptime std.meta.tags(ast.LikeOption)) |option| try std.testing.expectEqual(option == .defaults, @field(flags, @tagName(option)));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE copy (LIKE source INCLUDING unknown)", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE TABLE copy (LIKE source INCLUDING \"INDEXES\")", .{}));
}

test "compiler SQL COMMENT index and constraint bind original identities qualified paths and null without schema mutation" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0144", "sql-0145" }) |id| {
        var compiled = try compile(a, (try corpus.get(id)).sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.comment, ddl.action);
        try std.testing.expect(ddl.schema_change == null and ddl.comment_column == null);
        const key = ddl.comment_object.?;
        if (key.kind == .constraint) {
            try std.testing.expectEqualStrings("usage_records", ddl.name.table);
            try std.testing.expectEqualStrings("usage_records_status_check", key.name);
        } else {
            try std.testing.expectEqualStrings("usage_records_status_idx", ddl.name.table);
            try std.testing.expectEqualStrings(ddl.name.table, key.name);
        }
    }
    var quoted = try compile(a, "COMMENT ON CONSTRAINT \"c Ω\" ON db.public.\"quoted table\" IS NULL", .{});
    defer quoted.deinit();
    try std.testing.expectEqualStrings("c Ω", quoted.statement.catalog_ddl.comment_object.?.name);
    try std.testing.expectEqualStrings("db", quoted.statement.catalog_ddl.name.database.?);
    try std.testing.expect(quoted.statement.catalog_ddl.comment_value == null);
    var indexed = try compile(a, "COMMENT ON INDEX db.public.\"idx Ω\" IS 'quoted '' Ω'", .{});
    defer indexed.deinit();
    try std.testing.expectEqualStrings("idx Ω", indexed.statement.catalog_ddl.comment_object.?.name);
    try std.testing.expectEqualStrings("quoted ' Ω", indexed.statement.catalog_ddl.comment_value.?);
}

test "SQL GIN original declarations retain operator classes and reject PostgreSQL INCLUDE" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0719", "sql-0721" }) |id| {
        var compiled = try compile(a, (try corpus.get(id)).sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.gin, ddl.native_index.?.method);
        try std.testing.expectEqualStrings("usage_records", ddl.index_table.?.table);
        try std.testing.expect(ddl.schema_change == null);
        try std.testing.expectEqual(if (std.mem.eql(u8, id, "sql-0719")) ast.NativeIndex.OperatorClass.jsonb_path_ops else .array_ops, ddl.native_index.?.operator_class.?);
    }
    try std.testing.expectError(error.UnsupportedSqlShape, compile(a, (try corpus.get("sql-0720")).sql, .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(a, "CREATE UNIQUE INDEX x ON usage_records USING gin(tags array_ops)", .{}));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(a, "CREATE INDEX x ON usage_records USING gin(tags nonexistent_ops)", .{}));
}

test "SQL native index original full-text declarations retain typed intent and reject unsupported options" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0696", "sql-0697" }) |id| {
        const original = try corpus.get(id);
        var compiled = try compile(a, original.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expect(ddl.kind == .index and ddl.action == .create);
        try std.testing.expect(ddl.schema_change == null);
        try std.testing.expectEqualStrings("usage_records", ddl.index_table.?.table);
        try std.testing.expectEqualStrings("status", ddl.native_index.?.field);
        try std.testing.expectEqualStrings("standard", ddl.native_index.?.analyzer);
    }
    for ([_][]const u8{
        "CREATE INDEX i ON t USING antfly_full_text (body) WITH (backend='lucene')",
        "CREATE INDEX i ON t USING antfly_full_text (body) WITH (highlight='true')",
        "CREATE UNIQUE INDEX i ON t USING antfly_full_text (body)",
        "CREATE INDEX i ON t USING antfly_full_text (body) WITH (scoring='tfidf')",
    }) |sql| try std.testing.expectError(error.UnsupportedSqlShape, compile(a, sql, .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE INDEX i ON t USING antfly_full_text (body) WITH (analyzer='standard',analyzer='standard')", .{}));
    // GIN originals are qualified by the dedicated test above. BRIN remains
    // unavailable; retain its guard without contradicting supported methods.
    try std.testing.expectError(error.UnsupportedSqlShape, compile(a, (try corpus.get("sql-0720")).sql, .{}));
}

test "SQL statement effect CTE compiler preserves PostgreSQL producer shapes and read fast path" {
    const a = std.testing.allocator;
    const fixture = try std.json.parseFromSlice(std.json.Value, a, @embedFile("fixtures/sql_mutation_cte_reference.json"), .{});
    defer fixture.deinit();
    var count: usize = 0;
    for (fixture.value.object.get("entries").?.array.items) |entry| {
        const name = entry.object.get("name").?.string;
        const statement = entry.object.get("sql").?.string;
        if (std.mem.eql(u8, name, "nested_write")) {
            try std.testing.expectError(error.UnsupportedSqlShape, compile(a, statement, .{}));
            continue;
        }
        var result = try compile(a, statement, .{});
        defer result.deinit();
        try std.testing.expect(result.statement == .effect_block);
        try std.testing.expect(result.statement.effect_block.definitions.len != 0);
        if (std.mem.eql(u8, name, "original_merge_double_write")) {
            const block = result.statement.effect_block;
            try std.testing.expectEqualStrings("sql-0015", entry.object.get("id").?.string);
            try std.testing.expectEqualStrings("usage_records", block.definitions[0].body.mutation.update.table.table);
            try std.testing.expect(block.statement.* == .merge);
        }
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 76), count);
    var read = try compile(a, "WITH x AS (SELECT 1 AS id) SELECT id FROM x", .{});
    defer read.deinit();
    try std.testing.expect(read.statement == .select);
    try std.testing.expectEqual(@as(usize, 1), read.statement.select.ctes.len);
}

test "SQL statement effect CTE compiler shares parameter and write-version classification" {
    var result = try compile(std.testing.allocator, "WITH x AS (UPDATE t SET v=$1 WHERE id=$2 RETURNING _version) SELECT * FROM x WHERE _version=$3", .{});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 3), result.parameter_count);
    try std.testing.expect(ast.returningWriteVersion(result.statement));
    try std.testing.expectError(error.UnsupportedSqlShape, compile(std.testing.allocator, "SELECT * FROM (WITH x AS (DELETE FROM t RETURNING id) SELECT * FROM x) q", .{}));
}

test "SQL statement effect CTE binds typed slots without fabricated tables and requires native staged publication" {
    const Fixture = struct {
        writes: usize = 0,
        cuts: usize = 0,
        fn resolve(_: *anyopaque, _: std.mem.Allocator, name: ast.Name, _: @import("catalog.zig").Action) !@import("catalog.zig").Table {
            if (!std.mem.eql(u8, name.table, "t")) return error.UnexpectedCteCatalogLookup;
            return .{ .id = 1, .physical_name = "t", .schema_version = 1, .storage_mode = .relational, .columns = &.{
                .{ .name = "id", .path = "id", .type = .string },
                .{ .name = "v", .path = "v", .type = .integer },
            } };
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: @import("catalog.zig").Table, _: @import("catalog.zig").Scan) !@import("catalog.zig").Page {
            return error.UnexpectedCteRead;
        }
        fn cut(raw: *anyopaque, _: std.mem.Allocator, _: []const @import("catalog.zig").StatementScan) !@import("catalog.zig").StatementRead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.cuts += 1;
            return error.UnexpectedCteRead;
        }
        fn mutate(raw: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: @import("catalog.zig").Table, _: []const @import("catalog.zig").Mutation) !@import("catalog.zig").MutationOutcome {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.writes += 1;
            return error.UnexpectedCteMutation;
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    const backend: @import("catalog.zig").Backend = .{ .ptr = &fixture, .atomic_statement_read_set = true, .vtable = &.{ .resolve = Fixture.resolve, .scan = Fixture.scan, .open_statement = Fixture.cut, .mutate = Fixture.mutate, .checkpoint = Fixture.checkpoint } };
    var compiled = try compile(a, "WITH changed AS (UPDATE t SET v=2 RETURNING id,v) SELECT id,v FROM changed", .{});
    defer compiled.deinit();
    var description = try @import("describe.zig").describe(a, backend, &compiled, &.{});
    defer description.deinit();
    try std.testing.expect(description.binding.table == null);
    try std.testing.expectEqualStrings("v", description.binding.columns[1].name);
    try std.testing.expectEqual(ast.ColumnType.integer, description.binding.columns[1].type);
    try std.testing.expectEqual(@import("catalog.zig").Action.read_write, description.binding.action);
    try std.testing.expectError(error.SqlStatementSnapshotRequired, @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{}));
    try std.testing.expectEqual(@as(usize, 0), fixture.cuts);
    try std.testing.expectEqual(@as(usize, 0), fixture.writes);
}

test "SQL statement effect CTE transports share mutation admission classification" {
    for ([_]struct { sql: []const u8, writing: bool }{
        .{ .sql = "WITH changed AS (UPDATE things SET id=1 RETURNING id) SELECT id FROM changed", .writing = true },
        .{ .sql = "WITH rows AS (SELECT 1 AS id) SELECT id FROM rows", .writing = false },
        .{ .sql = "SELECT 1", .writing = false },
        .{ .sql = "INSERT INTO things(id) VALUES(1)", .writing = true },
        .{ .sql = "BEGIN", .writing = true },
    }) |case| {
        var compiled = try compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(case.writing, compiled.statement.requiresWriteAdmission());
    }
}

test "SQL locking originals retain every table mode row target and wait policy" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0080", "sql-0081" }, 0..) |id, index| {
        var parsed = try compile(a, (try corpus.get(id)).sql, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.statement == .lock_table);
        const value = parsed.statement.lock_table;
        try std.testing.expectEqual(index + 1, value.targets.len);
        const expected_mode: @FieldType(ast.TableLock, "mode") = if (index == 0) .access_exclusive else .share_row_exclusive;
        try std.testing.expectEqual(expected_mode, value.mode);
        try std.testing.expectEqual(ast.LockWait.block, value.wait);
        try std.testing.expect(parsed.statement.requiresWriteAdmission());
    }
    const modes = [_]@FieldType(ast.RowLockClause, "mode"){ .update, .no_key_update, .update, .share, .key_share };
    for ([_][]const u8{ "sql-0173", "sql-0433", "sql-0434", "sql-0435", "sql-0436" }, modes, 0..) |id, mode, index| {
        var parsed = try compile(a, (try corpus.get(id)).sql, .{});
        defer parsed.deinit();
        const query = parsed.statement.select;
        try std.testing.expect(query.locking != null);
        try std.testing.expectEqual(@as(usize, 1), query.locking.?.clauses.len);
        const clause = query.locking.?.clauses[0];
        try std.testing.expectEqual(mode, clause.mode);
        try std.testing.expectEqual(if (index == 0) ast.LockWait.skip_locked else if (index == 2) ast.LockWait.nowait else .block, clause.wait);
        if (index == 0) try std.testing.expectEqualStrings("u", clause.relations[0]);
        try std.testing.expect(parsed.statement.requiresWriteAdmission());
    }
    inline for (.{ "ACCESS SHARE", "ROW SHARE", "ROW EXCLUSIVE", "SHARE UPDATE EXCLUSIVE", "SHARE", "SHARE ROW EXCLUSIVE", "EXCLUSIVE", "ACCESS EXCLUSIVE" }, 0..) |mode, ordinal| {
        var parsed = try compile(a, "LOCK TABLE ONLY a, b IN " ++ mode ++ " MODE NOWAIT", .{});
        defer parsed.deinit();
        try std.testing.expectEqual(ordinal, @backingInt(parsed.statement.lock_table.mode));
        try std.testing.expect(parsed.statement.lock_table.targets[0].only);
        try std.testing.expectEqual(ast.LockWait.nowait, parsed.statement.lock_table.wait);
    }
    var combined = try compile(a, "SELECT a.id FROM a JOIN b ON a.id=b.id FOR UPDATE OF a SKIP LOCKED LIMIT 1 FOR SHARE OF b NOWAIT", .{});
    defer combined.deinit();
    try std.testing.expectEqual(@as(usize, 2), combined.statement.select.locking.?.clauses.len);
    for ([_][]const u8{
        "LOCK TABLE a IN ACCESS SHARE",            "LOCK TABLE a SKIP LOCKED",        "LOCK TABLE ONLY a*",
        "SELECT id FROM a FOR NO UPDATE",          "SELECT id FROM a FOR KEY UPDATE", "SELECT id FROM a FOR SHARE NOWAIT SKIP LOCKED",
        "SELECT id FROM a FOR UPDATE OF public.a",
    }) |text| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, text, .{}));
}

test "SQL locking admission retains nested row effects through CTE derived and EXPLAIN boundaries" {
    for ([_][]const u8{
        "SELECT id FROM usage_records FOR UPDATE",
        "SELECT x.id FROM (SELECT id FROM usage_records FOR SHARE) AS x",
        "WITH locked AS (SELECT id FROM usage_records FOR KEY SHARE) SELECT id FROM locked",
        "EXPLAIN (ANALYZE) SELECT id FROM usage_records FOR NO KEY UPDATE",
    }) |sql| {
        var compiled = try compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(compiled.uses_row_locks);
        try std.testing.expect(compiled.requiresWriteAdmission());
    }
    var inspected = try compile(std.testing.allocator, "EXPLAIN SELECT id FROM usage_records FOR UPDATE", .{});
    defer inspected.deinit();
    try std.testing.expect(inspected.uses_row_locks);
    try std.testing.expect(!inspected.requiresWriteAdmission());
}

test "compiler SQL notifications preserve original channels payloads and PostgreSQL utility grammar" {
    const examples = [_]struct { sql: []const u8, command: ast.notifications.Command }{
        .{ .sql = "LISTEN usage_events", .command = .{ .listen = "usage_events" } },
        .{ .sql = "NOTIFY usage_events, 'updated'", .command = .{ .notify = .{ .channel = "usage_events", .payload = "updated" } } },
        .{ .sql = "UNLISTEN usage_events", .command = .{ .unlisten = "usage_events" } },
        .{ .sql = "NOTIFY usage_events", .command = .{ .notify = .{ .channel = "usage_events" } } },
        .{ .sql = "UNLISTEN *", .command = .unlisten_all },
        .{ .sql = "LISTEN \"Case Sensitive\"", .command = .{ .listen = "Case Sensitive" } },
    };
    for (examples) |example| {
        var compiled = try compile(std.testing.allocator, example.sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqualDeep(example.command, compiled.statement.notification);
        try std.testing.expect(compiled.requiresWriteAdmission());
    }
    for ([_][]const u8{ "LISTEN", "NOTIFY x, 123", "NOTIFY x, $1", "LISTEN x.y", "UNLISTEN x,y" }) |sql| {
        try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, sql, .{}));
    }
}

test "compiler SQL database defaults preserve original scope and share bounded role default syntax" {
    var corpus = try @import("parity_fixtures.zig").Corpus.init(std.testing.allocator);
    defer corpus.deinit();
    const original = try corpus.get("sql-0107");
    var parsed = try compile(std.testing.allocator, original.sql, .{});
    defer parsed.deinit();
    const ddl = parsed.statement.catalog_ddl;
    try std.testing.expectEqual(.database, ddl.kind);
    try std.testing.expectEqual(.setting_default, ddl.action);
    try std.testing.expectEqualStrings("tenant_ops", ddl.name.table);
    try std.testing.expectEqualStrings("UTC", ddl.setting_default.?.value.?.string);
    var quoted = try compile(std.testing.allocator, "ALTER DATABASE tenant_ops RESET \"all\"", .{});
    defer quoted.deinit();
    try std.testing.expect(!quoted.statement.catalog_ddl.setting_default.?.all);
    var tablespace = try compile(std.testing.allocator, "ALTER DATABASE tenant_ops SET TABLESPACE fastspace", .{});
    defer tablespace.deinit();
    try std.testing.expectEqual(.set_tablespace, tablespace.statement.catalog_ddl.action);

    for ([_][]const u8{ "ALTER DATABASE tenant_ops RESET timezone", "ALTER DATABASE tenant_ops RESET ALL", "ALTER DATABASE tenant_ops SET timezone TO UTC", "ALTER DATABASE tenant_ops SET timezone = DEFAULT", "ALTER DATABASE tenant_ops SET app.mode = 'strict'" }) |sql| {
        var command = try compile(std.testing.allocator, sql, .{});
        defer command.deinit();
        try std.testing.expectEqual(.database, command.statement.catalog_ddl.kind);
        try std.testing.expectEqual(.setting_default, command.statement.catalog_ddl.action);
    }
    for ([_][]const u8{ "ALTER DATABASE tenant_ops SET app.mode = $1", "ALTER DATABASE tenant_ops SET app.mode = NULL", "ALTER DATABASE tenant_ops SET app.mode = 'ok'; SELECT 1" }) |sql| {
        if (compile(std.testing.allocator, sql, .{})) |value| {
            var unexpected = value;
            unexpected.deinit();
            return error.ExpectedDatabaseDefaultSyntaxRejection;
        } else |_| {}
    }
}

test "SQL COPY server targets retain owned producer identity and direction" {
    for ([_][]const u8{ "COPY usage_records FROM PROGRAM 'cat'", "COPY usage_records TO '/tmp/rows'", "COPY usage_records TO PROGRAM 'cat'" }) |sql| {
        var compiled = try compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        const target = switch (compiled.statement) {
            .copy_to => |value_| value_.target,
            .copy_from => |value_| value_.target,
            else => null,
        };
        try std.testing.expect(target != null);
    }
}

test "compiler database DROP preserves FORCE without accepting unknown or duplicate options" {
    const a = std.testing.allocator;
    var ordinary = try compile(a, "DROP DATABASE tenant_ops", .{});
    defer ordinary.deinit();
    try std.testing.expect(!ordinary.statement.catalog_ddl.force);
    var force = try compile(a, "DROP DATABASE IF EXISTS tenant_ops WITH (FORCE)", .{});
    defer force.deinit();
    try std.testing.expect(force.statement.catalog_ddl.force and force.statement.catalog_ddl.conditional);
    for ([_][]const u8{ "DROP DATABASE tenant_ops WITH (unknown)", "DROP DATABASE tenant_ops WITH (FORCE, FORCE)", "DROP DATABASE tenant_ops WITH (FORCE true)", "DROP SCHEMA tenant_ops WITH (FORCE)" }) |sql| {
        if (compile(a, sql, .{})) |parsed_| {
            var parsed = parsed_;
            parsed.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }
}

test "compiler original canonical MATCH retains native graph aliases before SQL projection and pagination" {
    var corpus = try @import("parity_fixtures.zig").Corpus.init(std.testing.allocator);
    defer corpus.deinit();
    var compiled = try compile(std.testing.allocator, (try corpus.get("sql-1209")).sql, .{});
    defer compiled.deinit();
    const select = compiled.statement.select;
    const graph = select.source.?.table.graph_search.?;
    try std.testing.expectEqualStrings("usage_records", select.source.?.table.name.table);
    try std.testing.expectEqualStrings("docs_edge_graph", graph.index);
    try std.testing.expectEqualStrings("doc:root", graph.start.string);
    try std.testing.expectEqualStrings("doc", graph.aliases[0]);
    try std.testing.expectEqualStrings("target", graph.aliases[1]);
    try std.testing.expectEqualStrings("cites", graph.edge_types[0]);
    var mixed = try compile(std.testing.allocator, "SELECT * FROM antfly.graph_match(table_name=>'t',index=>'g',start=>'r',pattern=>'(A)-[:Cites]->(B)',return=>'B')", .{});
    defer mixed.deinit();
    const native = mixed.statement.select.source.?.table.graph_search.?;
    try std.testing.expectEqualStrings("A", native.aliases[0]);
    try std.testing.expectEqualStrings("B", native.hit_alias.?);
    try std.testing.expectEqualStrings("Cites", native.edge_types[0]);
    try std.testing.expectEqualStrings("source_id", select.columns[0].alias.?);
    try std.testing.expectEqualStrings("target_id", select.columns[1].alias.?);
    try std.testing.expectEqualStrings("target\x00depth", select.order_by[0].field);
    try std.testing.expectEqual(@as(i64, 5), select.limit.?.integer);
}

test "SQL native graph table function preserves typed hit relation through CTE and inline joins" {
    const cte = "WITH gm AS (SELECT * FROM antfly.graph_match(table_name => 'usage_records', index => 'docs_edge_graph', start => 'doc:root', pattern => '(a)-[:cites]->(b)', return => 'b')) SELECT d.id AS doc_id, gm.score AS graph_score FROM usage_records AS d JOIN gm ON d.id = gm.id WHERE gm.graph_name = 'graph_match' ORDER BY graph_score DESC LIMIT 5";
    var compiled = try compile(std.testing.allocator, cte, .{});
    defer compiled.deinit();
    const graph = compiled.statement.select.ctes[0].query.source.?.table.graph_search.?;
    try std.testing.expectEqualStrings("b", graph.hit_alias.?);
    try std.testing.expectEqualStrings("docs_edge_graph", graph.index);
    try std.testing.expectEqualStrings("doc:root", graph.start.string);
    try std.testing.expectEqualStrings("cites", graph.edge_types[0]);
    var standalone = try compile(std.testing.allocator, "SELECT * FROM antfly.graph_match(return => 'b',pattern => '(a)-[:cites]->(b)',start => $1,index => 'docs_edge_graph',table_name => 'usage_records') AS gm", .{});
    defer standalone.deinit();
    try std.testing.expectEqual(@as(u32, 1), standalone.parameter_count);
    try std.testing.expectEqualStrings("gm", standalone.statement.select.source.?.table.alias.?);
    try std.testing.expect(standalone.statement.select.source.?.table.graph_search.?.start == .parameter);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "SELECT * FROM antfly.graph_match(table_name=>'t',index=>'g',start=>'r',pattern=>'(a)-[:cites]->(b) trailing',return=>'b')", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "SELECT * FROM antfly.graph_match(table_name=>'t',index=>'g',start=>'r',pattern=>'(a)-[:cites]->(b)',return=>'missing')", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(std.testing.allocator, "SELECT * FROM antfly.graph_match(table_name=>'t',index=>'g',start=>'r',start=>'again',pattern=>'(a)-[:cites]->(b)',return=>'b')", .{}));
}

test "SQL scope retirement schema DROP preserves PostgreSQL dependency behavior" {
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, cascade: bool, conditional: bool }{
        .{ .sql = "DROP SCHEMA IF EXISTS tenant_ops CASCADE", .cascade = true, .conditional = true },
        .{ .sql = "DROP SCHEMA tenant_ops RESTRICT", .cascade = false, .conditional = false },
        .{ .sql = "DROP SCHEMA tenant_ops", .cascade = false, .conditional = false },
    }) |example| {
        var compiled = try compile(a, example.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.namespace, ddl.kind);
        try std.testing.expectEqual(.drop, ddl.action);
        try std.testing.expectEqual(example.cascade, ddl.cascade);
        try std.testing.expectEqual(example.conditional, ddl.conditional);
    }
}

test "compiler trigger WHEN text roundtrips PostgreSQL compact comparison and UPDATE OF grammar" {
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, predicate: []const u8 }{
        .{ .sql = "CREATE TRIGGER a_skip BEFORE UPDATE OF n ON children FOR EACH ROW WHEN(NEW.n<0) EXECUTE FUNCTION skip_change()", .predicate = "NEW.n<0" },
        .{ .sql = "CREATE TRIGGER a_skip BEFORE UPDATE OF n ON children FOR EACH ROW WHEN (NEW.n < 0) EXECUTE FUNCTION skip_change()", .predicate = "NEW.n < 0" },
        .{ .sql = "CREATE TRIGGER a_skip BEFORE UPDATE OF n ON children FOR EACH ROW WHEN(NEW.n<-1) EXECUTE FUNCTION skip_change()", .predicate = "NEW.n<-1" },
    }) |case| {
        var diagnostic: Diagnostic = .{};
        var parsed = compileDiagnostic(a, case.sql, .{}, &diagnostic) catch |err| {
            std.debug.print("trigger declaration failed {s} at {d}..{d}: {s}\n", .{ @errorName(err), diagnostic.start, diagnostic.end, diagnostic.message });
            return err;
        };
        defer parsed.deinit();
        const create = parsed.statement.catalog_ddl.trigger.?.operation.create;
        try std.testing.expectEqualStrings("n", create.update_columns[0]);
        try std.testing.expectEqualStrings(case.predicate, create.predicate_sql.?);
        var predicate = try compileScalar(a, create.predicate_sql.?, .{});
        defer predicate.deinit();
        try std.testing.expectEqual(.lt, predicate.expression.binary.op);
        try std.testing.expectEqualStrings("new\x00n", predicate.expression.binary.left.column);
    }
}

test "compiler extension lifecycle retains database identity schema version and dependency intent" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0148", "sql-0754", "sql-0755", "sql-0756", "sql-0757", "sql-0758", "sql-0759", "sql-0760", "sql-0761", "sql-0762", "sql-0763" }) |id| {
        var compiled = try compile(a, (try corpus.get(id)).sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(.extension, compiled.statement.catalog_ddl.kind);
        try std.testing.expect(compiled.statement.catalog_ddl.name.namespace == null);
    }
    var create = try compile(a, "CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\" WITH SCHEMA tools VERSION '1.0.0' CASCADE", .{});
    defer create.deinit();
    const ddl = create.statement.catalog_ddl;
    try std.testing.expect(ddl.conditional and ddl.cascade);
    try std.testing.expectEqualStrings("uuid-ossp", ddl.name.table);
    try std.testing.expectEqualStrings("tools", ddl.extension_options.?.schema.?);
    try std.testing.expectEqualStrings("1.0.0", ddl.extension_options.?.version.?);
    var update = try compile(a, "ALTER EXTENSION sample UPDATE TO '2.0'", .{});
    defer update.deinit();
    try std.testing.expectEqualStrings("2.0", update.statement.catalog_ddl.extension_options.?.version.?);
    for ([_][]const u8{
        "CREATE EXTENSION public.sample",            "ALTER EXTENSION sample UPDATE TO ''",
        "CREATE EXTENSION sample SCHEMA a SCHEMA b", "CREATE EXTENSION sample VERSION '1' VERSION '2'",
        "CREATE EXTENSION sample CASCADE CASCADE",   "COMMENT ON EXTENSION public.sample IS 'bad'",
    }) |invalid| {
        if (compile(a, invalid, .{})) |value_| {
            var value = value_;
            value.deinit();
            return error.TestUnexpectedResult;
        } else |_| {}
    }
}

test "SQL original temporal conflict setup rejects PERIOD syntax before catalog access" {
    const sql = "CREATE TABLE prices (id uuid PRIMARY KEY, sku text NOT NULL, valid_from numeric NOT NULL, valid_to numeric NOT NULL, price numeric, PERIOD FOR valid_time (valid_from, valid_to), CONSTRAINT prices_sku_time_key UNIQUE (sku, valid_time WITHOUT OVERLAPS));";
    var diagnostic: Diagnostic = .{};
    try std.testing.expectError(error.InvalidSqlSyntax, compileDiagnostic(std.testing.allocator, sql, .{}, &diagnostic));
    try std.testing.expectEqualStrings("PERIOD", sql[diagnostic.start..diagnostic.end]);
    var valid = try compile(std.testing.allocator, "CREATE TABLE t(\"period\" numeric,valid_time numrange,UNIQUE(valid_time WITHOUT OVERLAPS))", .{});
    defer valid.deinit();
}

test "SQL GRAPH_TABLE lowers native graph patterns into shared IR" {
    _ = @import("graph_relation.zig");
    var compiled = try compile(std.testing.allocator, "SELECT g.target_id FROM GRAPH_TABLE(knowledge MATCH (a IS Document)-[r IS CITES]->(b IS Document) WHERE a.id = $1 COLUMNS (b.id AS target_id, b.title AS title)) AS g", .{});
    defer compiled.deinit();
    const graph = compiled.statement.select.source.?.table.graph.?;
    try std.testing.expectEqual(@as(u32, 1), compiled.parameter_count);
    try std.testing.expectEqualStrings("Document", graph.query.clauses[0].operation.match.paths[0].nodes[0].labels[0]);
    try std.testing.expectEqualStrings("CITES", graph.query.clauses[0].operation.match.paths[0].edges[0].types[0]);
    try std.testing.expectEqualStrings("target_id", graph.query.clauses[1].operation.project.value.items[0].alias.?);
}

test "SQL tablespace original CREATE requires PostgreSQL LOCATION grammar" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    var compiled = try compile(a, (try corpus.get("sql-0110")).sql, .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement == .catalog_ddl);
    try std.testing.expect(compiled.statement.catalog_ddl.kind == .tablespace);
    try std.testing.expectEqualStrings("/var/lib/antfly/fastspace", compiled.statement.catalog_ddl.location.?);
    for ([_][]const u8{
        "CREATE TABLESPACE fastspace",
        "CREATE TABLESPACE IF NOT EXISTS fastspace LOCATION '/var/lib/antfly/fastspace'",
        "CREATE TABLESPACE fastspace LOCATION 1",
        "CREATE TABLESPACE fastspace LOCATION $1",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, sql, .{}));
    var unreserved = try compile(a, "CREATE TABLESPACE if LOCATION '/var/lib/antfly/fastspace'", .{});
    defer unreserved.deinit();
    try std.testing.expectEqualStrings("if", unreserved.statement.catalog_ddl.name.table);
}

test "SQL planner SUPPORT preserves unresolved names and body absence until catalog admission" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    const original = try corpus.get("sql-0394");
    var compiled = try compile(a, original.sql, .{});
    defer compiled.deinit();
    const intent = compiled.statement.catalog_ddl.routine.?;
    try std.testing.expect(intent.body == null);
    try std.testing.expectEqualStrings("audit_support", intent.planner_support.?.table);
    try std.testing.expectError(error.UnsupportedSqlShape, @import("routine_definition.zig").definition(a, intent, .auth_disabled));
    var body = try compile(a, "CREATE FUNCTION f() RETURNS text LANGUAGE sql SUPPORT helpers.audit_support AS $$SELECT 'ready'$$", .{});
    defer body.deinit();
    try std.testing.expectEqualStrings("helpers", body.statement.catalog_ddl.routine.?.planner_support.?.namespace.?);
    try std.testing.expectEqualStrings("SELECT 'ready'", body.statement.catalog_ddl.routine.?.body.?);
    try std.testing.expectError(error.UnsupportedSqlShape, @import("routine_definition.zig").definition(a, body.statement.catalog_ddl.routine.?, .auth_disabled));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE FUNCTION f() RETURNS text LANGUAGE sql SUPPORT a SUPPORT b AS 'SELECT 1'", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "CREATE FUNCTION f() RETURNS text LANGUAGE sql SUPPORT", .{}));
    try std.testing.expectError(error.SqlInvalidFunctionDefinition, compile(a, "CREATE PROCEDURE f() LANGUAGE plpgsql SUPPORT missing_support", .{}));
}

test "compiler SECURITY LABEL retains provider typed target and NULL distinct from empty label" {
    const a = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, kind: @FieldType(ast.CatalogDdl, "kind"), provider: ?[]const u8, label: ?[]const u8 }{
        .{ .sql = "SECURITY LABEL FOR selinux ON TABLE usage_records IS 'internal';", .kind = .table, .provider = "selinux", .label = "internal" },
        .{ .sql = "SECURITY LABEL ON SCHEMA public IS 'internal';", .kind = .namespace, .provider = null, .label = "internal" },
        .{ .sql = "SECURITY LABEL ON PROCEDURE rotate_usage() IS NULL;", .kind = .procedure, .provider = null, .label = null },
        .{ .sql = "SECURITY LABEL FOR \"ExactProvider\" ON TABLE db.public.\"T Ω\" IS '';", .kind = .table, .provider = "ExactProvider", .label = "" },
    };
    for (cases) |case| {
        var plan = try compile(a, case.sql, .{});
        defer plan.deinit();
        const ddl = plan.statement.catalog_ddl;
        try std.testing.expectEqual(.security_label, ddl.action);
        try std.testing.expectEqual(case.kind, ddl.kind);
        const label = ddl.security_label.?;
        if (case.provider) |value| try std.testing.expectEqualStrings(value, label.provider.?) else try std.testing.expect(label.provider == null);
        if (case.label) |value| try std.testing.expectEqualStrings(value, label.label.?) else try std.testing.expect(label.label == null);
        if (case.kind == .procedure) try std.testing.expectEqual(@as(usize, 0), ddl.routine_signature.?.len);
        try std.testing.expect(ddl.comment_value == null);
    }
    for ([_][]const u8{
        "SECURITY LABEL ON TABLE t IS 42",
        "SECURITY LABEL ON TABLE t IS $1",
        "SECURITY LABEL ON TABLE t IS lower('x')",
        "SECURITY LABEL ON TABLE t 'x'",
        "SECURITY LABEL ON SCHEMA db.public IS 'x'",
        "SECURITY LABEL ON PROCEDURE p() CASCADE IS NULL",
    }) |sql| try std.testing.expectError(error.InvalidSqlSyntax, compile(a, sql, .{}));
}

test "compiler ICU collation retains the four original catalog intents" {
    const a = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, action: @FieldType(ast.CatalogDdl, "action"), conditional: bool = false }{
        .{ .sql = "CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2')", .action = .create },
        .{ .sql = "ALTER COLLATION case_insensitive RENAME TO ci_text", .action = .rename },
        .{ .sql = "DROP COLLATION ci_text", .action = .drop },
        .{ .sql = "DROP COLLATION IF EXISTS ci_text", .action = .drop, .conditional = true },
    };
    for (cases) |case| {
        var compiled = try compile(a, case.sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.collation, ddl.kind);
        try std.testing.expectEqual(case.action, ddl.action);
        try std.testing.expectEqual(case.conditional, ddl.conditional);
        if (case.action == .create) try std.testing.expectEqualStrings("und-u-ks-level2", ddl.collation_definition.?.locale);
        if (case.action == .rename) try std.testing.expectEqualStrings("ci_text", ddl.new_name.?);
    }
}

test "SQL CLUSTER originals retain their exact index and verbose physical-maintenance intent" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    for ([_][]const u8{ "sql-0078", "sql-0079" }, 0..) |id, ordinal| {
        var compiled = try compile(a, (try corpus.get(id)).sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        try std.testing.expectEqual(.maintenance, ddl.action);
        try std.testing.expectEqual(.table, ddl.kind);
        try std.testing.expectEqualStrings("usage_records", ddl.name.table);
        try std.testing.expectEqual(.cluster, ddl.maintenance.?.operation);
        try std.testing.expectEqual(ordinal == 1, ddl.maintenance.?.verbose);
        try std.testing.expectEqualStrings("usage_records_status_idx", ddl.maintenance.?.cluster_index.?);
    }
    var preferred = try compile(a, "CLUSTER usage_records", .{});
    defer preferred.deinit();
    try std.testing.expect(preferred.statement.catalog_ddl.maintenance.?.cluster_index == null);
    var quiet = try compile(a, "CLUSTER (VERBOSE FALSE) usage_records USING usage_records_status_idx", .{});
    defer quiet.deinit();
    try std.testing.expect(!quiet.statement.catalog_ddl.maintenance.?.verbose);
}

test "compiler original logical publications and subscriptions preserve all twelve commands and disconnected options" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    var id: [16]u8 = undefined;
    for (114..126) |number| {
        const key = try std.fmt.bufPrint(&id, "sql-{d:0>4}", .{number});
        var compiled = try compile(a, (try corpus.get(key)).sql, .{});
        defer compiled.deinit();
        const ddl = compiled.statement.catalog_ddl;
        const syntax = ddl.replication orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(number >= 119, ddl.kind == .subscription);
        if (number == 115) try std.testing.expect(syntax.create_publication.all_tables);
        if (number == 120) {
            const effective = try @import("replication_ddl.zig").subscriptionOptions(ddl.name.table, syntax.create_subscription.options);
            try std.testing.expect(!effective.enabled and !effective.copy_data and !effective.create_slot and !effective.connect);
            try std.testing.expect(effective.binary and effective.failover and effective.run_as_owner and !effective.password_required);
            try std.testing.expectEqual(.parallel, effective.streaming);
            try std.testing.expectEqual(.remote_write, effective.synchronous_commit);
            try std.testing.expectEqualStrings("usage_slot", effective.slot_name.name);
        }
        if (number == 121) try std.testing.expectEqual(@as(usize, 2), syntax.create_subscription.publications.len);
        if (number == 122 or number == 123) try std.testing.expectEqual(number == 123, syntax.set_subscription_enabled);
        if (number == 118 or number == 125) try std.testing.expect(ddl.conditional);
    }
}

test "SQL partition original grammar and PostgreSQL unique key restriction" {
    const a = std.testing.allocator;
    var corpus = try @import("parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    try std.testing.expectError(error.SqlPartitionUniqueKeyMissing, compile(a, (try corpus.get("sql-0421")).sql, .{}));
    var child = try compile(a, (try corpus.get("sql-0422")).sql, .{});
    defer child.deinit();
    try std.testing.expectEqualStrings("usage_events", child.statement.create_table.partition_of.?.parent.table);
    var attach = try compile(a, (try corpus.get("sql-0423")).sql, .{});
    defer attach.deinit();
    try std.testing.expectEqualStrings("usage_events_2026", attach.statement.catalog_ddl.partition.?.attach.child.table);
    var detach = try compile(a, (try corpus.get("sql-0424")).sql, .{});
    defer detach.deinit();
    try std.testing.expectEqualStrings("usage_events_2026", detach.statement.catalog_ddl.partition.?.detach.table);
    var parent = try compile(a, "CREATE TABLE events(id uuid, at timestamptz, PRIMARY KEY(id,at)) PARTITION BY RANGE(at)", .{});
    defer parent.deinit();
    try std.testing.expectEqualStrings("at", parent.statement.create_table.partition_by.?.columns[0]);
}

test "SQL retained snapshot exports parse a literal snapshot identifier" {
    const a = std.testing.allocator;
    var imported = try compile(a, "SET TRANSACTION SNAPSHOT 'antfly-11223344556677889900112233445566'", .{});
    defer imported.deinit();
    try std.testing.expectEqualStrings("antfly-11223344556677889900112233445566", imported.statement.set_transaction.snapshot.?);
    try std.testing.expectError(error.InvalidSqlSyntax, compile(a, "SET TRANSACTION SNAPSHOT 42", .{}));
}
