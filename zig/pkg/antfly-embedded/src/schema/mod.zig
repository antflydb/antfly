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
const storage_schema = @import("../storage/schema.zig");
const impl = @import("table_schema_impl.zig");
pub const sql_view_index_binding = @import("sql_view_index_binding.zig");
pub const table_triggers = @import("table_triggers.zig");
pub const table_trigger_semantic_version: u32 = 43;
test {
    _ = table_triggers;
}

/// Durable public-schema generations. The singleton remains the active schema
/// pointer for compatibility; versioned entries make historical relational
/// rows independently decodable and validatable.
pub const versioned_schema_key_prefix = "\x00\x00__metadata__:schema_json_v";

pub fn versionedSchemaKeyAlloc(alloc: std.mem.Allocator, version: u32) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{d}", .{ versioned_schema_key_prefix, version });
}

pub const binding_history = @import("binding_history.zig");
pub const columnLineage = impl.columnLineage;
pub const ParsedTableSchema = impl.TableSchema;
pub const DocumentSchema = impl.DocumentSchema;
pub const DocumentProperty = impl.DocumentProperty;
pub const DynamicTemplate = impl.DynamicTemplate;
pub const PatternProperty = impl.PatternProperty;

pub const globMatch = impl.globMatch;
pub const patternPropertyMatches = impl.patternPropertyMatches;
pub const shouldIgnoreSchemaValidationField = impl.shouldIgnoreSchemaValidationField;
pub const pathContainsSchemaIgnoredField = impl.pathContainsSchemaIgnoredField;
pub const parseTtlDurationNs = impl.parseTtlDurationNs;
pub const namedTypeReferencesAlloc = impl.namedTypeReferencesAlloc;

fn relationalUuidColumns(alloc: std.mem.Allocator, schema: ParsedTableSchema) ![]const []const u8 {
    var names: std.ArrayList([]const u8) = .empty;
    errdefer names.deinit(alloc);
    if (schema.storage_mode == .relational) {
        for (schema.document_schemas) |document| {
            for (document.properties) |property| {
                if (property.format != null and std.mem.eql(u8, property.format.?, "uuid") and runtimeRelationalColumnType(property) != .sql_array) try names.append(alloc, property.name);
            }
        }
    }
    return names.toOwnedSlice(alloc);
}

pub fn parseSchemaUpdateRequest(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    return try impl.parseSchemaUpdateRequest(alloc, body);
}

/// Ordinary table creation retains its existing admission policy. Named
/// executable layouts require an explicit compiler-derived reader contract,
/// including historical layouts retained by an online schema migration.
pub fn namedTypeReaderRequirementsForDefinitions(alloc: std.mem.Allocator, write: []const u8, read: []const u8) !?storage_schema.ReaderRequirements {
    const guards = try @import("../common/sql_named_type_layout.zig").guardsForDefinitionsAlloc(alloc, write, read);
    defer alloc.free(guards);
    if (guards.len == 0) return null;
    return try readerRequirementsForDefinitions(alloc, write, read);
}

pub fn creationReaderRequirementsForDefinitions(alloc: std.mem.Allocator, write: []const u8, read: []const u8) !?storage_schema.ReaderRequirements {
    if ((write.len != 0 and try sql_view_index_binding.usesSchemaDeclaration(alloc, write)) or
        (read.len != 0 and try sql_view_index_binding.usesSchemaDeclaration(alloc, read)))
        return try readerRequirementsForDefinitions(alloc, write, read);
    return namedTypeReaderRequirementsForDefinitions(alloc, write, read);
}

pub fn parseValidatedTableSchema(alloc: std.mem.Allocator, schema_json: []const u8) !ParsedTableSchema {
    return try impl.parseSchema(alloc, schema_json);
}

/// Own both representations across asynchronous preparation/publication. The
/// runtime layout is derived once from the validated public schema, never from
/// a caller's claimed reader version. This value does not authorize activation.
pub const PreparedSchemaDefinition = struct {
    public_schema: ParsedTableSchema,
    runtime_schema: storage_schema.TableSchema,

    pub fn init(alloc: std.mem.Allocator, source: []const u8) !PreparedSchemaDefinition {
        var parsed = try parseValidatedTableSchema(alloc, source);
        errdefer parsed.deinit(alloc);
        return .{ .public_schema = parsed, .runtime_schema = try deriveRuntimeTableSchema(alloc, parsed) };
    }

    pub fn deinit(self: *PreparedSchemaDefinition, alloc: std.mem.Allocator) void {
        storage_schema.freeSchema(alloc, self.runtime_schema);
        self.public_schema.deinit(alloc);
        self.* = undefined;
    }

    /// Requirements for the frame this compiler WILL emit. A restored frame's
    /// decoder identity must instead come from that actual frame's header.
    pub fn readerRequirements(self: *const PreparedSchemaDefinition) storage_schema.ReaderRequirements {
        return .{
            .semantic_version = @max(
                storage_schema.requiredReaderVersion(self.runtime_schema),
                if (self.public_schema.sql_triggers != null) table_trigger_semantic_version else 0,
                if (self.public_schema.sql_partition != null) @import("table_partitions.zig").semantic_version else 0,
                if (self.public_schema.hasDocumentSqlDeclarations()) @import("../common/schema_readers.zig").sql_view_index_semantic_version else 0,
            ),
            .encoding_version = storage_schema.storage_format_version,
        };
    }

    pub fn encode(self: *const PreparedSchemaDefinition, alloc: std.mem.Allocator) !EncodedSchemaDefinition {
        return .{
            .bytes = try storage_schema.serializeSchema(alloc, self.runtime_schema),
            .requirements = self.readerRequirements(),
            .schema_version = self.runtime_schema.version,
        };
    }
};

pub const EncodedSchemaDefinition = struct {
    bytes: []u8,
    requirements: storage_schema.ReaderRequirements,
    schema_version: u32,

    pub fn deinit(self: *EncodedSchemaDefinition, alloc: std.mem.Allocator) void {
        alloc.free(self.bytes);
        self.* = undefined;
    }
};

/// Join active and retained read definitions without holding both compiled
/// layouts at once. Durable publication must separately join the historical
/// cluster floor and verified restored frames; schema JSON is not frame proof.
pub fn readerRequirementsForDefinitions(alloc: std.mem.Allocator, active_json: []const u8, read_json: []const u8) !storage_schema.ReaderRequirements {
    var floor: storage_schema.ReaderFloor = .{};
    for ([_][]const u8{ if (active_json.len == 0) "{}" else active_json, read_json }) |source| {
        if (source.len == 0) continue;
        var prepared = try PreparedSchemaDefinition.init(alloc, source);
        defer prepared.deinit(alloc);
        floor = try floor.include(prepared.readerRequirements());
    }
    return .{ .semantic_version = floor.semantic_version, .encoding_version = floor.encoding_version };
}

test "relational index system prepared schema definitions own layouts and bind exact frame reader requirements" {
    const a = std.testing.allocator;
    var prepared = blk: {
        const source = try a.dupe(u8, sql_array_fixture);
        defer a.free(source);
        const result = try PreparedSchemaDefinition.init(a, source);
        @memset(source, ' ');
        break :blk result;
    };
    defer prepared.deinit(a);
    try std.testing.expectEqual(@as(u32, 31), prepared.readerRequirements().semantic_version);
    var encoded = try prepared.encode(a);
    defer encoded.deinit(a);
    const restored = try storage_schema.deserializeSchema(a, encoded.bytes);
    defer storage_schema.freeSchema(a, restored);
    try std.testing.expectEqualDeep(encoded.requirements, storage_schema.readerRequirementsForSchema(restored));
    try std.testing.expectEqual(encoded.schema_version, restored.version);
    const joined = try readerRequirementsForDefinitions(a, "{}", sql_array_fixture);
    try std.testing.expectEqualDeep(encoded.requirements, joined);
    const active_only = try readerRequirementsForDefinitions(a, sql_array_fixture, "");
    try std.testing.expectEqualDeep(joined, active_only);
    const document = try readerRequirementsForDefinitions(a, "", "");
    try std.testing.expect(document.semantic_version < joined.semantic_version);
    try std.testing.expectEqual(storage_schema.storage_format_version, document.encoding_version);
}

test "relational index system prepared schema definitions release partial ownership on allocation faults" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            var prepared = try PreparedSchemaDefinition.init(a, sql_array_fixture);
            defer prepared.deinit(a);
            var encoded = try prepared.encode(a);
            defer encoded.deinit(a);
            _ = try readerRequirementsForDefinitions(a, "{}", sql_array_fixture);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

pub fn validateBatchWritesAgainstTableSchema(
    alloc: std.mem.Allocator,
    schema: ParsedTableSchema,
    writes: anytype,
) !void {
    try validateWritesAgainstTableSchema(alloc, schema, writes);
}

pub fn validateWritesAgainstTableSchema(
    alloc: std.mem.Allocator,
    schema: ParsedTableSchema,
    writes: anytype,
) !void {
    var compiled = try CompiledTableValidator.initParsed(alloc, schema);
    defer compiled.deinit(alloc);
    try compiled.validateWrites(alloc, writes);
}

/// Immutable, generation-scoped public-schema validator.
///
/// Physical field mappings are derived once when a schema is installed rather
/// than rebuilt for every batch while the DB apply lock is held. `schema` is
/// owned when constructed with `init`; `initParsed` borrows it so compatibility
/// callers can retain their existing ownership convention.
pub const CompiledTableValidator = struct {
    schema: ParsedTableSchema,
    physical_fields: []impl.PhysicalFieldValidation,
    execution: impl.CompiledValidationPlan,
    restore: impl.RelationalRestorePlan,
    /// Borrowed names from the immutable parsed schema; only the slice is owned.
    uuid_columns: []const []const u8,
    document_layout: ?*@import("../sql/document_row.zig").Layout = null,
    owns_schema: bool,
    /// Digest of the authoritative public schema bytes pinned by this epoch.
    /// Parsed-only validators cannot attest a publication identity.
    source_digest: ?[32]u8 = null,
    preparation_runtime: ?@import("relational_expression.zig").PreparationRuntime = null,

    /// Borrow this validated epoch with request-owned preparation resources.
    /// Do not deinit the borrowed copy or publish it into the schema registry.
    pub fn forPreparation(self: CompiledTableValidator, runtime: @import("relational_expression.zig").PreparationRuntime) CompiledTableValidator {
        var borrowed = self;
        borrowed.preparation_runtime = runtime;
        return borrowed;
    }

    /// Constant-time admission requirement from this immutable declaration.
    /// Unconstrained native JSON rows retain streaming structural validation.
    pub fn requiresDocumentPreparation(self: CompiledTableValidator) bool {
        return self.schema.document_schemas.len != 0 or self.schema.enforce_types or
            self.schema.ttl_duration_ns != 0 or self.schema.dynamic_templates.len != 0 or
            self.physical_fields.len != 0 or self.uuid_columns.len != 0 or self.execution.expressions != null;
    }

    pub fn init(alloc: std.mem.Allocator, schema_json: []const u8) !CompiledTableValidator {
        var schema = try parseValidatedTableSchema(alloc, schema_json);
        errdefer schema.deinit(alloc);
        var compiled = try takeParsed(alloc, schema);
        compiled.source_digest = @import("../storage/db/relational/schema_change/schema_owner_contract.zig").hash(schema_json);
        return compiled;
    }

    pub fn initParsed(alloc: std.mem.Allocator, schema: ParsedTableSchema) !CompiledTableValidator {
        const physical_fields = try derivePhysicalFieldValidations(alloc, schema);
        errdefer freePhysicalFieldValidations(alloc, physical_fields);
        var restore = try impl.RelationalRestorePlan.init(alloc, schema, physical_fields);
        errdefer restore.deinit(alloc);
        const uuid_columns = try relationalUuidColumns(alloc, schema);
        errdefer alloc.free(uuid_columns);
        const document_layout = if (schema.storage_mode == .document) try @import("../sql/document_row.zig").Layout.create(alloc, schema) else null;
        errdefer if (document_layout) |layout| layout.destroy(alloc);
        return .{
            .schema = schema,
            .physical_fields = physical_fields,
            .execution = try impl.CompiledValidationPlan.init(alloc, schema),
            .restore = restore,
            .uuid_columns = uuid_columns,
            .document_layout = document_layout,
            .owns_schema = false,
        };
    }

    pub fn takeParsed(alloc: std.mem.Allocator, schema: ParsedTableSchema) !CompiledTableValidator {
        var compiled = try initParsed(alloc, schema);
        compiled.owns_schema = true;
        return compiled;
    }

    pub fn deinit(self: *CompiledTableValidator, alloc: std.mem.Allocator) void {
        self.execution.deinit(alloc);
        self.restore.deinit(alloc);
        alloc.free(self.uuid_columns);
        if (self.document_layout) |layout| layout.destroy(alloc);
        freePhysicalFieldValidations(alloc, self.physical_fields);
        if (self.owns_schema) self.schema.deinit(alloc);
        self.* = undefined;
    }

    pub fn validateWrites(self: CompiledTableValidator, alloc: std.mem.Allocator, writes: anytype) !void {
        if (self.schema.external_base_source != null and writes.len != 0) return error.ExternalLakeReadOnly;
        try impl.validateWritesWithPlan(alloc, self.schema, writes, self.physical_fields, &self.execution);
    }

    pub fn validateValue(self: CompiledTableValidator, alloc: std.mem.Allocator, value: *std.json.Value) !void {
        try impl.validateDocumentValueWithPlan(alloc, self.schema, value, self.physical_fields, &self.execution);
        try self.requireCanonicalUuid(value.*);
    }

    pub fn prepareValue(self: CompiledTableValidator, owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, value: *std.json.Value) !void {
        try self.canonicalizeUuid(owned_alloc, value);
        try impl.prepareDocumentValueWithRuntime(owned_alloc, scratch, self.schema, value, self.physical_fields, &self.execution, self.preparation_runtime);
        if (self.execution.expressions != null) try self.canonicalizeUuid(owned_alloc, value);
    }

    /// Borrow immutable plans for a scope-authenticated historical import.
    /// Do not deinit this borrowed value. Generated/domain validation remains
    /// strict; only NOT VALID historical coverage differs from a new write.
    pub fn forHistoricalImport(self: CompiledTableValidator) CompiledTableValidator {
        var result = self;
        result.execution.historical_checks = true;
        return result;
    }

    /// Authenticated producers may hand off completed domain coercions. The
    /// fingerprint only proves the destination; callers must establish origin
    /// authority before attaching this private marker to a native write.
    pub fn forDomainAdmission(self: CompiledTableValidator, admission: ?@import("domain_row.zig").Admission) CompiledTableValidator {
        var result = self;
        result.execution.domain_admission = admission;
        return result;
    }

    pub fn preparedDomainContract(self: CompiledTableValidator) ?@import("domain_handoff.zig").Contract {
        return if (self.execution.domains) |*plan| plan.preparedContract() else null;
    }

    pub fn requirePreparedDomain(self: CompiledTableValidator, contract: @import("domain_handoff.zig").Contract) !void {
        const domains = if (self.execution.domains) |*value| value else return error.InvalidBatchRequest;
        try domains.requirePrepared(contract);
    }

    pub fn prepareTypedValue(self: CompiledTableValidator, owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, value: *std.json.Value, json_null_fields: []const []const u8, preserve: bool) !void {
        if (preserve) try self.requireCanonicalUuid(value.*) else try self.canonicalizeUuid(owned_alloc, value);
        try impl.prepareTypedDocumentValueWithRuntime(owned_alloc, scratch, self.schema, value, self.physical_fields, &self.execution, json_null_fields, preserve, self.preparation_runtime);
        if (self.execution.expressions != null) {
            if (preserve) try self.requireCanonicalUuid(value.*) else try self.canonicalizeUuid(owned_alloc, value);
        }
    }

    pub fn prepareTypedValueWithNulls(self: CompiledTableValidator, owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, value: *std.json.Value, json_null_fields: []const []const u8, preserve: bool) !impl.PreparedJsonNulls {
        if (preserve) try self.requireCanonicalUuid(value.*) else try self.canonicalizeUuid(owned_alloc, value);
        const prepared = try impl.prepareTypedDocumentWithRuntime(owned_alloc, scratch, self.schema, value, self.physical_fields, &self.execution, json_null_fields, preserve, self.preparation_runtime);
        errdefer prepared.deinit(owned_alloc);
        if (self.execution.expressions != null) {
            if (preserve) try self.requireCanonicalUuid(value.*) else try self.canonicalizeUuid(owned_alloc, value);
        }
        return prepared;
    }

    /// Owned candidate DOM: input domains and defaults, before generated
    /// values and constraints. The caller must finalize every retained row.
    pub fn prepareCandidateValueWithNulls(self: CompiledTableValidator, alloc: std.mem.Allocator, value: *std.json.Value, json_null_fields: []const []const u8) !impl.PreparedJsonNulls {
        try self.canonicalizeUuid(alloc, value);
        const result = try impl.prepareTypedDocumentPhase(alloc, alloc, self.schema, value, self.physical_fields, &self.execution, json_null_fields, false, self.preparation_runtime, .candidate);
        errdefer result.deinit(alloc);
        try self.canonicalizeUuid(alloc, value);
        return result;
    }

    /// Finalize a typed candidate without reapplying omitted defaults.
    pub fn prepareSelectedValueWithNulls(self: CompiledTableValidator, alloc: std.mem.Allocator, value: *std.json.Value, json_null_fields: []const []const u8) !impl.PreparedJsonNulls {
        return impl.prepareTypedDocumentPhase(alloc, alloc, self.schema, value, self.physical_fields, &self.execution, json_null_fields, false, self.preparation_runtime, .selected);
    }

    fn canonicalizeUuid(self: CompiledTableValidator, alloc: std.mem.Allocator, value: *std.json.Value) !void {
        if (value.* != .object) return;
        for (self.uuid_columns) |name| {
            const cell = value.object.getPtr(name) orelse continue;
            if (cell.* != .string) continue;
            const parsed = @import("../common/uuid.zig").parse(cell.string) catch return error.InvalidBatchRequest;
            const canonical = @import("../common/uuid.zig").format(parsed);
            if (!std.mem.eql(u8, cell.string, &canonical)) cell.string = try alloc.dupe(u8, &canonical);
        }
    }

    fn requireCanonicalUuid(self: CompiledTableValidator, value: std.json.Value) !void {
        if (value != .object) return;
        for (self.uuid_columns) |name| {
            const cell = value.object.get(name) orelse continue;
            if (cell != .string) continue;
            const parsed = @import("../common/uuid.zig").parse(cell.string) catch return error.InvalidBatchRequest;
            const canonical = @import("../common/uuid.zig").format(parsed);
            if (!std.mem.eql(u8, cell.string, &canonical)) return error.InvalidBatchRequest;
        }
    }

    pub fn validateTypedStoredRoot(self: CompiledTableValidator, alloc: std.mem.Allocator, value: *std.json.Value, row: anytype) !void {
        var names: std.ArrayList([]const u8) = .empty;
        defer names.deinit(alloc);
        for (row.table_schema.relational_columns, 0..) |column, ordinal| {
            if (!column.is_json or column.json_kind != .any) continue;
            const cell = (try row.findCell(@intCast(ordinal))) orelse continue;
            if (!cell.is_null and std.mem.eql(u8, cell.value.bytes_val, "null")) try names.append(alloc, column.name);
        }
        // Stored-row imports retain historical NOT VALID intent. Structural
        // and generated-value verification remains identical; ordinary API
        // preparation retains the original all-rule execution plan.
        try self.requireCanonicalUuid(value.*);
        var historical = self.execution;
        historical.checks = null;
        var historical_schema = self.schema;
        historical_schema.checks = null;
        try impl.prepareTypedDocumentValueWithPlan(alloc, alloc, historical_schema, value, self.physical_fields, &historical, names.items, true);
        if (historical.expressions != null) try self.requireCanonicalUuid(value.*);
        if (self.execution.checks) |checks| {
            const expressions = @import("relational_expression.zig");
            var budget: usize = expressions.max_allocated_bytes;
            var execution = expressions.Execution.init(alloc, &budget);
            if (try checks.firstFailureRowWithExecution(&execution, row)) |failure| return failure.reason;
        }
    }

    /// The caller must first validate canonical bytes/hash against the runtime
    /// layout. Its binding to this public schema must be verified before any
    /// validated rows are published (archive finish checks staged restores).
    pub fn validateRelationalRestoreFields(self: *const CompiledTableValidator, alloc: std.mem.Allocator, row: anytype) !void {
        const expressions = @import("relational_expression.zig");
        var budget: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(alloc, &budget);
        return self.validateRelationalRestoreFieldsWithExecution(&execution, row);
    }

    pub fn validateRelationalRestoreFieldsWithExecution(self: *const CompiledTableValidator, execution: *@import("relational_expression.zig").Execution, row: anytype) !void {
        std.debug.assert(!self.restore.full_root);
        try execution.charge(0);
        if (self.schema.sql_partition) |state| try @import("table_partitions.zig").validateRow(state.value, row);
        if (self.execution.expressions) |expressions| try expressions.verifyRowWithExecution(execution, row);
        if (self.execution.checks) |checks| if (try checks.firstFailureRowWithExecution(execution, row)) |failure| return failure.reason;
        for (self.restore.properties) |index| {
            try execution.charge(1);
            const property = self.schema.document_schemas[0].properties[index];
            const ordinal = row.ordinalForName(property.name) orelse return error.InvalidBatchRequest;
            const cell = (try row.findCell(ordinal)) orelse continue;
            // Only selected fields are materialized. Account for their input
            // traversal and bound decoded ownership before entering validators.
            if (!cell.is_null and cell.value_type == .bytes_val) try execution.charge(cell.value.bytes_val.len);
            var scratch: @import("relational_expression.zig").ExecutionScratch = undefined;
            scratch.init(execution);
            defer scratch.deinit();
            const value = row.materializeCellAlloc(execution.alloc, cell) catch |err| return scratch.failure(err);
            impl.validateRelationalRestorePropertyWithExecution(execution, self.schema, index, &value, &self.execution, !cell.is_null and cell.is_json and value == .null) catch |err| return scratch.failure(err);
        }
    }
};

test "relational index system historical CHECK preparation retains strict write enforcement" {
    const alloc = std.testing.allocator;
    var validator = try CompiledTableValidator.init(alloc,
        \\{"version":2,"storage_mode":"relational","default_type":"row","checks":[{"name":"deferred","column":"n","op":"gte","value":0,"not_valid":true},{"name":"required","column":"k","op":"gte","value":0}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"k":{"type":"integer"}},"additionalProperties":false}}}}
    );
    defer validator.deinit(alloc);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var value = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"n\":-1,\"k\":2}", .{});
    try std.testing.expectError(error.RelationalCheckViolation, validator.prepareTypedValue(a, a, &value, &.{}, true));
    const historical = validator.forHistoricalImport();
    const prepared = try historical.prepareTypedValueWithNulls(a, a, &value, &.{}, true);
    defer prepared.deinit(a);
    try std.testing.expectEqual(@as(i64, -1), value.object.get("n").?.integer);
    try std.testing.expectError(error.RelationalCheckViolation, validator.prepareTypedValue(a, a, &value, &.{}, true));
    value.object.getPtr("k").?.* = .{ .integer = -2 };
    try std.testing.expectError(error.RelationalCheckViolation, historical.prepareTypedValueWithNulls(a, a, &value, &.{}, true));
}

test "relational UUID preparation canonicalizes before durable row and index extraction" {
    const alloc = std.testing.allocator;
    var validator = try CompiledTableValidator.init(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword","format":"uuid"}},"additionalProperties":false}}}}
    );
    defer validator.deinit(alloc);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"id\":\"{A0EEBC999C0B4EF8BB6D6BB9BD380A11}\"}", .{});
    defer parsed.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, validator.validateValue(alloc, &parsed.value));
    try validator.prepareValue(parsed.arena.allocator(), alloc, &parsed.value);
    try std.testing.expectEqualStrings("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", parsed.value.object.get("id").?.string);
    try validator.validateValue(alloc, &parsed.value);

    var document_validator = try CompiledTableValidator.init(alloc,
        \\{"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"id":{"type":"keyword","format":"uuid"}},"additionalProperties":false}}}}
    );
    defer document_validator.deinit(alloc);
    var document = try std.json.parseFromSlice(std.json.Value, alloc, "{\"id\":\"A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11\"}", .{});
    defer document.deinit();
    try document_validator.prepareValue(document.arena.allocator(), alloc, &document.value);
    try std.testing.expectEqualStrings("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", document.value.object.get("id").?.string);
}

const compiled_check_fixture =
    \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"id","op":"gt","value":"9007199254740992"},{"name":"known","column":"name","op":"is_not_null"},{"name":"active","column":"name","op":"eq","value":"ACTIVE","collation":"ci"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"keyword"}},"additionalProperties":false}}}}
;

test "relational index system NOT VALID CHECK enforces writes without historical coverage" {
    const a = std.testing.allocator;
    const deferred_json =
        \\{"version":7,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"n","op":"gte","value":0,"not_valid":true}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    var validator = try CompiledTableValidator.init(a, deferred_json);
    defer validator.deinit(a);
    const checks = validator.execution.checks.?;
    try std.testing.expectEqual(@as(usize, 1), checks.dependency_fields.len);
    try std.testing.expectEqual(@as(usize, 0), checks.validation_dependency_fields.len);
    try std.testing.expect(std.mem.allEqual(u8, &checks.validationFingerprint(), 0));
    try std.testing.expect(!std.mem.allEqual(u8, &checks.fingerprint(), 0));
    var row = try std.json.parseFromSlice(std.json.Value, a, "{\"n\":-1}", .{});
    defer row.deinit();
    try std.testing.expectError(error.RelationalCheckViolation, validator.validateValue(a, &row.value));
    try std.testing.expectEqual(@as(?@import("relational_checks.zig").Set.Failure, null), try checks.firstFailureJson(a, row.value));
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_deferred_constraints);
    try std.testing.expectEqual(@as(u32, 32), storage_schema.requiredReaderVersion(runtime));
    const current_bytes = try storage_schema.serializeSchema(a, runtime);
    defer a.free(current_bytes);
    const current = try storage_schema.deserializeSchema(a, current_bytes);
    defer storage_schema.freeSchema(a, current);
    try std.testing.expectEqual(storage_schema.storage_format_version, current.decoded_format_version);
    try std.testing.expect(current.requires_deferred_constraints);
    // UUID, clock, range and temporal-key support append independent reader
    // bits after v32. Keep explicit v32/v31 witnesses without relabeling or
    // retaining any of those newer fields in the historical frame.
    try std.testing.expectEqual(storage_schema.storage_format_version, current.decoded_format_version);
    try std.testing.expect(!current.requires_uuid_defaults);
    const later_reader_bits = storage_schema.storage_format_version - 32;
    try std.testing.expect(std.mem.allEqual(u8, current_bytes[current_bytes.len - later_reader_bits ..], 0));
    const bytes = try a.dupe(u8, current_bytes[0 .. current_bytes.len - later_reader_bits]);
    defer a.free(bytes);
    std.mem.writeInt(u32, bytes[4..8], 32, .little);
    const restored = try storage_schema.deserializeSchema(a, bytes);
    defer storage_schema.freeSchema(a, restored);
    try std.testing.expect(restored.requires_deferred_constraints);
    try std.testing.expectEqual(@as(u32, 32), restored.decoded_format_version);
    for (0..bytes.len) |length| {
        const truncated = storage_schema.deserializeSchema(a, bytes[0..length]) catch continue;
        storage_schema.freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    try std.testing.expectError(error.InvalidSchema, storage_schema.deserializeSchema(a, corrupt));
    // The new flag extends, rather than relabels, the deployed v31 frame.
    // Its prefix remains the canonical legacy representation without the bit.
    const legacy_bytes = try a.dupe(u8, bytes[0 .. bytes.len - 1]);
    defer a.free(legacy_bytes);
    std.mem.writeInt(u32, legacy_bytes[4..8], 31, .little);
    const legacy = try storage_schema.deserializeSchema(a, legacy_bytes);
    defer storage_schema.freeSchema(a, legacy);
    try std.testing.expectEqual(@as(u32, 31), legacy.decoded_format_version);
    try std.testing.expect(!legacy.requires_deferred_constraints);
    var projection_only = runtime;
    projection_only.requires_deferred_constraints = false;
    const old_projection = try storage_schema.serializeTextProjectionSchema(a, projection_only);
    defer a.free(old_projection);
    const next_projection = try storage_schema.serializeTextProjectionSchema(a, runtime);
    defer a.free(next_projection);
    try std.testing.expectEqualStrings(old_projection, next_projection);
    const requirements = storage_schema.readerRequirementsForSchema(restored);
    try std.testing.expect(!(storage_schema.ReaderCapabilities{ .semantic_ceiling = 31, .encoding_ceiling = 32 }).supports(requirements));
    try std.testing.expect(!(storage_schema.ReaderCapabilities{ .semantic_ceiling = 32, .encoding_ceiling = 31 }).supports(requirements));

    var mixed = try CompiledTableValidator.init(a,
        \\{"version":8,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"n","op":"gte","value":0,"not_valid":true},{"name":"required","column":"k","op":"gte","value":0}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"k":{"type":"integer"}},"additionalProperties":false}}}}
    );
    defer mixed.deinit(a);
    const historical = mixed.execution.checks.?;
    try std.testing.expectEqual(@as(usize, 2), historical.dependency_fields.len);
    try std.testing.expectEqual(@as(usize, 1), historical.validation_dependency_fields.len);
    try std.testing.expectEqualStrings("k", historical.validation_dependency_fields[0]);
    try row.value.object.put(row.arena.allocator(), "k", .{ .integer = 1 });
    try std.testing.expectEqual(@as(?@import("relational_checks.zig").Set.Failure, null), try historical.firstFailureJson(a, row.value));
    try std.testing.expectError(error.RelationalCheckViolation, mixed.validateValue(a, &row.value));
    row.value.object.getPtr("k").?.* = .{ .integer = -1 };
    try std.testing.expectEqual(@as(usize, 1), (try historical.firstFailureJson(a, row.value)).?.index);
    var candidate = try std.json.parseFromSlice(std.json.Value, a, deferred_json, .{});
    defer candidate.deinit();
    const next_check = &candidate.value.object.getPtr("checks").?.array.items[0];
    try next_check.object.put(candidate.arena.allocator(), "not_valid", .{ .bool = false });
    try next_check.object.put(candidate.arena.allocator(), "name", .{ .string = "renamed" });
    const next_json = try std.json.Stringify.valueAlloc(candidate.arena.allocator(), candidate.value, .{});
    try std.testing.expectError(error.CheckConstraintValidationRequired, @import("relational_checks.zig").validateSchemaUpdate(a, deferred_json, next_json));
    try @import("relational_checks.zig").validateSchemaUpdate(a, deferred_json, deferred_json);
}

test "SQL expression NOT VALID validation requires historical proof after declaration rename" {
    const a = std.testing.allocator;
    const previous =
        \\{"version":3,"storage_mode":"relational","default_type":"row","checks":[{"name":"status_known","not_valid":true,"expression":{"op":"ne","args":[{"op":"column","column":"status"},{"op":"literal","type":"string","value":"unknown"}]}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"status":{"type":"keyword"}},"additionalProperties":false}}}}
    ;
    var next = try std.json.parseFromSlice(std.json.Value, a, previous, .{});
    defer next.deinit();
    const rule = &next.value.object.getPtr("checks").?.array.items[0];
    try rule.object.put(next.arena.allocator(), "not_valid", .{ .bool = false });
    try rule.object.put(next.arena.allocator(), "name", .{ .string = "renamed" });
    const bytes = try std.json.Stringify.valueAlloc(next.arena.allocator(), next.value, .{});
    try std.testing.expectError(error.CheckConstraintValidationRequired, @import("relational_checks.zig").validateSchemaUpdate(a, previous, bytes));
}

const precise_sql_fixture =
    \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer","x-antfly-sql-type":"int16"},"f":{"type":"number","x-antfly-sql-type":"float32"},"id":{"type":"keyword","x-antfly-sql-type":"uuid"},"text":{"type":"keyword","x-antfly-sql-type":"text"}},"additionalProperties":false}}}}
;

const sql_array_fixture =
    \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"sql_array","x-antfly-sql-type":"int64","nullable":true},"f":{"type":"sql_array","x-antfly-sql-type":"float32","nullable":true},"j":{"type":"sql_array","x-antfly-sql-type":"jsonb","nullable":true}},"additionalProperties":false}}}}
;

test "relational index system SQL public arrays bind precise storage and coerce before validation" {
    const alloc = std.testing.allocator;
    var validator = try CompiledTableValidator.init(alloc, sql_array_fixture);
    defer validator.deinit(alloc);
    const runtime = try deriveRuntimeTableSchema(alloc, validator.schema);
    defer storage_schema.freeSchema(alloc, runtime);
    for (runtime.relational_columns, [_]@import("../common/sql_builtin_type.zig").Type{ .int64, .float32, .jsonb }) |column, kind| {
        try std.testing.expectEqual(storage_schema.RelationalColumnType.sql_array, column.column_type);
        try std.testing.expectEqual(kind, column.sql_element_type.?);
        try std.testing.expect(!column.is_json);
        try std.testing.expectEqual(storage_schema.RelationalJsonKind.none, column.json_kind);
    }
    try std.testing.expect(runtime.requires_jsonb_array_display);
    try std.testing.expect(!runtime.requires_json_expressions);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"a":{"dimensions":[{"length":2,"lower_bound":-3}],"values":["9007199254740993",null],"sql_nulls":[false,true]},"f":{"dimensions":[{"length":3,"lower_bound":1}],"values":[0.1,"NaN","Infinity"],"sql_nulls":[false,false,false]},"j":{"dimensions":[{"length":2,"lower_bound":1}],"values":[null,null],"sql_nulls":[false,true]}}
    , .{ .parse_numbers = false });
    defer parsed.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, validator.validateValue(alloc, &parsed.value));
    try std.testing.expectError(error.InvalidBatchRequest, validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true));
    try validator.prepareValue(parsed.arena.allocator(), alloc, &parsed.value);
    try std.testing.expectEqual(@as(f64, @as(f32, 0.1)), parsed.value.object.get("f").?.object.get("values").?.array.items[0].float);
    try validator.validateValue(alloc, &parsed.value);
    try validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true);
    for ([_][]const u8{
        \\{"a":[1,2]}
        ,
        \\{"a":{"dimensions":[{"length":1,"lower_bound":1}],"values":[9007199254740993],"sql_nulls":[false]}}
        ,
        \\{"a":{"dimensions":[{"length":1,"lower_bound":1}],"values":["9223372036854775808"],"sql_nulls":[false]}}
        ,
        \\{"j":{"dimensions":[{"length":1,"lower_bound":1}],"values":["invalid\u0000text"],"sql_nulls":[false]}}
        ,
        \\{"f":{"dimensions":[{"length":1,"lower_bound":1}],"values":[1e100],"sql_nulls":[false]}}
    }) |json| {
        var invalid = try std.json.parseFromSlice(std.json.Value, alloc, json, .{ .parse_numbers = false });
        defer invalid.deinit();
        try std.testing.expectError(error.InvalidBatchRequest, validator.prepareValue(invalid.arena.allocator(), alloc, &invalid.value));
        try std.testing.expectError(error.InvalidBatchRequest, validator.validateValue(alloc, &invalid.value));
    }
}

test "relational index system SQL public array annotations require explicit root identity" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        \\{"type":"sql_array"}
        ,
        \\{"type":"array","x-antfly-sql-type":"int64"}
        ,
        \\{"type":"sql_array","x-antfly-sql-type":"invalid"}
        ,
        \\{"type":"object","properties":{"nested":{"type":"sql_array","x-antfly-sql-type":"int64"}}}
        ,
        \\{"type":"sql_array","x-antfly-sql-type":"int64","allOf":[{"type":"sql_array","x-antfly-sql-type":"int64"}]}
    }) |property| {
        const json = try std.mem.concat(alloc, u8, &.{ "{\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"a\":", property, "},\"additionalProperties\":false}}}}" });
        defer alloc.free(json);
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, CompiledTableValidator.init(alloc, json));
    }
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, CompiledTableValidator.init(alloc,
        \\{"document_schemas":{"doc":{"schema":{"type":"object","properties":{"a":{"type":"sql_array","x-antfly-sql-type":"int64"}}}}}}
    ));
    inline for (std.meta.tags(@import("../common/sql_builtin_type.zig").Type)) |kind| {
        const json = try std.fmt.allocPrint(alloc, "{{\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{{\"row\":{{\"schema\":{{\"type\":\"object\",\"properties\":{{\"a\":{{\"type\":\"sql_array\",\"x-antfly-sql-type\":\"{s}\"}}}},\"additionalProperties\":false}}}}}}}}", .{@tagName(kind)});
        defer alloc.free(json);
        var validator = try CompiledTableValidator.init(alloc, json);
        defer validator.deinit(alloc);
        const runtime = try deriveRuntimeTableSchema(alloc, validator.schema);
        defer storage_schema.freeSchema(alloc, runtime);
        try std.testing.expectEqual(kind, runtime.relational_columns[0].sql_element_type.?);
    }
}

test "relational index system SQL public array admission still enforces envelope schema constraints" {
    const alloc = std.testing.allocator;
    var validator = try CompiledTableValidator.init(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"sql_array","x-antfly-sql-type":"int64","properties":{"values":{"type":"array","minItems":2}}}},"additionalProperties":false}}}}
    );
    defer validator.deinit(alloc);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"a":{"dimensions":[{"length":1,"lower_bound":1}],"values":["1"],"sql_nulls":[false]}}
    , .{});
    defer parsed.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, validator.prepareValue(parsed.arena.allocator(), alloc, &parsed.value));
}

test "relational index system SQL public array preparation cleans up allocation failures" {
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var validator = try CompiledTableValidator.init(alloc, sql_array_fixture);
            defer validator.deinit(alloc);
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
                \\{"f":{"dimensions":[{"length":2,"lower_bound":-1}],"values":[0.1,null],"sql_nulls":[false,true]}}
            , .{ .parse_numbers = false });
            defer parsed.deinit();
            try validator.prepareValue(parsed.arena.allocator(), alloc, &parsed.value);
            try validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true);
            const runtime = try deriveRuntimeTableSchema(alloc, validator.schema);
            defer storage_schema.freeSchema(alloc, runtime);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "relational index system SQL public array admission is bound to its immutable schema owner" {
    const alloc = std.testing.allocator;
    var owner = try CompiledTableValidator.init(alloc, sql_array_fixture);
    defer owner.deinit(alloc);
    var other = try CompiledTableValidator.init(alloc, sql_array_fixture);
    defer other.deinit(alloc);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"f":{"dimensions":[{"length":1,"lower_bound":1}],"values":[0.1],"sql_nulls":[false]}}
    , .{ .parse_numbers = false });
    defer parsed.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, impl.prepareDocumentValueWithPlan(parsed.arena.allocator(), alloc, other.schema, &parsed.value, &.{}, &owner.execution));
    try std.testing.expectError(error.InvalidBatchRequest, impl.prepareTypedDocumentValueWithPlan(parsed.arena.allocator(), alloc, other.schema, &parsed.value, &.{}, &owner.execution, &.{}, false));
    try std.testing.expectError(error.InvalidBatchRequest, impl.validateDocumentValueWithPlan(alloc, other.schema, &parsed.value, &.{}, &owner.execution));
    try std.testing.expectEqualStrings("0.1", parsed.value.object.get("f").?.object.get("values").?.array.items[0].number_string);
    var changed_epoch = owner.schema;
    changed_epoch.version += 1;
    try std.testing.expectError(error.InvalidBatchRequest, impl.prepareDocumentValueWithPlan(parsed.arena.allocator(), alloc, changed_epoch, &parsed.value, &.{}, &owner.execution));
    try owner.prepareValue(parsed.arena.allocator(), alloc, &parsed.value);
    try owner.validateValue(alloc, &parsed.value);
}

test "relational index system SQL public scalar domains normalize before validation and reject noncanonical restore" {
    const alloc = std.testing.allocator;
    var validator = try CompiledTableValidator.init(alloc, precise_sql_fixture);
    defer validator.deinit(alloc);
    const runtime = try deriveRuntimeTableSchema(alloc, validator.schema);
    defer storage_schema.freeSchema(alloc, runtime);
    try std.testing.expectEqual(@import("../common/sql_builtin_type.zig").Type.int16, runtime.relational_columns[0].sql_element_type.?);
    try std.testing.expectEqual(@import("../common/sql_builtin_type.zig").Type.float32, runtime.relational_columns[1].sql_element_type.?);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"n":32767,"f":0.1,"id":"{A0EEBC999C0B4EF8BB6D6BB9BD380A11}","text":"valid"}
    , .{ .parse_numbers = false });
    defer parsed.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true));
    try validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, false);
    try std.testing.expectEqual(@as(f64, @as(f32, 0.1)), parsed.value.object.get("f").?.float);
    try std.testing.expectEqual(@as(i64, 32767), parsed.value.object.get("n").?.integer);
    try std.testing.expectEqualStrings("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", parsed.value.object.get("id").?.string);
    try validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true);
    for ([_][]const u8{
        \\{"n":32768}
        ,
        \\{"n":-32769}
        ,
        \\{"n":"1"}
        ,
        \\{"f":"0.1"}
        ,
        \\{"f":1e40}
        ,
        \\{"f":1e-50}
        ,
        \\{"text":"invalid\u0000text"}
    }) |json| {
        var invalid = try std.json.parseFromSlice(std.json.Value, alloc, json, .{ .parse_numbers = false });
        defer invalid.deinit();
        try std.testing.expectError(error.InvalidBatchRequest, validator.prepareValue(invalid.arena.allocator(), alloc, &invalid.value));
    }
}

test "relational index system SQL public scalar annotation is explicit compatible and root scoped" {
    const alloc = std.testing.allocator;
    const cases = [_][]const u8{
        \\{"type":"integer","x-antfly-sql-type":"float32"}
        ,
        \\{"type":"number","x-antfly-sql-type":"int32"}
        ,
        \\{"type":"keyword","x-antfly-sql-type":"invalid"}
        ,
        \\{"type":"keyword","x-antfly-sql-type":null}
        ,
        \\{"type":"keyword","format":"uuid","x-antfly-sql-type":"text"}
        ,
        \\{"type":"array","items":{"type":"integer","x-antfly-sql-type":"int16"}}
        ,
        \\{"type":"integer","allOf":[{"type":"integer","x-antfly-sql-type":"int16"}]}
    };
    for (cases) |property| {
        const json = try std.fmt.allocPrint(alloc, "{{\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{{\"row\":{{\"schema\":{{\"type\":\"object\",\"properties\":{{\"n\":{s}}},\"additionalProperties\":false}}}}}}}}", .{property});
        defer alloc.free(json);
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, CompiledTableValidator.init(alloc, json));
    }
    var old = try CompiledTableValidator.init(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer","format":"int16"}},"additionalProperties":false}}}}
    );
    defer old.deinit(alloc);
    const runtime = try deriveRuntimeTableSchema(alloc, old.schema);
    defer storage_schema.freeSchema(alloc, runtime);
    try std.testing.expect(runtime.relational_columns[0].sql_element_type == null);
    var wide = try std.json.parseFromSlice(std.json.Value, alloc, "{\"n\":9007199254740993}", .{ .parse_numbers = false });
    defer wide.deinit();
    try old.prepareValue(wide.arena.allocator(), alloc, &wide.value);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, CompiledTableValidator.init(alloc,
        \\{"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer","x-antfly-sql-type":"int16"}}}}}}
    ));
}

test "relational index system SQL public scalar preparation cleans up every allocation failure" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var validator = try CompiledTableValidator.init(alloc, precise_sql_fixture);
            defer validator.deinit(alloc);
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"id\":\"{A0EEBC999C0B4EF8BB6D6BB9BD380A11}\",\"f\":0.1}", .{ .parse_numbers = false });
            defer parsed.deinit();
            try validator.prepareValue(parsed.arena.allocator(), alloc, &parsed.value);
            try validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "relational index system SQL precise generated values normalize before dependencies CHECK and restore verification" {
    const alloc = std.testing.allocator;
    var validator = try CompiledTableValidator.init(alloc,
        \\{"storage_mode":"relational","default_type":"row","generated_columns":[{"column":"f","expression":{"op":"literal","type":"number","value":0.1}},{"column":"g","expression":{"op":"column","column":"f"}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"f":{"type":"number","x-antfly-sql-type":"float32","minimum":0.100000001},"g":{"type":"number","x-antfly-sql-type":"float64"}},"additionalProperties":false}}}}
    );
    defer validator.deinit(alloc);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"f\":\"output-only\"}", .{});
    defer parsed.deinit();
    try validator.prepareValue(parsed.arena.allocator(), alloc, &parsed.value);
    const rounded: f64 = @as(f32, 0.1);
    try std.testing.expectEqual(rounded, parsed.value.object.get("f").?.float);
    try std.testing.expectEqual(rounded, parsed.value.object.get("g").?.float);
    try validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true);
    parsed.value.object.getPtr("g").?.* = .{ .float = 0.1 };
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.prepareTypedValue(parsed.arena.allocator(), alloc, &parsed.value, &.{}, true));
}

test "relational index system SQL JSONB domain rejects nested NUL on ingress and field-local restore" {
    const alloc = std.testing.allocator;
    var validator = try CompiledTableValidator.init(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"j":{"type":"json","x-antfly-sql-type":"jsonb"}},"additionalProperties":false}}}}
    );
    defer validator.deinit(alloc);
    try std.testing.expect(!validator.restore.full_root);
    try std.testing.expectEqualSlices(usize, &.{0}, validator.restore.properties);
    for ([_][]const u8{
        \\{"j":{"nested":["a\u0000b"]}}
        ,
        \\{"j":{"invalid\u0000key":1}}
    }) |json| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, json, .{ .parse_numbers = false });
        defer parsed.deinit();
        try std.testing.expectError(error.InvalidBatchRequest, validator.prepareValue(parsed.arena.allocator(), alloc, &parsed.value));
        const cell = parsed.value.object.get("j").?;
        try std.testing.expectError(error.InvalidBatchRequest, impl.validateRelationalRestoreProperty(alloc, validator.schema, 0, &cell, &validator.execution, false));
    }
}

test "compiled CHECK validation preserves exact integers NULL and collation" {
    const alloc = std.testing.allocator;
    var compiled = try CompiledTableValidator.init(alloc, compiled_check_fixture);
    defer compiled.deinit(alloc);
    const cases = [_]struct { json: []const u8, valid: bool }{
        .{ .json = "{\"id\":9007199254740993,\"name\":\"active\"}", .valid = true },
        .{ .json = "{\"id\":9007199254740992,\"name\":\"active\"}", .valid = false },
        .{ .json = "{\"name\":\"Active\"}", .valid = true },
        .{ .json = "{\"id\":9007199254740993}", .valid = false },
        .{ .json = "{\"name\":\"inactive\"}", .valid = false },
    };
    for (cases) |case| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, case.json, .{ .parse_numbers = false });
        defer parsed.deinit();
        if (case.valid) try compiled.validateValue(alloc, &parsed.value) else try std.testing.expectError(error.RelationalCheckViolation, compiled.validateValue(alloc, &parsed.value));
    }
}

test "compiled CHECK preparation and validation clean up every allocation failure" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var compiled = try CompiledTableValidator.init(alloc, compiled_check_fixture);
            defer compiled.deinit(alloc);
            const runtime = try deriveRuntimeTableSchema(alloc, compiled.schema);
            defer storage_schema.freeSchema(alloc, runtime);
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"id\":9007199254740993,\"name\":\"active\"}", .{ .parse_numbers = false });
            defer parsed.deinit();
            try compiled.validateValue(alloc, &parsed.value);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "compiled CHECK declarations reject malformed and unsupported constraints" {
    const alloc = std.testing.allocator;
    const cases = [_][]const u8{
        "[{\"name\":\"x\",\"column\":\"missing\",\"op\":\"eq\",\"value\":1}]",
        "[{\"name\":\"x\",\"column\":\"id\",\"op\":\"sideways\",\"value\":1}]",
        "[{\"name\":\"x\",\"column\":\"id\",\"op\":\"eq\",\"value\":1.5}]",
        "[{\"name\":\"x\",\"column\":\"id\",\"op\":\"eq\",\"value\":\"9223372036854775808\"}]",
        "[{\"name\":\"x\",\"column\":\"id\",\"op\":\"is_null\",\"value\":1}]",
        "[{\"name\":\"x\",\"column\":\"id\",\"op\":\"eq\",\"value\":1,\"validation_state\":\"enforced\"}]",
        "[{\"name\":\"x\",\"column\":\"id\",\"op\":\"eq\"},{\"name\":\"x\",\"column\":\"id\",\"op\":\"ne\"}]",
        "[{\"name\":\"x\",\"column\":\"id\",\"op\":\"eq\",\"value\":1,\"collation\":\"ci\"}]",
    };
    for (cases) |checks| {
        const encoded = try std.mem.concat(alloc, u8, &.{
            "{\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}},\"checks\":",
            checks,
            "}",
        });
        defer alloc.free(encoded);
        var parsed = parseValidatedTableSchema(alloc, encoded) catch |err| {
            try std.testing.expectEqual(error.InvalidSchemaUpdateRequest, err);
            continue;
        };
        defer parsed.deinit(alloc);
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, deriveRuntimeTableSchema(alloc, parsed));
    }
}

const compiled_validator_fixture =
    \\{"default_type":"row","enforce_types":true,"document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"string","pattern":"^(ab|cd)+$"},"b":{"type":"integer"},"c":{"type":"boolean"},"d":{"type":"string"},"e":{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"},"c":{"type":"integer"},"d":{"type":"integer"},"e":{"type":"string","pattern":"^x$"}},"additionalProperties":false}},"patternProperties":{"^tag_":{"type":"string","pattern":"^x$"}},"additionalProperties":false}}}}
;

test "compiled validator reuses wide nested property dispatch and deduplicates patterns" {
    const alloc = std.testing.allocator;
    var compiled = try CompiledTableValidator.init(alloc, compiled_validator_fixture);
    defer compiled.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 2), compiled.execution.properties.count());
    try std.testing.expectEqual(@as(u32, 3), compiled.execution.patterns.count());
    const cases = [_]struct { json: []const u8, valid: bool }{
        .{ .json = "{\"a\":\"abcd\",\"b\":1,\"c\":true,\"d\":\"ok\",\"e\":{\"a\":1,\"e\":\"x\"},\"tag_1\":\"x\"}", .valid = true },
        .{ .json = "{\"a\":\"ac\"}", .valid = false },
        .{ .json = "{\"e\":{\"e\":\"y\"}}", .valid = false },
        .{ .json = "{\"e\":{\"unknown\":1}}", .valid = false },
        .{ .json = "{\"tag_1\":\"y\"}", .valid = false },
        .{ .json = "{\"unknown\":1}", .valid = false },
    };
    for (0..3) |_| for (cases) |case| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, case.json, .{ .parse_numbers = false });
        defer parsed.deinit();
        if (case.valid) {
            try compiled.validateValue(alloc, &parsed.value);
            try impl.validateDocumentValueWithPhysicalFields(alloc, compiled.schema, &parsed.value, compiled.physical_fields);
        } else {
            try std.testing.expectError(error.InvalidBatchRequest, compiled.validateValue(alloc, &parsed.value));
            try std.testing.expectError(error.InvalidBatchRequest, impl.validateDocumentValueWithPhysicalFields(alloc, compiled.schema, &parsed.value, compiled.physical_fields));
        }
    };
}

test "compiled table validates a declared pattern exactly once" {
    const alloc = std.testing.allocator;
    var compiled = try CompiledTableValidator.init(alloc,
        \\{"default_type":"row","enforce_types":true,"document_schemas":{"row":{"schema":{"type":"object","properties":{"value":{"type":"string","pattern":"^[a-z]+$"}},"required":["value"],"additionalProperties":false}}}}
    );
    defer compiled.deinit(alloc);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"value\":\"abc\"}", .{});
    defer parsed.deinit();
    var once = std.testing.FailingAllocator.init(alloc, .{});
    const pattern = compiled.execution.patterns.getPtr("^[a-z]+$").?;
    try std.testing.expect(try pattern.matches(once.allocator(), "abc"));
    var validation = std.testing.FailingAllocator.init(alloc, .{});
    try compiled.validateValue(validation.allocator(), &parsed.value);
    try std.testing.expectEqual(once.allocations, validation.allocations);
    try std.testing.expectEqual(once.allocated_bytes, validation.allocated_bytes);
}

test "single declared-member validation preserves closed document root policies" {
    const alloc = std.testing.allocator;
    var compiled = try CompiledTableValidator.init(alloc,
        \\{"default_type":"doc","ttl_duration_ns":1,"ttl_field":"expires_at","document_schemas":{"doc":{"schema":{"type":"object","properties":{"value":{"type":"string"}},"additionalProperties":false}}}}
    );
    defer compiled.deinit(alloc);
    // TTL dispatch must not bypass the document root's closed-object check.
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"value\":\"ok\",\"expires_at\":1}", .{});
    defer parsed.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, compiled.validateValue(alloc, &parsed.value));
}

test "compiled validator construction cleans up allocation failures without consuming borrowed schema" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator, schema: ParsedTableSchema) !void {
            var compiled = try CompiledTableValidator.initParsed(alloc, schema);
            defer compiled.deinit(alloc);
        }
    };
    var schema = try parseValidatedTableSchema(std.testing.allocator, compiled_validator_fixture);
    defer schema.deinit(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{schema});
}

fn derivePhysicalFieldValidations(
    alloc: std.mem.Allocator,
    schema: ParsedTableSchema,
) ![]impl.PhysicalFieldValidation {
    var out = std.ArrayListUnmanaged(impl.PhysicalFieldValidation).empty;
    defer out.deinit(alloc);
    // Error defers run in reverse order: release the owned strings before
    // destroying the array that contains their descriptors.
    errdefer freePhysicalFieldValidationItems(alloc, out.items);
    var seen_types = std.StringHashMapUnmanaged(u16).empty;
    defer seen_types.deinit(alloc);
    for (schema.document_schemas) |document_schema| {
        for (document_schema.properties) |property| {
            try appendPhysicalDocumentFieldValidations(alloc, &out, &seen_types, property.name, property);
        }
        for (document_schema.all_of) |variant| {
            try appendPhysicalDocumentFieldValidations(alloc, &out, &seen_types, "", variant);
        }
        for (document_schema.any_of) |variant| {
            try appendPhysicalDocumentFieldValidations(alloc, &out, &seen_types, "", variant);
        }
        for (document_schema.one_of) |variant| {
            try appendPhysicalDocumentFieldValidations(alloc, &out, &seen_types, "", variant);
        }
    }
    std.mem.sort(impl.PhysicalFieldValidation, out.items, {}, physicalFieldValidationLessThan);
    return try out.toOwnedSlice(alloc);
}

fn appendPhysicalDocumentFieldValidations(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(impl.PhysicalFieldValidation),
    seen_types: *std.StringHashMapUnmanaged(u16),
    path: []const u8,
    property: impl.DocumentProperty,
) anyerror!void {
    if (property.antfly_index != null and !property.antfly_index.?) return;
    if (property.antfly_field) |mapping| {
        try appendPhysicalFieldMappingValidation(alloc, out, seen_types, path, mapping);
    }
    if (property.root_ref) return;
    if (property.item) |item| {
        try appendPhysicalDocumentFieldValidations(alloc, out, seen_types, path, item.*);
    }
    for (property.properties) |child| {
        const child_path = try appendPath(alloc, path, child.name);
        defer alloc.free(child_path);
        try appendPhysicalDocumentFieldValidations(alloc, out, seen_types, child_path, child);
    }
    for (property.all_of) |variant| {
        try appendPhysicalDocumentFieldValidations(alloc, out, seen_types, path, variant);
    }
    for (property.any_of) |variant| {
        try appendPhysicalDocumentFieldValidations(alloc, out, seen_types, path, variant);
    }
    for (property.one_of) |variant| {
        try appendPhysicalDocumentFieldValidations(alloc, out, seen_types, path, variant);
    }
}

fn appendPhysicalFieldMappingValidation(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(impl.PhysicalFieldValidation),
    seen_types: *std.StringHashMapUnmanaged(u16),
    source_field: []const u8,
    mapping: impl.DynamicTemplate,
) !void {
    if (source_field.len == 0) return error.InvalidSchemaUpdateRequest;
    try appendUniquePhysicalFieldValidation(alloc, out, seen_types, source_field, parseRuntimeFieldType(mapping.field_type orelse "text"));
    for (mapping.fields) |subfield| {
        try appendUniquePhysicalFieldValidation(alloc, out, seen_types, source_field, parseRuntimeFieldType(subfield.field_type orelse "text"));
    }
}

fn appendUniquePhysicalFieldValidation(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(impl.PhysicalFieldValidation),
    seen_types: *std.StringHashMapUnmanaged(u16),
    source_field: []const u8,
    field_type: storage_schema.AntflyType,
) !void {
    const type_mask = @as(u16, 1) << @intCast(@backingInt(field_type));
    if (seen_types.getPtr(source_field)) |mask| {
        if (mask.* & type_mask != 0) return;
        const owned_source = try alloc.dupe(u8, source_field);
        out.append(alloc, .{
            .source_field = owned_source,
            .field_type = field_type,
        }) catch |err| {
            alloc.free(owned_source);
            return err;
        };
        mask.* |= type_mask;
        return;
    }
    const owned_source = try alloc.dupe(u8, source_field);
    out.append(alloc, .{
        .source_field = owned_source,
        .field_type = field_type,
    }) catch |err| {
        alloc.free(owned_source);
        return err;
    };
    seen_types.put(alloc, owned_source, type_mask) catch |err| {
        out.items.len -= 1;
        alloc.free(owned_source);
        return err;
    };
}

fn physicalFieldValidationLessThan(_: void, a: impl.PhysicalFieldValidation, b: impl.PhysicalFieldValidation) bool {
    const order = std.mem.order(u8, a.source_field, b.source_field);
    if (order != .eq) return order == .lt;
    return @backingInt(a.field_type) < @backingInt(b.field_type);
}

fn freePhysicalFieldValidations(alloc: std.mem.Allocator, fields: []impl.PhysicalFieldValidation) void {
    freePhysicalFieldValidationItems(alloc, fields);
    if (fields.len > 0) alloc.free(fields);
}

fn freePhysicalFieldValidationItems(alloc: std.mem.Allocator, fields: []impl.PhysicalFieldValidation) void {
    for (fields) |field| alloc.free(field.source_field);
}

pub fn documentPropertyAllowsNull(property: impl.DocumentProperty) bool {
    return impl.documentPropertyAllowsNull(property);
}

pub fn documentPropertyUsesJsonEncoding(property: impl.DocumentProperty) bool {
    return impl.documentPropertyUsesJsonEncoding(property);
}

fn jsonColumn(schema: ParsedTableSchema, name: []const u8) bool {
    for (schema.document_schemas) |document| for (document.properties) |property| {
        if (std.mem.eql(u8, name, property.name) and runtimeRelationalColumnType(property) == .json) return true;
    };
    return false;
}

fn jsonExpressionOp(name: []const u8) bool {
    inline for (.{ "jsonb_typeof", "jsonb_array_length", "jsonb_extract_path", "jsonb_extract_path_text" }) |op| if (std.mem.eql(u8, name, op)) return true;
    return false;
}

fn jsonExpressionWire(schema: ParsedTableSchema, expression: anytype, depth: usize) bool {
    if (depth >= @import("relational_expression.zig").max_depth) return false;
    if (jsonExpressionOp(@tagName(expression.op))) return true;
    if (expression.type) |kind| if (std.mem.eql(u8, @tagName(kind), "json")) return true;
    if (expression.column) |name| if (jsonColumn(schema, name)) return true;
    if (expression.args) |args| for (args) |arg| if (jsonExpressionWire(schema, arg, depth + 1)) return true;
    return false;
}

fn jsonExpressionJson(schema: ParsedTableSchema, expression: std.json.Value, depth: usize) bool {
    if (depth >= @import("relational_expression.zig").max_depth or expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string and jsonExpressionOp(op.string)) return true;
    if (expression.object.get("type")) |kind| if (kind == .string and std.mem.eql(u8, kind.string, "json")) return true;
    if (expression.object.get("column")) |name| if (name == .string and jsonColumn(schema, name.string)) return true;
    if (expression.object.get("args")) |args| if (args == .array) {
        for (args.array.items) |arg| if (jsonExpressionJson(schema, arg, depth + 1)) return true;
    };
    return false;
}

fn requiresJsonExpressions(schema: ParsedTableSchema) bool {
    if (schema.storage_mode != .relational and !impl.hasDocumentExpressions(schema)) return false;
    if (schema.checks) |checks| for (checks.value) |check| {
        if (check.column) |name| if (jsonColumn(schema, name)) return true;
        if (check.expression) |expression| if (jsonExpressionWire(schema, expression, 0)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (jsonExpressionWire(schema, expression, 0)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (jsonExpressionWire(schema, expression, 0)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) {
                if (entry.object.get("column")) |name| if (name == .string and jsonColumn(schema, name.string)) return true;
                if (entry.object.get("expression")) |expression| if (jsonExpressionJson(schema, expression, 0)) return true;
            }
        };
    };
    return false;
}

test "relational index system public JSON expressions derive identical full check and index capabilities" {
    const a = std.testing.allocator;
    const base =
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"j":{"type":"json","x-antfly-sql-type":"jsonb","nullable":true},"label":{"type":"keyword","nullable":true}},"additionalProperties":false}}}}
    ;
    for ([_][]const u8{
        \\"generated_columns":[{"column":"label","expression":{"op":"jsonb_extract_path_text","args":[{"op":"column","column":"j"},{"op":"literal","type":"string","value":"n"}]}}]
        ,
        \\"column_defaults":[{"column":"j","expression":{"op":"literal","type":"json","json_null":true}}]
        ,
        \\"checks":[{"name":"json_kind","expression":{"op":"eq","args":[{"op":"jsonb_typeof","args":[{"op":"column","column":"j"}]},{"op":"literal","type":"string","value":"object"}]}}]
        ,
        \\"relational_indexes":[{"name":"json_kind","keys":[{"expression":{"op":"jsonb_typeof","args":[{"op":"column","column":"j"}]},"result_type":"string"}]}]
        ,
        \\"unique_constraints":[{"name":"json_kind","keys":[{"expression":{"op":"jsonb_typeof","args":[{"op":"column","column":"j"}]},"result_type":"string"}]}]
    }) |declaration| {
        const source = try std.mem.concat(a, u8, &.{ base[0 .. base.len - 1], ",", declaration, "}" });
        defer a.free(source);
        var validator = try CompiledTableValidator.init(a, source);
        defer validator.deinit(a);
        const full = try deriveRuntimeTableSchema(a, validator.schema);
        defer storage_schema.freeSchema(a, full);
        const reduced = try deriveRelationalCheckLayout(a, validator.schema);
        defer storage_schema.freeSchema(a, reduced);
        try std.testing.expect(full.requires_json_expressions);
        try std.testing.expect(reduced.requires_json_expressions);
        const bytes = try storage_schema.serializeSchema(a, full);
        defer a.free(bytes);
        const restored = try storage_schema.deserializeSchema(a, bytes);
        defer storage_schema.freeSchema(a, restored);
        try std.testing.expect(restored.requires_json_expressions);
        try std.testing.expect(restored.requires_jsonb_display);
        var catalog: @import("../storage/db/table_catalog.zig").Catalog = .{ .mode_initialized = true, .storage_mode = .relational, .active_schema_version = full.version, .schema_format_version = 29 };
        try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(restored));
        catalog.schema_format_version = 30;
        try catalog.validateForSchema(restored);
    }
    var ordinary = try impl.parseSchema(a, base);
    defer ordinary.deinit(a);
    try std.testing.expect(!requiresJsonExpressions(ordinary));
}

test "relational index system public JSON null defaults survive omitted SDK values and generated consumers" {
    const a = std.testing.allocator;
    var validator = try CompiledTableValidator.init(a,
        \\{"storage_mode":"relational","default_type":"row","column_defaults":[{"column":"j","expression":{"op":"literal","type":"json","json_null":true}}],"generated_columns":[{"column":"kind","expression":{"op":"jsonb_typeof","args":[{"op":"column","column":"j"}]}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"j":{"type":"json","x-antfly-sql-type":"jsonb","nullable":true},"kind":{"type":"keyword","nullable":true}},"additionalProperties":false}}}}
    );
    defer validator.deinit(a);
    var document = try std.json.parseFromSlice(std.json.Value, a, "{}", .{});
    defer document.deinit();
    const prepared = try validator.prepareTypedValueWithNulls(document.arena.allocator(), a, &document.value, &.{}, false);
    defer prepared.deinit(document.arena.allocator());
    try std.testing.expectEqual(std.json.Value.null, document.value.object.get("j").?);
    try std.testing.expectEqualStrings("null", document.value.object.get("kind").?.string);
    try std.testing.expectEqual(@as(usize, 1), prepared.fields.len);
    try std.testing.expectEqualStrings("j", prepared.fields[0]);
    try validator.prepareTypedValue(document.arena.allocator(), a, &document.value, prepared.fields, true);
    document.value.object.getPtr("kind").?.* = .{ .string = "object" };
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.prepareTypedValue(document.arena.allocator(), a, &document.value, prepared.fields, true));
}

fn requiresJsonbDisplay(schema: ParsedTableSchema) bool {
    if (schema.storage_mode != .relational and !impl.hasDocumentExpressions(schema)) return false;
    for (schema.document_schemas) |document| for (document.properties) |property| {
        if (documentPropertyUsesJsonEncoding(property)) return true;
    };
    return false;
}

fn jsonbArrayJson(expression: std.json.Value, depth: usize) bool {
    if (depth > 16 or expression != .object) return false;
    if (expression.object.get("sql_type")) |kind| if (kind == .string and std.mem.eql(u8, kind.string, "jsonb")) {
        if (expression.object.get("type")) |ty| if (ty == .string and std.mem.eql(u8, ty.string, "sql_array")) return true;
        if (expression.object.get("op")) |op| if (op == .string and std.mem.eql(u8, op.string, "array")) return true;
    };
    if (expression.object.get("args")) |args| if (args == .array) for (args.array.items) |arg| {
        if (jsonbArrayJson(arg, depth + 1)) return true;
    };
    return false;
}

fn jsonbArrayWire(expression: anytype, depth: usize) bool {
    if (depth > 16) return false;
    if (expression.sql_type == .jsonb and (expression.type == .sql_array or expression.op == .array)) return true;
    if (expression.args) |args| for (args) |arg| if (jsonbArrayWire(arg, depth + 1)) return true;
    return false;
}

fn requiresJsonbArrayDisplay(schema: ParsedTableSchema) bool {
    if (schema.storage_mode != .relational and !impl.hasDocumentExpressions(schema)) return false;
    for (schema.document_schemas) |document| for (document.properties) |property| {
        if (property.field_type) |kind| {
            if (std.mem.eql(u8, kind, "sql_array") and property.sql_type == .jsonb) return true;
        }
    };
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression) |expression| {
        if (jsonbArrayWire(expression, 0)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (jsonbArrayWire(expression, 0)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (jsonbArrayWire(expression, 0)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) if (entry.object.get("expression")) |expression| if (jsonbArrayJson(expression, 0)) return true;
        };
    };
    return false;
}

pub const documentDateTimeToNs = impl.documentDateTimeToNs;
pub const documentIntegerToI64 = impl.documentIntegerToI64;
pub const documentNumberToF64 = impl.documentNumberToF64;

fn typedNumericJson(expression: std.json.Value, depth: usize, predicate: bool) bool {
    if (depth > 16 or expression != .object) return false;
    if (!predicate and expression.object.contains("sql_type")) return true;
    if (expression.object.get("op")) |op| if (op == .string and expressionCapabilityOp(op.string, predicate)) return true;
    if (expression.object.get("args")) |args| if (args == .array) for (args.array.items) |arg| {
        if (typedNumericJson(arg, depth + 1, predicate)) return true;
    };
    return false;
}

fn expressionCapabilityOp(op: []const u8, predicate: bool) bool {
    const names: []const []const u8 = if (predicate) &.{ "modulo", "in_list", "not_in_list" } else &.{ "cast", "case_when" };
    for (names) |name| if (std.mem.eql(u8, op, name)) return true;
    return false;
}

fn typedNumericWire(expression: anytype, depth: usize, predicate: bool) bool {
    if (depth > 16) return false;
    if ((!predicate and expression.sql_type != null) or expressionCapabilityOp(@tagName(expression.op), predicate)) return true;
    if (expression.args) |args| for (args) |arg| if (typedNumericWire(arg, depth + 1, predicate)) return true;
    return false;
}

fn requiresConstantIndexPredicates(schema: ParsedTableSchema) bool {
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.where orelse &.{}) |condition| if (condition.constant != null) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| {
        for (constraint.where orelse &.{}) |condition| if (condition.constant != null) return true;
    };
    return false;
}

fn textExpressionJson(expression: std.json.Value, depth: usize) bool {
    if (depth > 16 or expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string and
        (std.mem.eql(u8, op.string, "replace") or std.mem.eql(u8, op.string, "md5"))) return true;
    if (expression.object.get("args")) |args| if (args == .array) for (args.array.items) |arg| {
        if (textExpressionJson(arg, depth + 1)) return true;
    };
    return false;
}

fn textExpressionWire(expression: anytype, depth: usize) bool {
    if (depth > 16) return false;
    if (expression.op == .replace or expression.op == .md5) return true;
    if (expression.args) |args| for (args) |arg| if (textExpressionWire(arg, depth + 1)) return true;
    return false;
}

fn requiresTextExpressions(schema: ParsedTableSchema) bool {
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression) |expression| {
        if (textExpressionWire(expression, 0)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (textExpressionWire(expression, 0)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (textExpressionWire(expression, 0)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) if (entry.object.get("expression")) |expression| if (textExpressionJson(expression, 0)) return true;
        };
    };
    return false;
}

fn stringLengthJson(expression: std.json.Value, depth: usize) bool {
    if (depth > 16 or expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string and
        (std.mem.eql(u8, op.string, "length") or std.mem.eql(u8, op.string, "octet_length") or std.mem.eql(u8, op.string, "bit_length"))) return true;
    if (expression.object.get("args")) |args| if (args == .array) for (args.array.items) |arg| {
        if (stringLengthJson(arg, depth + 1)) return true;
    };
    return false;
}

fn stringLengthWire(expression: anytype, depth: usize) bool {
    if (depth > 16) return false;
    if (expression.op == .length or expression.op == .octet_length or expression.op == .bit_length) return true;
    if (expression.args) |args| for (args) |arg| if (stringLengthWire(arg, depth + 1)) return true;
    return false;
}

fn requiresStringLengths(schema: ParsedTableSchema) bool {
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression) |expression| {
        if (stringLengthWire(expression, 0)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (stringLengthWire(expression, 0)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (stringLengthWire(expression, 0)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) if (entry.object.get("expression")) |expression| if (stringLengthJson(expression, 0)) return true;
        };
    };
    return false;
}

fn numericFunctionName(name: []const u8) bool {
    return std.meta.stringToEnum(@import("../sql/numeric/functions.zig").Function, name) != null;
}

fn numericFunctionJson(expression: std.json.Value, depth: usize) bool {
    if (depth > 16 or expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string and numericFunctionName(op.string)) return true;
    if (expression.object.get("args")) |args| if (args == .array) for (args.array.items) |arg| {
        if (numericFunctionJson(arg, depth + 1)) return true;
    };
    return false;
}

fn numericFunctionWire(expression: anytype, depth: usize) bool {
    if (depth > 16) return false;
    if (numericFunctionName(@tagName(expression.op))) return true;
    if (expression.args) |args| for (args) |arg| if (numericFunctionWire(arg, depth + 1)) return true;
    return false;
}

fn requiresNumericFunctions(schema: ParsedTableSchema) bool {
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression) |expression| {
        if (numericFunctionWire(expression, 0)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (numericFunctionWire(expression, 0)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (numericFunctionWire(expression, 0)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) if (entry.object.get("expression")) |expression| if (numericFunctionJson(expression, 0)) return true;
        };
    };
    return false;
}

test "relational index system SQL durable numeric capability covers every declaration owner" {
    const a = std.testing.allocator;
    // Folded immutable defaults retain literal/type capabilities; they do not
    // require a function implementation that no longer appears in the program.
    for ([_]struct { sql: []const u8, runtime_function: bool }{
        .{ .sql = "CREATE TABLE t (n numeric, g numeric GENERATED ALWAYS AS (round(n,2)) STORED)", .runtime_function = true },
        .{ .sql = "CREATE TABLE t (n numeric DEFAULT sqrt(2::numeric))", .runtime_function = false },
        .{ .sql = "CREATE TABLE t (n numeric, CHECK (sign(n) >= 0))", .runtime_function = true },
        .{ .sql = "CREATE TABLE t (n double precision, g double precision GENERATED ALWAYS AS (ceil(n)) STORED)", .runtime_function = true },
    }) |case| {
        const sql = case.sql;
        var compiled = try @import("../sql/compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        const bytes = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, compiled.statement.create_table);
        defer a.free(bytes);
        errdefer std.debug.print("capability declaration SQL={s} schema={s}\n", .{ sql, bytes });
        var parsed = try parseValidatedTableSchema(a, bytes);
        defer parsed.deinit(a);
        const runtime = try deriveRuntimeTableSchema(a, parsed);
        defer storage_schema.freeSchema(a, runtime);
        const checks_layout = try deriveRelationalCheckLayout(a, parsed);
        defer storage_schema.freeSchema(a, checks_layout);
        try std.testing.expectEqual(case.runtime_function, runtime.requires_numeric_functions);
        try std.testing.expectEqual(case.runtime_function, checks_layout.requires_numeric_functions);
        const serialized = try storage_schema.serializeSchema(a, runtime);
        defer a.free(serialized);
        const restored = try storage_schema.deserializeSchema(a, serialized);
        defer storage_schema.freeSchema(a, restored);
        try std.testing.expectEqual(case.runtime_function, restored.requires_numeric_functions);
    }
}

test "relational index system SQL durable numeric capability covers index and UNIQUE keys" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "CREATE INDEX n_idx ON t ((round(n,2)))", "CREATE UNIQUE INDEX n_idx ON t ((round(n,2)))" }) |sql| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        var create = try @import("../sql/compiler.zig").compile(a, "CREATE TABLE t (n numeric)", .{});
        defer create.deinit();
        const base = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(owned, create.statement.create_table);
        var public = try std.json.parseFromSliceLeaky(std.json.Value, owned, base, .{ .parse_numbers = false });
        var index = try @import("../sql/compiler.zig").compile(a, sql, .{});
        defer index.deinit();
        _ = try @import("../sql/schema_ddl.zig").apply(owned, &public, index.statement.catalog_ddl);
        const encoded = try std.json.Stringify.valueAlloc(owned, public, .{});
        var parsed = try parseValidatedTableSchema(a, encoded);
        defer parsed.deinit(a);
        const runtime = try deriveRuntimeTableSchema(a, parsed);
        defer storage_schema.freeSchema(a, runtime);
        try std.testing.expect(runtime.requires_numeric_functions);
        if (std.mem.indexOf(u8, sql, "UNIQUE") != null) {
            // Isolate the constraint owner: an accompanying physical index
            // must not be the only reason the capability is detected.
            var unique_only = parsed;
            unique_only.relational_indexes = null;
            try std.testing.expect(requiresNumericFunctions(unique_only));
        }
    }
}

test "relational index system SQL durable text capability covers every declaration owner" {
    const a = std.testing.allocator;
    // Folded immutable defaults retain literal/type capabilities; they do not
    // require a function implementation that no longer appears in the program.
    for ([_]struct { sql: []const u8, runtime_function: bool }{
        .{ .sql = "CREATE TABLE t (s text, g text GENERATED ALWAYS AS (md5(s)) STORED)", .runtime_function = true },
        .{ .sql = "CREATE TABLE t (s text DEFAULT md5('x'))", .runtime_function = false },
        .{ .sql = "CREATE TABLE t (s text, CHECK (md5(s) <> ''))", .runtime_function = true },
        .{ .sql = "CREATE TABLE t (s text, g text GENERATED ALWAYS AS (replace(s,'a','b')) STORED)", .runtime_function = true },
    }) |case| {
        const sql = case.sql;
        var compiled = try @import("../sql/compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        const bytes = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, compiled.statement.create_table);
        defer a.free(bytes);
        errdefer std.debug.print("capability declaration SQL={s} schema={s}\n", .{ sql, bytes });
        var parsed = try parseValidatedTableSchema(a, bytes);
        defer parsed.deinit(a);
        const runtime = try deriveRuntimeTableSchema(a, parsed);
        defer storage_schema.freeSchema(a, runtime);
        const checks_layout = try deriveRelationalCheckLayout(a, parsed);
        defer storage_schema.freeSchema(a, checks_layout);
        try std.testing.expectEqual(case.runtime_function, runtime.requires_text_expressions);
        try std.testing.expectEqual(case.runtime_function, checks_layout.requires_text_expressions);
        const serialized = try storage_schema.serializeSchema(a, runtime);
        defer a.free(serialized);
        const restored = try storage_schema.deserializeSchema(a, serialized);
        defer storage_schema.freeSchema(a, restored);
        try std.testing.expectEqual(case.runtime_function, restored.requires_text_expressions);
    }
}

fn requiresTypedExpressions(schema: ParsedTableSchema, predicate: bool) bool {
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression) |expression| {
        if (typedNumericWire(expression, 0, predicate)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (typedNumericWire(expression, 0, predicate)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (typedNumericWire(expression, 0, predicate)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) if (entry.object.get("expression")) |expression| if (typedNumericJson(expression, 0, predicate)) return true;
        };
    };
    return false;
}

const NumericCapability = enum { values, modifiers };

fn numericExpressionJson(value: std.json.Value, depth: usize, capability: NumericCapability) bool {
    if (depth > 16 or value != .object) return false;
    if (capability == .modifiers) {
        if (value.object.contains("numeric_modifier")) return true;
    } else for ([_][]const u8{ "type", "sql_type" }) |field| if (value.object.get(field)) |kind| {
        if (kind == .string and std.mem.eql(u8, kind.string, "numeric")) return true;
    };
    if (value.object.get("args")) |args| if (args == .array) for (args.array.items) |arg| {
        if (numericExpressionJson(arg, depth + 1, capability)) return true;
    };
    return false;
}

test "relational declarations exact NUMERIC generated programs publish capability for integer output" {
    const a = std.testing.allocator;
    var validator = try CompiledTableValidator.init(a,
        \\{"storage_mode":"relational","default_type":"row","generated_columns":[{"column":"n","expression":{"op":"cast","type":"integer","sql_type":"int64","args":[{"op":"literal","type":"numeric","value":"9007199254740993.5"}]}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"}},"additionalProperties":false}}}}
    );
    defer validator.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_exact_numeric_expressions);
    const bytes = try storage_schema.serializeSchema(a, runtime);
    defer a.free(bytes);
    const restored = try storage_schema.deserializeSchema(a, bytes);
    defer storage_schema.freeSchema(a, restored);
    try std.testing.expect(restored.requires_exact_numeric_expressions);
    var document = try std.json.parseFromSlice(std.json.Value, a, "{}", .{});
    defer document.deinit();
    try validator.prepareValue(document.arena.allocator(), a, &document.value);
    try std.testing.expectEqual(@as(i64, 9007199254740994), document.value.object.get("n").?.integer);
}

test "relational declarations NUMERIC cast modifiers publish capability for nonnumeric results" {
    const a = std.testing.allocator;
    // The bigint default folds to a literal. CHECK programs retain their
    // typed casts, including constant operands, and need both capabilities.
    for ([_]struct { sql: []const u8, requires_modifiers: bool, requires_values: bool }{
        .{ .sql = "CREATE TABLE t (n bigint DEFAULT CAST(CAST(1.245 AS numeric(4,2)) AS bigint))", .requires_modifiers = false, .requires_values = false },
        .{ .sql = "CREATE TABLE t (source numeric, n bigint GENERATED ALWAYS AS (CAST(CAST(source AS numeric(4,2)) AS bigint)) STORED)", .requires_modifiers = true, .requires_values = true },
        .{ .sql = "CREATE TABLE t (n bigint, CHECK (CAST(n AS numeric(4,2)) > 0))", .requires_modifiers = true, .requires_values = true },
        .{ .sql = "CREATE TABLE t (n bigint, CHECK (CAST(1.245 AS numeric(4,2)) > 0))", .requires_modifiers = true, .requires_values = true },
    }) |case| {
        var compiled = try @import("../sql/compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        const source = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, compiled.statement.create_table);
        defer a.free(source);
        errdefer std.debug.print("NUMERIC capability SQL={s} schema={s}\n", .{ case.sql, source });
        var validator = try CompiledTableValidator.init(a, source);
        defer validator.deinit(a);
        const runtime = try deriveRuntimeTableSchema(a, validator.schema);
        defer storage_schema.freeSchema(a, runtime);
        const checks = try deriveRelationalCheckLayout(a, validator.schema);
        defer storage_schema.freeSchema(a, checks);
        try std.testing.expectEqual(case.requires_values, runtime.requires_exact_numeric_expressions);
        try std.testing.expectEqual(case.requires_values, checks.requires_exact_numeric_expressions);
        try std.testing.expectEqual(case.requires_modifiers, runtime.requires_numeric_modifiers);
        try std.testing.expectEqual(case.requires_modifiers, checks.requires_numeric_modifiers);
        const bytes = try storage_schema.serializeSchema(a, runtime);
        defer a.free(bytes);
        const restored = try storage_schema.deserializeSchema(a, bytes);
        defer storage_schema.freeSchema(a, restored);
        try std.testing.expectEqual(case.requires_modifiers, restored.requires_numeric_modifiers);
        try std.testing.expectEqual(case.requires_values, restored.requires_exact_numeric_expressions);
    }
}

fn requiresExactNumericExpressions(schema: ParsedTableSchema) bool {
    return requiresNumericExpressionCapability(schema, .values);
}

fn arrayColumn(schema: ParsedTableSchema, name: []const u8) bool {
    for (schema.document_schemas) |document| for (document.properties) |property| {
        if (std.mem.eql(u8, name, property.name) and runtimeRelationalColumnType(property) == .sql_array) return true;
    };
    return false;
}

fn arrayExpressionWire(schema: ParsedTableSchema, expression: anytype, depth: usize) bool {
    return arrayFeatureWire(schema, expression, depth, false);
}

fn arrayFeatureWire(schema: ParsedTableSchema, expression: anytype, depth: usize, constructors_only: bool) bool {
    if (depth >= @import("relational_expression.zig").max_depth) return false;
    if (expression.op == .array) return true;
    if (!constructors_only) {
        if (expression.type) |kind| if (std.mem.eql(u8, @tagName(kind), "sql_array")) return true;
        if (expression.column) |name| if (arrayColumn(schema, name)) return true;
    }
    if (expression.args) |args| for (args) |arg| if (arrayFeatureWire(schema, arg, depth + 1, constructors_only)) return true;
    return false;
}

fn arrayExpressionJson(schema: ParsedTableSchema, expression: std.json.Value, depth: usize) bool {
    return arrayFeatureJson(schema, expression, depth, false);
}

fn arrayFeatureJson(schema: ParsedTableSchema, expression: std.json.Value, depth: usize, constructors_only: bool) bool {
    if (depth >= @import("relational_expression.zig").max_depth or expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string and std.mem.eql(u8, op.string, "array")) return true;
    if (!constructors_only) {
        if (expression.object.get("type")) |kind| if (kind == .string and std.mem.eql(u8, kind.string, "sql_array")) return true;
        if (expression.object.get("column")) |name| if (name == .string and arrayColumn(schema, name.string)) return true;
    }
    if (expression.object.get("args")) |args| if (args == .array) {
        for (args.array.items) |arg| if (arrayFeatureJson(schema, arg, depth + 1, constructors_only)) return true;
    };
    return false;
}

fn requiresArrayExpressions(schema: ParsedTableSchema) bool {
    return requiresArrayFeature(schema, false);
}

fn requiresArrayConstructors(schema: ParsedTableSchema) bool {
    return requiresArrayFeature(schema, true);
}

fn requiresArrayFeature(schema: ParsedTableSchema, constructors_only: bool) bool {
    if (schema.checks) |checks| for (checks.value) |check| {
        if (!constructors_only) if (check.column) |name| if (arrayColumn(schema, name)) return true;
        if (check.expression) |expression| if (arrayFeatureWire(schema, expression, 0, constructors_only)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (arrayFeatureWire(schema, expression, 0, constructors_only)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (arrayFeatureWire(schema, expression, 0, constructors_only)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) {
                if (!constructors_only) if (entry.object.get("column")) |name| if (name == .string and arrayColumn(schema, name.string)) return true;
                if (entry.object.get("expression")) |expression| if (arrayFeatureJson(schema, expression, 0, constructors_only)) return true;
            }
        };
    };
    return false;
}

test "relational declarations array constructors fence scalar CHECKs without array columns" {
    const a = std.testing.allocator;
    var parsed = try impl.parseSchema(a,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"}},"additionalProperties":false}}},"checks":[{"name":"hidden_constructor","expression":{"op":"is_null","args":[{"op":"array","sql_type":"int32","args":[]}]}}]}
    );
    defer parsed.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, parsed);
    defer @import("../storage/schema.zig").freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_array_expressions);
    try std.testing.expect(runtime.requires_array_constructors);
    const bytes = try @import("../storage/schema.zig").serializeSchema(a, runtime);
    defer a.free(bytes);
    const restored = try @import("../storage/schema.zig").deserializeSchema(a, bytes);
    defer @import("../storage/schema.zig").freeSchema(a, restored);
    try std.testing.expect(restored.requires_array_constructors);
}

test "relational declarations array expression capability tracks hidden operands and exact names" {
    const a = std.testing.allocator;
    var schema = try impl.parseSchema(a,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"sql_array","x-antfly-sql-type":"int64","nullable":true},"n":{"type":"integer"}},"additionalProperties":false}}}}
    );
    defer schema.deinit(a);
    try std.testing.expect(!requiresArrayExpressions(schema));
    const Case = struct { text: []const u8, expected: bool };
    for ([_]Case{
        .{ .text = "{\"op\":\"array\",\"sql_type\":\"int32\",\"args\":[]}", .expected = true },
        .{ .text = "{\"op\":\"is_null\",\"args\":[{\"op\":\"array\",\"sql_type\":\"int32\",\"args\":[]}]}", .expected = true },
        .{ .text = "{\"op\":\"is_null\",\"args\":[{\"op\":\"column\",\"column\":\"a\"}]}", .expected = true },
        .{ .text = "{\"op\":\"eq\",\"args\":[{\"op\":\"column\",\"column\":\"a\"},{\"op\":\"column\",\"column\":\"a\"}]}", .expected = true },
        .{ .text = "{\"op\":\"is_null\",\"args\":[{\"op\":\"column\",\"column\":\"n\"}]}", .expected = false },
        .{ .text = "{\"op\":\"column\",\"column\":\"aa\"}", .expected = false },
        .{ .text = "{\"op\":\"literal\",\"type\":\"string\",\"value\":\"a\"}", .expected = false },
    }) |case| {
        var expression = try std.json.parseFromSlice(std.json.Value, a, case.text, .{});
        defer expression.deinit();
        var wire = try std.json.parseFromSlice(@import("antfly_schema_openapi").RelationalScalarExpression, a, case.text, .{});
        defer wire.deinit();
        try std.testing.expectEqual(case.expected, arrayExpressionJson(schema, expression.value, 0));
        try std.testing.expectEqual(case.expected, arrayExpressionWire(schema, wire.value, 0));
    }
    var literal = try std.json.parseFromSlice(std.json.Value, a, "{\"op\":\"literal\",\"type\":\"sql_array\",\"sql_type\":\"int64\",\"value\":null}", .{});
    defer literal.deinit();
    try std.testing.expect(arrayExpressionJson(schema, literal.value, 0));
    var defaults = try std.json.parseFromSlice(std.json.Value, a,
        \\[{"column":"n","expression":{"op":"is_null","args":[{"op":"column","column":"a"}]}}]
    , .{});
    defer defaults.deinit();
    schema.column_defaults = defaults;
    defer schema.column_defaults = null;
    try std.testing.expect(requiresArrayExpressions(schema));
}

fn requiresNumericModifiers(schema: ParsedTableSchema) bool {
    for (schema.document_schemas) |document| for (document.properties) |property| {
        if (property.numeric_modifier != null) return true;
    };
    return requiresNumericExpressionCapability(schema, .modifiers);
}

fn requiresNumericExpressionCapability(schema: ParsedTableSchema, capability: NumericCapability) bool {
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression) |expression| {
        if (numericExpressionWire(expression, 0, capability)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (numericExpressionWire(expression, 0, capability)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (numericExpressionWire(expression, 0, capability)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) if (entry.object.get("expression")) |expression| {
                if (numericExpressionJson(expression, 0, capability)) return true;
            };
        };
    };
    return false;
}

fn numericExpressionWire(expression: anytype, depth: usize, capability: NumericCapability) bool {
    if (depth > 16) return false;
    if (capability == .modifiers) {
        if (expression.numeric_modifier != null) return true;
    } else {
        if (expression.type) |kind| if (std.mem.eql(u8, @tagName(kind), "numeric")) return true;
        if (expression.sql_type) |kind| if (std.mem.eql(u8, @tagName(kind), "numeric")) return true;
    }
    if (expression.args) |args| for (args) |arg| if (numericExpressionWire(arg, depth + 1, capability)) return true;
    return false;
}

fn requiresExactNumericValidation(schema: ParsedTableSchema) bool {
    if (schema.storage_mode != .relational and !impl.hasDocumentExpressions(schema)) return false;
    for (schema.document_schemas) |document| for (document.properties) |property| {
        if (runtimeRelationalColumnType(property) == .numeric) return true;
    };
    return false;
}

test "relational index system public JSON SQL DDL retains defaults generated CHECK and expression index semantics" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var create = try @import("../sql/compiler.zig").compile(owned, "CREATE TABLE payloads (j jsonb DEFAULT 'null'::jsonb, kind text GENERATED ALWAYS AS (jsonb_typeof(j)) STORED, n text GENERATED ALWAYS AS (jsonb_extract_path_text(j, 'n')) STORED, CHECK (jsonb_typeof(j) IS NOT NULL))", .{});
    defer create.deinit();
    var public_schema = try std.json.parseFromSliceLeaky(std.json.Value, owned, try @import("../sql/ddl_runtime.zig").createSchemaAlloc(owned, create.statement.create_table), .{ .parse_numbers = false });
    var index = try @import("../sql/compiler.zig").compile(owned, "CREATE INDEX by_json_number ON payloads ((jsonb_extract_path_text(j, 'n'))) INCLUDE (kind)", .{});
    defer index.deinit();
    try std.testing.expect(try @import("../sql/schema_ddl.zig").apply(owned, &public_schema, index.statement.catalog_ddl));
    var validator = try CompiledTableValidator.init(a, try std.json.Stringify.valueAlloc(owned, public_schema, .{}));
    defer validator.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_json_expressions);
    try std.testing.expectEqualStrings("string", @tagName(validator.schema.relational_indexes.?.value[0].keys[0].result_type.?));
    var empty: std.json.Value = .{ .object = .empty };
    const prepared = try validator.prepareTypedValueWithNulls(owned, a, &empty, &.{}, false);
    defer prepared.deinit(owned);
    try std.testing.expectEqualStrings("null", empty.object.get("kind").?.string);
    try std.testing.expectEqual(std.json.Value.null, empty.object.get("n").?);
    try std.testing.expectEqual(@as(usize, 1), prepared.fields.len);
    try std.testing.expectEqualStrings("j", prepared.fields[0]);
    var present = try std.json.parseFromSliceLeaky(std.json.Value, owned, "{\"j\":{\"n\":1.20}}", .{ .parse_numbers = false });
    const present_nulls = try validator.prepareTypedValueWithNulls(owned, a, &present, &.{}, false);
    defer present_nulls.deinit(owned);
    try std.testing.expectEqualStrings("object", present.object.get("kind").?.string);
    try std.testing.expectEqualStrings("1.20", present.object.get("n").?.string);
    try validator.prepareTypedValue(owned, a, &present, present_nulls.fields, true);
    present.object.getPtr("n").?.* = .{ .string = "1.2" };
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.prepareTypedValue(owned, a, &present, present_nulls.fields, true));
    var sql_null = try std.json.parseFromSliceLeaky(std.json.Value, owned, "{\"j\":null}", .{});
    try std.testing.expectError(error.RelationalCheckViolation, validator.prepareTypedValue(owned, a, &sql_null, &.{}, false));
}

test "relational index system original multi column generated declaration matches PostgreSQL values and reader requirements" {
    const a = std.testing.allocator;
    const Input = struct { id: []const u8, status: ?[]const u8, amount: []const u8, fee: []const u8, metadata_json: []const u8 };
    var fixture = try std.json.parseFromSlice(struct { reference: []const u8, id: []const u8, inputs: []const Input, rows: []const [4]?[]const u8 }, a, @embedFile("../sql/fixtures/sql_generated_original_reference.json"), .{});
    defer fixture.deinit();
    try std.testing.expectEqualStrings("PostgreSQL exact SQL", fixture.value.reference);
    var corpus = try @import("../sql/parity_fixtures.zig").Corpus.init(a);
    defer corpus.deinit();
    const original = try corpus.get(fixture.value.id);
    var create = try @import("../sql/compiler.zig").compile(a, original.sql, .{});
    defer create.deinit();
    const schema_json = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, create.statement.create_table);
    defer a.free(schema_json);
    var validator = try CompiledTableValidator.init(a, schema_json);
    defer validator.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_text_expressions);
    try std.testing.expect(runtime.requires_numeric_functions);
    try std.testing.expect(runtime.requires_json_expressions);
    try std.testing.expectEqual(@as(u32, 30), storage_schema.requiredReaderVersion(runtime));
    try std.testing.expectEqual(fixture.value.inputs.len, fixture.value.rows.len);
    for (fixture.value.inputs, fixture.value.rows) |input, expected| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        var row: std.json.Value = .{ .object = .empty };
        try row.object.put(owned, "id", .{ .string = input.id });
        try row.object.put(owned, "status", if (input.status) |status| .{ .string = status } else .null);
        try row.object.put(owned, "amount", .{ .string = input.amount });
        try row.object.put(owned, "fee", .{ .string = input.fee });
        try row.object.put(owned, "metadata", try std.json.parseFromSliceLeaky(std.json.Value, owned, input.metadata_json, .{ .parse_numbers = false }));
        const prepared = try validator.prepareTypedValueWithNulls(owned, a, &row, &.{}, false);
        defer prepared.deinit(owned);
        try std.testing.expectEqualStrings(expected[0].?, row.object.get("id").?.string);
        for ([_][]const u8{ "status_slug", "amount_cents", "source_key" }, expected[1..]) |name, value| {
            const actual = row.object.get(name).?;
            if (value) |text| {
                try std.testing.expectEqualStrings(text, if (actual == .number_string) actual.number_string else actual.string);
            } else try std.testing.expectEqual(std.json.Value.null, actual);
        }
        try validator.prepareTypedValue(owned, a, &row, prepared.fields, true);
        row.object.getPtr("source_key").?.* = .{ .string = "forged" };
        try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.prepareTypedValue(owned, a, &row, prepared.fields, true));
    }
}

test "relational declarations public NUMERIC SQL DDL retains defaults generated CHECK and expression index domains" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var create = try @import("../sql/compiler.zig").compile(owned, "CREATE TABLE amounts (n numeric DEFAULT 9007199254740993.2500, g numeric GENERATED ALWAYS AS (n+0.0001) STORED, CHECK (n>=9007199254740993.25))", .{});
    defer create.deinit();
    const ddl = @import("../sql/ddl_runtime.zig");
    var schema = try std.json.parseFromSliceLeaky(std.json.Value, owned, try ddl.createSchemaAlloc(owned, create.statement.create_table), .{ .parse_numbers = false });
    var index = try @import("../sql/compiler.zig").compile(owned, "CREATE INDEX by_total ON amounts ((n+0.0001)) INCLUDE (g)", .{});
    defer index.deinit();
    try std.testing.expect(try @import("../sql/schema_ddl.zig").apply(owned, &schema, index.statement.catalog_ddl));
    var validator = try CompiledTableValidator.init(a, try std.json.Stringify.valueAlloc(owned, schema, .{}));
    defer validator.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_exact_numeric_validation);
    try std.testing.expect(runtime.requires_exact_numeric_expressions);
    try std.testing.expectEqualStrings("numeric", @tagName(validator.schema.relational_indexes.?.value[0].keys[0].result_type.?));
    var row: std.json.Value = .{ .object = .empty };
    try validator.prepareValue(owned, a, &row);
    try std.testing.expectEqualStrings("9007199254740993.2500", row.object.get("n").?.number_string);
    try std.testing.expectEqualStrings("9007199254740993.2501", row.object.get("g").?.number_string);
}

test "relational declarations public NUMERIC CHECK fences readers even with only integer storage" {
    const a = std.testing.allocator;
    var create = try @import("../sql/compiler.zig").compile(a, "CREATE TABLE ints (n bigint, CHECK (n>=9007199254740993.5))", .{});
    defer create.deinit();
    const bytes = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, create.statement.create_table);
    defer a.free(bytes);
    var validator = try CompiledTableValidator.init(a, bytes);
    defer validator.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_exact_numeric_expressions);
    try std.testing.expect(!runtime.requires_exact_numeric_validation);
    var good = try std.json.parseFromSlice(std.json.Value, a, "{\"n\":9007199254740994}", .{ .parse_numbers = false });
    defer good.deinit();
    try validator.prepareValue(good.arena.allocator(), a, &good.value);
    var bad = try std.json.parseFromSlice(std.json.Value, a, "{\"n\":9007199254740993}", .{ .parse_numbers = false });
    defer bad.deinit();
    try std.testing.expectError(error.RelationalCheckViolation, validator.prepareValue(bad.arena.allocator(), a, &bad.value));
}

test "relational declarations scalar NUMERIC validation advertises its own durable reader capability" {
    const a = std.testing.allocator;
    var parsed = try impl.parseSchema(a,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"number","x-antfly-sql-type":"numeric"}},"additionalProperties":false}}}}
    );
    defer parsed.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, parsed);
    defer storage_schema.freeSchema(a, runtime);
    const reduced = try deriveRelationalCheckLayout(a, parsed);
    defer storage_schema.freeSchema(a, reduced);
    try std.testing.expect(runtime.requires_exact_numeric_validation);
    try std.testing.expect(reduced.requires_exact_numeric_validation);
    try std.testing.expect(!runtime.requires_exact_numeric_expressions);
    try std.testing.expectEqual(storage_schema.RelationalColumnType.numeric, runtime.relational_columns[0].column_type);
    const bytes = try storage_schema.serializeSchema(a, runtime);
    defer a.free(bytes);
    const restored = try storage_schema.deserializeSchema(a, bytes);
    defer storage_schema.freeSchema(a, restored);
    try std.testing.expect(restored.requires_exact_numeric_validation);

    var property = parsed.document_schemas[0].properties[0];
    property.field_type = "sql_array";
    try std.testing.expectEqual(storage_schema.RelationalColumnType.sql_array, runtimeRelationalColumnType(property).?);
    property.field_type = "number";
    property.sql_type = .float64;
    try std.testing.expectEqual(storage_schema.RelationalColumnType.number, runtimeRelationalColumnType(property).?);
}

pub fn deriveRuntimeTableSchema(alloc: std.mem.Allocator, schema: ParsedTableSchema) !storage_schema.TableSchema {
    const exact_fields = try deriveRuntimeExactDocumentFields(alloc, schema);
    errdefer freeRuntimeExactFields(alloc, exact_fields);

    var dynamic_templates: []storage_schema.DynamicTemplate = if (schema.dynamic_templates.len == 0)
        &[_]storage_schema.DynamicTemplate{}
    else
        try alloc.alloc(storage_schema.DynamicTemplate, schema.dynamic_templates.len);
    var initialized: usize = 0;
    errdefer {
        freeRuntimeDynamicTemplateItems(alloc, dynamic_templates[0..initialized]);
        if (dynamic_templates.len > 0) alloc.free(dynamic_templates);
    }
    for (schema.dynamic_templates) |template| {
        dynamic_templates[initialized] = try runtimeDynamicTemplateFromParsed(alloc, template);
        initialized += 1;
    }

    const declared_fields = try deriveRuntimeDeclaredDocumentFields(alloc, schema);
    errdefer freeRuntimeDeclaredFields(alloc, declared_fields);

    const full_text_documents = try deriveRuntimeFullTextDocuments(alloc, schema);
    errdefer freeRuntimeFullTextDocuments(alloc, full_text_documents);
    var policy_schema: storage_schema.TableSchema = .{ .full_text_documents = full_text_documents };
    try bindTextProjectionPolicies(alloc, &policy_schema, schema);

    const relational_columns = try deriveRuntimeRelationalColumns(alloc, schema);
    errdefer freeRuntimeRelationalColumns(alloc, relational_columns);
    var expression_schema = expressionCapabilitySchema(schema);
    expression_schema.relational_columns = relational_columns;
    expression_schema.named_types = if (schema.named_types) |registry| try registry.cloneRecords(alloc) else &.{};
    errdefer @import("../common/sql_named_type_layout.zig").freeRecords(alloc, expression_schema.named_types);
    if (schema.unique_constraints != null or schema.foreign_keys != null) {
        const definitions = try @import("relational_declarations.zig").definitionFingerprints(alloc, schema, expression_schema);
        @import("relational_declarations.zig").freeDefinitions(alloc, definitions);
    }
    if (schema.checks) |checks| @import("relational_checks.zig").validateDefinitions(alloc, expression_schema, checks.value) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidSchemaUpdateRequest,
    };

    // Reject unsupported key types/collations before the metadata API accepts
    // a schema, using the same compiler as physical index publication.
    const logical_keys = if (schema.external_base_source) |source| source.binding.row_identity else null;
    if (schema.relational_indexes != null or logical_keys != null or schema.coveringConstraintCount() != 0) {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const index_schema = expression_schema;
        var layout = try @import("../storage/db/algebraic/relational_row_codec.zig").PhysicalLayout.init(alloc, index_schema);
        defer layout.deinit();
        if (logical_keys) |adapter| {
            const keys = try arena.allocator().alloc(@import("../storage/relational_index.zig").RelationalIndexKey, adapter.key_columns.len);
            for (adapter.key_columns, keys) |column, *key| key.* = .{ .column = column };
            var tuple = @import("../storage/db/relational/indexes/keys.zig").TuplePlan.init(alloc, index_schema, &layout, keys) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidSchemaUpdateRequest,
            };
            tuple.deinit();
        }
        for ((try schema.relationalIndexDefinitions(arena.allocator())) orelse &.{}) |definition| {
            var tuple = @import("../storage/db/relational/indexes/keys.zig").TuplePlan.init(alloc, index_schema, &layout, definition.keys) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidSchemaUpdateRequest,
            };
            tuple.deinit();
            if (definition.include_columns.len != 0) {
                var cover = @import("../storage/db/relational/indexes/cover.zig").Plan.init(alloc, index_schema, &layout, definition.keys, definition.include_columns) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidSchemaUpdateRequest,
                };
                cover.deinit();
            }
            if (definition.where.len != 0) {
                var condition = @import("../storage/db/relational/indexes/partial_predicate.zig").Plan.init(alloc, index_schema, &layout, definition.where) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidSchemaUpdateRequest,
                };
                condition.deinit();
            }
        }
    }

    const index_sort = try deriveRuntimeIndexSort(alloc, schema.index_sort, exact_fields, dynamic_templates);
    errdefer freeRuntimeIndexSort(alloc, index_sort);
    const default_type = try alloc.dupe(u8, if (schema.default_type.len > 0) schema.default_type else "_default");
    errdefer alloc.free(default_type);
    const ttl_field = try alloc.dupe(u8, schema.ttl_field);
    errdefer alloc.free(ttl_field);
    try @import("table_partitions.zig").validateLayout(alloc, schema, expression_schema);
    const external = if (schema.external_base_source) |source| try @import("../serverless/external_source/schema_binding.zig").cloneAlloc(alloc, source) else null;

    var result = expression_schema;
    result.external_base_source = external;
    result.default_type = default_type;
    result.ttl_duration_ns = schema.ttl_duration_ns;
    result.ttl_field = ttl_field;
    result.enforce_types = schema.enforce_types;
    result.exact_fields = exact_fields;
    result.dynamic_templates = dynamic_templates;
    result.declared_fields = declared_fields;
    result.full_text_documents = full_text_documents;
    result.relational_columns = relational_columns;
    result.index_sort = index_sort;
    return result;
}

/// Reduced immutable layout for typed scalar validation. Compiling CHECKs
/// does not need another copy of full-text, dynamic or physical index plans.
/// Borrow executable domains from this immutable parsed schema. The returned
/// plan owns only its column bindings; it must be released before the schema.
pub fn prepareDomainRows(alloc: std.mem.Allocator, schema: ParsedTableSchema) !@import("domain_row.zig").Plan {
    const registry = schema.named_types orelse return error.InvalidSchemaUpdateRequest;
    const columns = try deriveRuntimeRelationalColumns(alloc, schema);
    defer freeRuntimeRelationalColumns(alloc, columns);
    return @import("domain_row.zig").Plan.initBorrowed(alloc, schema.version, if (schema.storage_mode == .relational) .relational else .document, columns, &registry.prepared);
}

pub fn deriveRelationalCheckLayout(alloc: std.mem.Allocator, schema: ParsedTableSchema) !storage_schema.TableSchema {
    var result = expressionCapabilitySchema(schema);
    result.storage_mode = if (schema.storage_mode == .relational or impl.hasDocumentExpressions(schema)) switch (schema.storage_mode) {
        .document => .document,
        .relational => .relational,
    } else .relational;
    result.requires_public_schema = true;
    result.named_types = if (schema.named_types) |registry| try registry.cloneRecords(alloc) else &.{};
    errdefer @import("../common/sql_named_type_layout.zig").freeRecords(alloc, result.named_types);
    result.relational_columns = try deriveRuntimeRelationalColumns(alloc, schema);
    return result;
}

/// Full layouts, CHECK preparation and index admission must compile the same
/// immutable expression language and publish the same reader requirements.
fn expressionCapabilitySchema(schema: ParsedTableSchema) storage_schema.TableSchema {
    return .{
        .version = schema.version,
        .default_type = "",
        .ttl_field = "",
        .storage_mode = switch (schema.storage_mode) {
            .document => .document,
            .relational => .relational,
        },
        .requires_public_schema = schema.storage_mode == .relational or impl.hasDocumentExpressions(schema) or schema.sql_triggers != null,
        .requires_document_expressions = impl.hasDocumentExpressions(schema),
        .requires_typed_expressions = requiresTypedExpressions(schema, false),
        .requires_predicate_expressions = requiresTypedExpressions(schema, true),
        .requires_exact_numeric_expressions = requiresExactNumericExpressions(schema),
        .requires_exact_numeric_validation = requiresExactNumericValidation(schema),
        .requires_numeric_modifiers = requiresNumericModifiers(schema),
        .requires_array_expressions = requiresArrayExpressions(schema),
        .requires_array_constructors = requiresArrayConstructors(schema),
        .requires_constant_index_predicates = requiresConstantIndexPredicates(schema),
        .requires_text_expressions = requiresTextExpressions(schema),
        .requires_numeric_functions = requiresNumericFunctions(schema),
        .requires_jsonb_display = requiresJsonbDisplay(schema),
        .requires_json_expressions = requiresJsonExpressions(schema),
        .requires_jsonb_array_display = requiresJsonbArrayDisplay(schema),
        .requires_deferred_constraints = deferredConstraints(schema),
        .requires_uuid_defaults = requiresUuidDefaults(schema),
        .requires_clock_defaults = requiresClockDefaults(schema),
        .requires_range_expressions = requiresRangeExpressions(schema),
        .requires_enum_expressions = requiresEnumExpressions(schema),
        .requires_string_lengths = requiresStringLengths(schema),
        .requires_temporal_keys = requiresTemporalKeys(schema),
        .requires_sequence_defaults = requiresSequenceDefaults(schema),
        .named_types = if (schema.named_types) |registry| registry.records else &.{},
    };
}

fn requiresSequenceDefaults(schema: ParsedTableSchema) bool {
    const declarations = schema.column_defaults orelse return false;
    if (declarations.value != .array) return false;
    for (declarations.value.array.items) |entry| {
        if (entry == .object and entry.object.contains("sequence")) return true;
    }
    return false;
}

fn requiresUuidDefaults(schema: ParsedTableSchema) bool {
    const definitions = schema.column_defaults orelse return false;
    if (definitions.value != .array) return false;
    for (definitions.value.array.items) |entry| {
        if (entry != .object) continue;
        if (entry.object.get("expression")) |expression| if (uuidDefaultExpression(expression, 0)) return true;
    }
    return false;
}

fn uuidDefaultExpression(expression: std.json.Value, depth: usize) bool {
    if (depth >= @import("relational_expression.zig").max_depth or expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string and (std.mem.eql(u8, op.string, "uuidv4") or std.mem.eql(u8, op.string, "uuidv7"))) return true;
    if (expression.object.get("args")) |args| if (args == .array) {
        for (args.array.items) |arg| if (uuidDefaultExpression(arg, depth + 1)) return true;
    };
    return false;
}

fn rangeExpressionJson(expression: std.json.Value, depth: usize) bool {
    if (depth >= @import("relational_expression.zig").max_depth or expression != .object) return false;
    if (expression.object.get("type")) |kind| if (kind == .string) {
        const parsed = std.meta.stringToEnum(storage_schema.RelationalColumnType, kind.string);
        if (parsed) |tag| if (@import("../sql/range/value.zig").kindFromType(tag) != null) return true;
    };
    if (expression.object.get("args")) |args| if (args == .array) for (args.array.items) |arg| {
        if (rangeExpressionJson(arg, depth + 1)) return true;
    };
    return false;
}

fn rangeExpressionWire(expression: anytype, depth: usize) bool {
    if (depth >= @import("relational_expression.zig").max_depth) return false;
    if (expression.type) |kind| if (@import("../sql/range/value.zig").kindFromType(kind) != null) return true;
    if (expression.args) |args| for (args) |arg| if (rangeExpressionWire(arg, depth + 1)) return true;
    return false;
}

fn requiresTemporalKeys(schema: ParsedTableSchema) bool {
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| {
        if (constraint.without_overlaps_column != null) return true;
    };
    return false;
}

fn requiresEnumExpressions(schema: ParsedTableSchema) bool {
    if (schema.named_types == null) return false;
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression != null) return true;
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression != null) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression != null) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array and declarations.value.array.items.len != 0) return true;
    };
    return false;
}

fn requiresRangeExpressions(schema: ParsedTableSchema) bool {
    if (schema.checks) |checks| for (checks.value) |check| if (check.expression) |expression| {
        if (rangeExpressionWire(expression, 0)) return true;
    };
    if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
        for (index.keys) |key| if (key.expression) |expression| if (rangeExpressionWire(expression, 0)) return true;
    };
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| if (constraint.keys) |keys| {
        for (keys) |key| if (key.expression) |expression| if (rangeExpressionWire(expression, 0)) return true;
    };
    for ([_]?std.json.Parsed(std.json.Value){ schema.column_defaults, schema.generated_columns }) |definitions| if (definitions) |declarations| {
        if (declarations.value == .array) for (declarations.value.array.items) |entry| {
            if (entry == .object) if (entry.object.get("expression")) |expression| if (rangeExpressionJson(expression, 0)) return true;
        };
    };
    return false;
}

fn requiresClockDefaults(schema: ParsedTableSchema) bool {
    const definitions = schema.column_defaults orelse return false;
    if (definitions.value != .array) return false;
    for (definitions.value.array.items) |entry| {
        if (entry != .object) continue;
        if (entry.object.get("expression")) |expression| if (clockDefaultExpression(expression, 0)) return true;
    }
    return false;
}

fn clockDefaultExpression(expression: std.json.Value, depth: usize) bool {
    if (depth >= @import("relational_expression.zig").max_depth or expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string and std.mem.eql(u8, op.string, "transaction_timestamp")) return true;
    if (expression.object.get("args")) |args| if (args == .array) {
        for (args.array.items) |arg| if (clockDefaultExpression(arg, depth + 1)) return true;
    };
    return false;
}

fn deferredConstraints(schema: ParsedTableSchema) bool {
    if (schema.unique_constraints) |definitions| {
        for (definitions.value) |rule| {
            if ((rule.primary orelse false) and (rule.deferrable orelse false)) return true;
        }
    }
    const declarations = schema.checks orelse return false;
    for (declarations.value) |check| if (check.not_valid orelse false) return true;
    return false;
}

fn deriveRuntimeRelationalColumns(
    alloc: std.mem.Allocator,
    schema: ParsedTableSchema,
) ![]storage_schema.RelationalColumn {
    var columns = std.ArrayListUnmanaged(storage_schema.RelationalColumn).empty;
    errdefer {
        for (columns.items) |column| {
            alloc.free(column.name);
            alloc.free(column.path);
        }
        columns.deinit(alloc);
    }

    for (schema.document_schemas) |document_schema| {
        for (document_schema.properties) |property| {
            const column_type = runtimeRelationalColumnType(property) orelse continue;
            var name: ?[]u8 = try alloc.dupe(u8, property.name);
            errdefer if (name) |owned_name| alloc.free(owned_name);
            var path: ?[]u8 = try alloc.dupe(u8, property.name);
            errdefer if (path) |owned_path| alloc.free(owned_path);
            const uses_json = documentPropertyUsesJsonEncoding(property);
            try columns.append(alloc, .{
                .name = name.?,
                .path = path.?,
                .column_type = column_type,
                .required = requiredFieldsContain(document_schema.required_fields, property.name),
                .allows_null = documentPropertyAllowsNull(property),
                .is_json = uses_json,
                .json_kind = runtimeRelationalJsonKind(property),
                .sql_element_type = if (property.sql_type) |kind| @import("../common/sql_builtin_type.zig").Type.fromWire(kind) else null,
                .numeric_modifier = property.numeric_modifier,
                .named_type_id = property.named_type_id,
            });
            name = null;
            path = null;
        }
    }
    return try columns.toOwnedSlice(alloc);
}

fn freeRuntimeRelationalColumns(
    alloc: std.mem.Allocator,
    columns: []storage_schema.RelationalColumn,
) void {
    for (columns) |column| {
        alloc.free(column.name);
        alloc.free(column.path);
    }
    if (columns.len > 0) alloc.free(columns);
}

fn requiredFieldsContain(required_fields: []const []const u8, name: []const u8) bool {
    for (required_fields) |field| {
        if (std.mem.eql(u8, field, name)) return true;
    }
    return false;
}

pub fn runtimeRelationalColumnType(property: impl.DocumentProperty) ?storage_schema.RelationalColumnType {
    if (documentPropertyUsesJsonEncoding(property)) return .json;
    if (property.field_type) |field_type| {
        if (std.mem.eql(u8, field_type, "sql_array")) return .sql_array;
        if (std.mem.eql(u8, field_type, "sql_enum")) return .enumeration;
        if (std.meta.stringToEnum(@import("../sql/range/value.zig").Kind, field_type)) |kind| return @import("../sql/range/value.zig").typeFromKind(storage_schema.RelationalColumnType, kind);
        if (property.sql_type == .numeric) return .numeric;
        if (std.mem.eql(u8, field_type, "embedding")) return .dense_vector;
        if (std.mem.eql(u8, field_type, "keyword") or
            std.mem.eql(u8, field_type, "link") or
            std.mem.eql(u8, field_type, "string") or
            std.mem.eql(u8, field_type, "text") or
            std.mem.eql(u8, field_type, "html") or
            std.mem.eql(u8, field_type, "search_as_you_type") or
            std.mem.eql(u8, field_type, "substring")) return .string;
        if (std.mem.eql(u8, field_type, "blob")) return .blob;
        if (std.mem.eql(u8, field_type, "boolean")) return .boolean;
        if (std.mem.eql(u8, field_type, "datetime")) return .datetime;
        if (std.mem.eql(u8, field_type, "integer")) return .integer;
        if (std.mem.eql(u8, field_type, "numeric") or std.mem.eql(u8, field_type, "number")) return .number;
        if (std.mem.eql(u8, field_type, "geopoint")) return .geopoint;
        if (std.mem.eql(u8, field_type, "geoshape")) return .geoshape;
    }
    if (property.integer_only) return .integer;
    if (property.const_value != null or property.enum_values.len > 0) return .string;
    return null;
}

fn runtimeRelationalJsonKind(property: impl.DocumentProperty) storage_schema.RelationalJsonKind {
    if (!documentPropertyUsesJsonEncoding(property)) return .none;
    if (property.field_type) |field_type| {
        if (std.mem.eql(u8, field_type, "object")) return .object;
        if (std.mem.eql(u8, field_type, "array")) return .array;
        if (std.mem.eql(u8, field_type, "json")) return .any;
    }
    if (property.properties.len > 0) return .object;
    if (property.item != null or property.prefix_items.len > 0) return .array;
    return .any;
}

fn freeRuntimeExactFields(alloc: std.mem.Allocator, fields: []storage_schema.ExactField) void {
    freeRuntimeExactFieldItems(alloc, fields);
    if (fields.len > 0) alloc.free(fields);
}

fn freeRuntimeDeclaredFields(alloc: std.mem.Allocator, fields: []storage_schema.DeclaredField) void {
    for (fields) |field| {
        alloc.free(field.field);
        alloc.free(field.mapping.analyzer);
    }
    if (fields.len > 0) alloc.free(fields);
}

fn freeRuntimeDynamicTemplates(alloc: std.mem.Allocator, templates: []storage_schema.DynamicTemplate) void {
    freeRuntimeDynamicTemplateItems(alloc, templates);
    if (templates.len > 0) alloc.free(templates);
}

fn freeRuntimeDynamicTemplateItems(alloc: std.mem.Allocator, templates: []storage_schema.DynamicTemplate) void {
    for (templates) |template| freeRuntimeDynamicTemplateItem(alloc, template);
}

fn runtimeDynamicTemplateFromParsed(alloc: std.mem.Allocator, template: impl.DynamicTemplate) !storage_schema.DynamicTemplate {
    const field_type = parseRuntimeFieldType(template.field_type orelse "text");
    const sortable = template.sortable orelse false;
    const do_index = template.do_index orelse true;
    try validateRuntimeSortableMapping(field_type, sortable);
    return .{
        .name = try alloc.dupe(u8, template.name),
        .match_pattern = if (template.match_pattern) |value| try alloc.dupe(u8, value) else null,
        .unmatch_pattern = if (template.unmatch_pattern) |value| try alloc.dupe(u8, value) else null,
        .path_match = if (template.path_match) |value| try alloc.dupe(u8, value) else null,
        .path_unmatch = if (template.path_unmatch) |value| try alloc.dupe(u8, value) else null,
        .match_mapping_type = if (template.match_mapping_type) |value| try alloc.dupe(u8, value) else null,
        .mapping = .{
            .field_type = field_type,
            .do_index = do_index,
            .store = template.store orelse false,
            .doc_values = runtimeMappingUsesDocValues(field_type, sortable, do_index),
            .sortable = sortable,
            .missing_null_policy = if (template.missing_null_policy) |policy|
                storage_schema.parseMissingNullPolicy(policy) orelse return error.InvalidSchemaUpdateRequest
            else
                .missing_rejected,
            .include_in_all = template.include_in_all orelse false,
            .analyzer = try alloc.dupe(u8, template.analyzer orelse defaultDynamicTemplateAnalyzer(field_type)),
        },
    };
}

pub fn bindTextProjectionPolicies(alloc: std.mem.Allocator, runtime: *storage_schema.TableSchema, schema: ParsedTableSchema) !void {
    if (runtime.full_text_documents.len <= 1) return;
    for (@constCast(runtime.full_text_documents)) |*document| {
        if (document.physical_exact_fields != null) continue;
        const declaration = for (schema.document_schemas) |candidate| {
            if (std.mem.eql(u8, candidate.name, document.name)) break candidate;
        } else return error.InvalidSchemaUpdateRequest;
        var fields: std.ArrayListUnmanaged(storage_schema.ExactField) = .empty;
        errdefer {
            freeRuntimeExactFieldItems(alloc, fields.items);
            fields.deinit(alloc);
        }
        var paths: std.StringHashMapUnmanaged(usize) = .empty;
        defer paths.deinit(alloc);
        try appendRuntimeDocumentSchemaExactFields(alloc, &fields, &paths, declaration);
        std.mem.sort(storage_schema.ExactField, fields.items, {}, exactFieldLessThan);
        document.physical_exact_fields = try fields.toOwnedSlice(alloc);
    }
}

fn deriveRuntimeExactDocumentFields(alloc: std.mem.Allocator, schema: ParsedTableSchema) ![]storage_schema.ExactField {
    var out = std.ArrayListUnmanaged(storage_schema.ExactField).empty;
    errdefer {
        freeRuntimeExactFieldItems(alloc, out.items);
        out.deinit(alloc);
    }
    var exact_paths = std.StringHashMapUnmanaged(usize).empty;
    defer exact_paths.deinit(alloc);
    for (schema.document_schemas) |document_schema| {
        try appendRuntimeDocumentSchemaExactFields(alloc, &out, &exact_paths, document_schema);
    }
    std.mem.sort(storage_schema.ExactField, out.items, {}, exactFieldLessThan);
    return try out.toOwnedSlice(alloc);
}

fn exactFieldLessThan(_: void, a: storage_schema.ExactField, b: storage_schema.ExactField) bool {
    return std.mem.order(u8, a.field, b.field) == .lt;
}

fn appendRuntimeDocumentSchemaExactFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(storage_schema.ExactField),
    exact_paths: *std.StringHashMapUnmanaged(usize),
    document_schema: impl.DocumentSchema,
) !void {
    for (document_schema.properties) |property| {
        try appendRuntimeDocumentExactFields(alloc, out, exact_paths, property.name, property);
    }
    for (document_schema.all_of) |variant| {
        try appendRuntimeDocumentExactFields(alloc, out, exact_paths, "", variant);
    }
    try appendEquivalentVariantExactFields(alloc, out, exact_paths, "", document_schema.any_of);
    try appendEquivalentVariantExactFields(alloc, out, exact_paths, "", document_schema.one_of);
    try rejectConditionalOrDynamicExactMappings(document_schema);
}

fn appendRuntimeDocumentExactFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(storage_schema.ExactField),
    exact_paths: *std.StringHashMapUnmanaged(usize),
    path: []const u8,
    property: impl.DocumentProperty,
) anyerror!void {
    if (property.antfly_index != null and !property.antfly_index.?) return;

    if (property.antfly_field) |mapping| {
        if (path.len == 0) return error.InvalidSchemaUpdateRequest;
        try appendRuntimeDocumentFieldMappingTemplates(alloc, out, exact_paths, path, mapping);
    }

    if (property.root_ref) return;

    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        try appendRuntimeDocumentExactFields(alloc, out, exact_paths, path, item.*);
    }

    for (property.properties) |child| {
        const child_path = try appendPath(alloc, path, child.name);
        defer alloc.free(child_path);
        try appendRuntimeDocumentExactFields(alloc, out, exact_paths, child_path, child);
    }

    for (property.all_of) |variant| {
        try appendRuntimeDocumentExactFields(alloc, out, exact_paths, path, variant);
    }
    try appendEquivalentVariantExactFields(alloc, out, exact_paths, path, property.any_of);
    try appendEquivalentVariantExactFields(alloc, out, exact_paths, path, property.one_of);
    try rejectConditionalOrDynamicExactMappings(property);
    if (documentPropertiesContainExactMapping(property.prefix_items) or
        propertyContainsExactMappingOptional(property.contains_schema) or
        propertyContainsExactMappingOptional(property.unevaluated_items_schema))
    {
        return error.InvalidSchemaUpdateRequest;
    }
}

fn appendEquivalentVariantExactFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(storage_schema.ExactField),
    exact_paths: *std.StringHashMapUnmanaged(usize),
    path: []const u8,
    variants: []const impl.DocumentProperty,
) anyerror!void {
    if (variants.len == 0) return;

    var canonical: ?[]storage_schema.ExactField = null;
    defer if (canonical) |fields| freeRuntimeExactFields(alloc, fields);
    for (variants) |variant| {
        var branch = std.ArrayListUnmanaged(storage_schema.ExactField).empty;
        errdefer {
            freeRuntimeExactFieldItems(alloc, branch.items);
            branch.deinit(alloc);
        }
        var branch_paths = std.StringHashMapUnmanaged(usize).empty;
        defer branch_paths.deinit(alloc);
        try appendRuntimeDocumentExactFields(alloc, &branch, &branch_paths, path, variant);
        std.mem.sort(storage_schema.ExactField, branch.items, {}, exactFieldLessThan);
        const owned_branch = try branch.toOwnedSlice(alloc);

        if (canonical) |fields| {
            defer freeRuntimeExactFields(alloc, owned_branch);
            if (!runtimeExactFieldSlicesEqual(fields, owned_branch)) return error.InvalidSchemaUpdateRequest;
        } else {
            canonical = owned_branch;
        }
    }

    if (canonical) |fields| {
        for (fields) |field| {
            try appendUniqueRuntimeExactField(alloc, out, exact_paths, try cloneRuntimeExactField(alloc, field));
        }
    }
}

fn runtimeExactFieldSlicesEqual(a: []const storage_schema.ExactField, b: []const storage_schema.ExactField) bool {
    if (a.len != b.len) return false;
    for (a, b) |left, right| {
        if (!std.mem.eql(u8, left.source_field, right.source_field) or
            !std.mem.eql(u8, left.field, right.field) or
            !runtimeFieldMappingsEqual(left.mapping, right.mapping)) return false;
    }
    return true;
}

fn cloneRuntimeExactField(alloc: std.mem.Allocator, field: storage_schema.ExactField) !storage_schema.ExactField {
    const owned_source = try alloc.dupe(u8, field.source_field);
    errdefer alloc.free(owned_source);
    const owned_path = try alloc.dupe(u8, field.field);
    errdefer alloc.free(owned_path);
    return .{
        .source_field = owned_source,
        .field = owned_path,
        .mapping = .{
            .field_type = field.mapping.field_type,
            .do_index = field.mapping.do_index,
            .store = field.mapping.store,
            .doc_values = field.mapping.doc_values,
            .sortable = field.mapping.sortable,
            .missing_null_policy = field.mapping.missing_null_policy,
            .include_in_all = field.mapping.include_in_all,
            .analyzer = try alloc.dupe(u8, field.mapping.analyzer),
        },
    };
}

fn rejectConditionalOrDynamicExactMappings(schema_node: anytype) !void {
    for (schema_node.pattern_properties) |pattern_property| {
        if (propertyContainsExactMapping(pattern_property.property.*)) return error.InvalidSchemaUpdateRequest;
    }
    if (propertyContainsExactMappingOptional(schema_node.additional_properties_schema) or
        propertyContainsExactMappingOptional(schema_node.unevaluated_properties_schema) or
        propertyContainsExactMappingOptional(schema_node.property_names) or
        propertyContainsExactMappingOptional(schema_node.not_schema) or
        propertyContainsExactMappingOptional(schema_node.if_schema) or
        propertyContainsExactMappingOptional(schema_node.then_schema) or
        propertyContainsExactMappingOptional(schema_node.else_schema))
    {
        return error.InvalidSchemaUpdateRequest;
    }
    for (schema_node.dependent_schemas) |dependent_schema| {
        if (propertyContainsExactMapping(dependent_schema.schema.*)) return error.InvalidSchemaUpdateRequest;
    }
}

fn propertyContainsExactMappingOptional(property: ?*impl.DocumentProperty) bool {
    return if (property) |value| propertyContainsExactMapping(value.*) else false;
}

fn documentPropertiesContainExactMapping(properties: []const impl.DocumentProperty) bool {
    for (properties) |property| {
        if (propertyContainsExactMapping(property)) return true;
    }
    return false;
}

fn propertyContainsExactMapping(property: impl.DocumentProperty) bool {
    if (property.antfly_field != null) return true;
    if (property.root_ref) return false;
    if (documentPropertiesContainExactMapping(property.prefix_items) or
        documentPropertiesContainExactMapping(property.properties) or
        documentPropertiesContainExactMapping(property.any_of) or
        documentPropertiesContainExactMapping(property.one_of) or
        documentPropertiesContainExactMapping(property.all_of))
    {
        return true;
    }
    for (property.pattern_properties) |pattern_property| {
        if (propertyContainsExactMapping(pattern_property.property.*)) return true;
    }
    for (property.dependent_schemas) |dependent_schema| {
        if (propertyContainsExactMapping(dependent_schema.schema.*)) return true;
    }
    return propertyContainsExactMappingOptional(property.additional_properties_schema) or
        propertyContainsExactMappingOptional(property.unevaluated_properties_schema) or
        propertyContainsExactMappingOptional(property.property_names) or
        propertyContainsExactMappingOptional(property.not_schema) or
        propertyContainsExactMappingOptional(property.if_schema) or
        propertyContainsExactMappingOptional(property.then_schema) or
        propertyContainsExactMappingOptional(property.else_schema) or
        propertyContainsExactMappingOptional(property.contains_schema) or
        propertyContainsExactMappingOptional(property.item) or
        propertyContainsExactMappingOptional(property.unevaluated_items_schema);
}

fn deriveRuntimeDeclaredDocumentFields(
    alloc: std.mem.Allocator,
    schema: ParsedTableSchema,
) ![]storage_schema.DeclaredField {
    var out = std.ArrayListUnmanaged(storage_schema.DeclaredField).empty;
    errdefer {
        for (out.items) |field| {
            alloc.free(field.field);
            alloc.free(field.mapping.analyzer);
        }
        out.deinit(alloc);
    }
    for (schema.document_schemas) |document_schema| {
        for (document_schema.properties) |property| {
            try appendRuntimeDeclaredDocumentFields(alloc, &out, property.name, property);
        }
    }
    // JSON object order and x-antfly-types order are not schema semantics.
    // Keep capability-only declarations canonical so a presentation-only
    // reorder cannot perturb runtime schema equality or create a new physical
    // index generation. Multiple document types may contribute the same
    // shorthand declaration, so collapse exact duplicates at the same time.
    std.mem.sort(storage_schema.DeclaredField, out.items, {}, declaredFieldLessThan);
    var write_index: usize = 0;
    for (out.items) |field| {
        if (write_index > 0 and declaredFieldsEqual(out.items[write_index - 1], field)) {
            alloc.free(field.field);
            alloc.free(field.mapping.analyzer);
            continue;
        }
        out.items[write_index] = field;
        write_index += 1;
    }
    out.items.len = write_index;
    return try out.toOwnedSlice(alloc);
}

fn declaredFieldLessThan(_: void, a: storage_schema.DeclaredField, b: storage_schema.DeclaredField) bool {
    const field_order = std.mem.order(u8, a.field, b.field);
    if (field_order != .eq) return field_order == .lt;
    if (a.mapping.field_type != b.mapping.field_type) {
        return @backingInt(a.mapping.field_type) < @backingInt(b.mapping.field_type);
    }
    if (a.mapping.do_index != b.mapping.do_index) return !a.mapping.do_index;
    if (a.mapping.store != b.mapping.store) return !a.mapping.store;
    if (a.mapping.doc_values != b.mapping.doc_values) return !a.mapping.doc_values;
    if (a.mapping.sortable != b.mapping.sortable) return !a.mapping.sortable;
    if (a.mapping.missing_null_policy != b.mapping.missing_null_policy) {
        return @backingInt(a.mapping.missing_null_policy) < @backingInt(b.mapping.missing_null_policy);
    }
    if (a.mapping.include_in_all != b.mapping.include_in_all) return !a.mapping.include_in_all;
    return std.mem.order(u8, a.mapping.analyzer, b.mapping.analyzer) == .lt;
}

fn declaredFieldsEqual(a: storage_schema.DeclaredField, b: storage_schema.DeclaredField) bool {
    return std.mem.eql(u8, a.field, b.field) and runtimeFieldMappingsEqual(a.mapping, b.mapping);
}

fn appendRuntimeDeclaredDocumentFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(storage_schema.DeclaredField),
    path: []const u8,
    property: impl.DocumentProperty,
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;

    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        if (item.properties.len > 0) {
            for (item.properties) |child| {
                const child_path = try appendPath(alloc, path, child.name);
                defer alloc.free(child_path);
                try appendRuntimeDeclaredDocumentFields(alloc, out, child_path, child);
            }
        } else if (property.antfly_field == null and item.antfly_field == null) {
            try appendShorthandRuntimeDeclaredFields(alloc, out, path, effectiveAntflyTypes(property, item.*));
        }
        return;
    }

    if (property.properties.len > 0) {
        for (property.properties) |child| {
            const child_path = try appendPath(alloc, path, child.name);
            defer alloc.free(child_path);
            try appendRuntimeDeclaredDocumentFields(alloc, out, child_path, child);
        }
        return;
    }

    // x-antfly-field is an executable physical mapping. x-antfly-types is
    // document-schema shorthand whose indexing behavior is lowered through
    // the full-text/inference model; retain its exact scalar declarations for
    // capability UX without running them a second time as dynamic templates.
    if (property.antfly_field != null) return;
    try appendShorthandRuntimeDeclaredFields(alloc, out, path, property.antfly_types);
}

fn appendShorthandRuntimeDeclaredFields(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(storage_schema.DeclaredField),
    path: []const u8,
    antfly_types: []const []const u8,
) !void {
    const has_primary = containsString(antfly_types, "text") or containsString(antfly_types, "html");
    const has_search_as_you_type = containsString(antfly_types, "search_as_you_type") or containsString(antfly_types, "substring");

    for (antfly_types) |type_name| {
        const field_type = parseRuntimeFieldType(type_name);
        if (!storage_schema.fieldTypeIsSortableScalar(field_type)) continue;

        const emitted_path = if ((field_type == .keyword or field_type == .link) and (has_primary or has_search_as_you_type))
            try std.fmt.allocPrint(alloc, "{s}.keyword", .{path})
        else
            try alloc.dupe(u8, path);
        defer alloc.free(emitted_path);

        try out.append(alloc, .{
            .field = try alloc.dupe(u8, emitted_path),
            .mapping = .{
                .field_type = field_type,
                .do_index = true,
                .store = false,
                .doc_values = false,
                .sortable = false,
                .missing_null_policy = .missing_rejected,
                .include_in_all = false,
                .analyzer = try alloc.dupe(u8, defaultDynamicTemplateAnalyzer(field_type)),
            },
        });
    }
}

fn appendRuntimeDocumentFieldMappingTemplates(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(storage_schema.ExactField),
    exact_paths: *std.StringHashMapUnmanaged(usize),
    path: []const u8,
    mapping: impl.DynamicTemplate,
) !void {
    try appendUniqueRuntimeExactField(
        alloc,
        out,
        exact_paths,
        try runtimeExactFieldFromParsed(alloc, path, path, mapping),
    );
    for (mapping.fields) |subfield| {
        const subfield_path = try appendPath(alloc, path, subfield.name);
        defer alloc.free(subfield_path);
        try appendUniqueRuntimeExactField(
            alloc,
            out,
            exact_paths,
            try runtimeExactFieldFromParsed(alloc, path, subfield_path, subfield),
        );
    }
}

fn appendUniqueRuntimeExactField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(storage_schema.ExactField),
    exact_paths: *std.StringHashMapUnmanaged(usize),
    field: storage_schema.ExactField,
) !void {
    var field_owned = true;
    errdefer if (field_owned) freeRuntimeExactFieldItem(alloc, field);
    if (exact_paths.get(field.field)) |existing_index| {
        const existing = out.items[existing_index];
        if (!std.mem.eql(u8, existing.source_field, field.source_field) or
            !runtimeFieldMappingsEqual(existing.mapping, field.mapping))
        {
            return error.InvalidSchemaUpdateRequest;
        }
        freeRuntimeExactFieldItem(alloc, field);
        field_owned = false;
        return;
    }

    try out.append(alloc, field);
    field_owned = false;
    try exact_paths.put(alloc, out.items[out.items.len - 1].field, out.items.len - 1);
}

fn runtimeFieldMappingsEqual(a: storage_schema.FieldMapping, b: storage_schema.FieldMapping) bool {
    return a.field_type == b.field_type and
        a.do_index == b.do_index and
        a.store == b.store and
        a.doc_values == b.doc_values and
        a.sortable == b.sortable and
        a.missing_null_policy == b.missing_null_policy and
        a.include_in_all == b.include_in_all and
        std.mem.eql(u8, a.analyzer, b.analyzer);
}

fn runtimeExactFieldFromParsed(
    alloc: std.mem.Allocator,
    source_path: []const u8,
    emitted_path: []const u8,
    mapping: impl.DynamicTemplate,
) !storage_schema.ExactField {
    const field_type = parseRuntimeFieldType(mapping.field_type orelse "text");
    const sortable = mapping.sortable orelse false;
    const do_index = mapping.do_index orelse true;
    try validateRuntimeSortableMapping(field_type, sortable);
    const source_field = try alloc.dupe(u8, source_path);
    errdefer alloc.free(source_field);
    const field = try alloc.dupe(u8, emitted_path);
    errdefer alloc.free(field);
    const analyzer = try alloc.dupe(u8, mapping.analyzer orelse defaultDynamicTemplateAnalyzer(field_type));
    errdefer alloc.free(analyzer);
    return .{
        .source_field = source_field,
        .field = field,
        .mapping = .{
            .field_type = field_type,
            .do_index = do_index,
            .store = mapping.store orelse false,
            .doc_values = runtimeMappingUsesDocValues(field_type, sortable, do_index),
            .sortable = sortable,
            .missing_null_policy = if (mapping.missing_null_policy) |policy|
                storage_schema.parseMissingNullPolicy(policy) orelse return error.InvalidSchemaUpdateRequest
            else
                .missing_rejected,
            .include_in_all = mapping.include_in_all orelse false,
            .analyzer = analyzer,
        },
    };
}

fn freeRuntimeExactFieldItems(alloc: std.mem.Allocator, fields: []storage_schema.ExactField) void {
    for (fields) |field| freeRuntimeExactFieldItem(alloc, field);
}

fn freeRuntimeExactFieldItem(alloc: std.mem.Allocator, field: storage_schema.ExactField) void {
    alloc.free(field.source_field);
    alloc.free(field.field);
    alloc.free(field.mapping.analyzer);
}

fn freeRuntimeDynamicTemplateItem(alloc: std.mem.Allocator, template: storage_schema.DynamicTemplate) void {
    alloc.free(template.name);
    if (template.match_pattern) |value| alloc.free(value);
    if (template.unmatch_pattern) |value| alloc.free(value);
    if (template.path_match) |value| alloc.free(value);
    if (template.path_unmatch) |value| alloc.free(value);
    if (template.match_mapping_type) |value| alloc.free(value);
    alloc.free(template.mapping.analyzer);
}

fn parseRuntimeFieldType(field_type: []const u8) storage_schema.AntflyType {
    return storage_schema.parseAntflyType(field_type) orelse .text;
}

fn validateRuntimeSortableMapping(field_type: storage_schema.AntflyType, sortable: bool) !void {
    if (sortable and !storage_schema.fieldTypeIsSortableScalar(field_type)) {
        return error.InvalidSchemaUpdateRequest;
    }
}

fn runtimeMappingUsesDocValues(
    field_type: storage_schema.AntflyType,
    sortable: bool,
    do_index: bool,
) bool {
    if (sortable) return true;
    return switch (field_type) {
        .geopoint => do_index,
        else => false,
    };
}

fn defaultDynamicTemplateAnalyzer(field_type: storage_schema.AntflyType) []const u8 {
    return switch (field_type) {
        .html => "html",
        .keyword, .link => "keyword",
        .search_as_you_type => "search_as_you_type",
        .substring => "substring",
        else => "standard",
    };
}

fn freeRuntimeFullTextDocuments(alloc: std.mem.Allocator, docs: []storage_schema.FullTextDocument) void {
    for (docs) |doc| {
        alloc.free(doc.name);
        if (doc.physical_exact_fields) |fields| freeRuntimeExactFields(alloc, @constCast(fields));
        for (doc.fields) |field| {
            alloc.free(field.path);
            alloc.free(field.emitted_name);
            alloc.free(field.analyzer);
        }
        if (doc.fields.len > 0) alloc.free(doc.fields);
        for (doc.dynamic_rules) |rule| {
            alloc.free(rule.parent_path);
            if (rule.segment_pattern) |pattern| alloc.free(pattern);
            alloc.free(rule.relative_path);
            for (rule.variants) |variant| {
                alloc.free(variant.suffix);
                alloc.free(variant.analyzer);
            }
            if (rule.variants.len > 0) alloc.free(rule.variants);
        }
        if (doc.dynamic_rules.len > 0) alloc.free(doc.dynamic_rules);
        for (doc.open_dynamic_paths) |open_path| alloc.free(open_path);
        if (doc.open_dynamic_paths.len > 0) alloc.free(doc.open_dynamic_paths);
        for (doc.infer_type_dynamic_paths) |infer_path| alloc.free(infer_path);
        if (doc.infer_type_dynamic_paths.len > 0) alloc.free(doc.infer_type_dynamic_paths);
        storage_schema.freeOwnedPaths(alloc, doc.declared_paths);
        storage_schema.freeOwnedPaths(alloc, doc.unindexed_paths);
    }
    if (docs.len > 0) alloc.free(docs);
}

fn freeRuntimeIndexSort(alloc: std.mem.Allocator, fields: []const storage_schema.IndexSortField) void {
    for (fields) |field| alloc.free(field.field);
    if (fields.len > 0) alloc.free(fields);
}

fn deriveRuntimeIndexSort(
    alloc: std.mem.Allocator,
    parsed_fields: []const impl.IndexSortField,
    exact_fields: []const storage_schema.ExactField,
    dynamic_templates: []const storage_schema.DynamicTemplate,
) ![]const storage_schema.IndexSortField {
    if (parsed_fields.len == 0) return &.{};

    var saw_id = false;
    for (parsed_fields, 0..) |field, i| {
        if (std.mem.eql(u8, field.field, "_id")) {
            if (field.desc or i != parsed_fields.len - 1) return error.InvalidSchemaUpdateRequest;
            saw_id = true;
        }
        for (parsed_fields[0..i]) |previous| {
            if (std.mem.eql(u8, previous.field, field.field)) return error.InvalidSchemaUpdateRequest;
        }
    }

    const count = parsed_fields.len + @as(usize, if (saw_id) 0 else 1);
    const fields = try alloc.alloc(storage_schema.IndexSortField, count);
    var initialized: usize = 0;
    errdefer {
        for (fields[0..initialized]) |field| alloc.free(field.field);
        alloc.free(fields);
    }

    const validation_schema = storage_schema.TableSchema{
        .exact_fields = exact_fields,
        .dynamic_templates = dynamic_templates,
    };
    for (parsed_fields) |field| {
        if (!std.mem.eql(u8, field.field, "_id")) {
            const mapping = storage_schema.resolveDeclaredFieldType(validation_schema, field.field) orelse return error.InvalidSchemaUpdateRequest;
            if (!mapping.sortable or !mapping.doc_values or !storage_schema.fieldTypeIsSortableScalar(mapping.field_type)) {
                return error.InvalidSchemaUpdateRequest;
            }
        }
        fields[initialized] = .{
            .field = try alloc.dupe(u8, field.field),
            .desc = field.desc,
        };
        initialized += 1;
    }

    if (!saw_id) {
        fields[initialized] = .{
            .field = try alloc.dupe(u8, "_id"),
            .desc = false,
        };
        initialized += 1;
    }
    return fields;
}

fn deriveRuntimeFullTextDocuments(alloc: std.mem.Allocator, schema: ParsedTableSchema) ![]storage_schema.FullTextDocument {
    if (schema.document_schemas.len == 0) return &.{};

    const docs = try alloc.alloc(storage_schema.FullTextDocument, schema.document_schemas.len);
    var initialized: usize = 0;
    errdefer {
        for (docs[0..initialized]) |doc| {
            alloc.free(doc.name);
            for (doc.fields) |field| {
                alloc.free(field.path);
                alloc.free(field.emitted_name);
                alloc.free(field.analyzer);
            }
            if (doc.fields.len > 0) alloc.free(doc.fields);
            for (doc.dynamic_rules) |rule| {
                alloc.free(rule.parent_path);
                if (rule.segment_pattern) |pattern| alloc.free(pattern);
                alloc.free(rule.relative_path);
                for (rule.variants) |variant| {
                    alloc.free(variant.suffix);
                    alloc.free(variant.analyzer);
                }
                if (rule.variants.len > 0) alloc.free(rule.variants);
            }
            if (doc.dynamic_rules.len > 0) alloc.free(doc.dynamic_rules);
            for (doc.open_dynamic_paths) |open_path| alloc.free(open_path);
            if (doc.open_dynamic_paths.len > 0) alloc.free(doc.open_dynamic_paths);
            for (doc.infer_type_dynamic_paths) |infer_path| alloc.free(infer_path);
            if (doc.infer_type_dynamic_paths.len > 0) alloc.free(doc.infer_type_dynamic_paths);
            storage_schema.freeOwnedPaths(alloc, doc.declared_paths);
            storage_schema.freeOwnedPaths(alloc, doc.unindexed_paths);
        }
        alloc.free(docs);
    }

    for (schema.document_schemas) |document_schema| {
        docs[initialized] = try deriveRuntimeFullTextDocument(alloc, document_schema);
        initialized += 1;
    }
    return docs;
}

fn deriveRuntimeFullTextDocument(
    alloc: std.mem.Allocator,
    document_schema: impl.DocumentSchema,
) !storage_schema.FullTextDocument {
    var fields = std.ArrayListUnmanaged(storage_schema.FullTextField).empty;
    var dynamic_rules = std.ArrayListUnmanaged(storage_schema.FullTextDynamicRule).empty;
    var open_dynamic_paths = std.ArrayListUnmanaged([]const u8).empty;
    var infer_type_dynamic_paths = std.ArrayListUnmanaged([]const u8).empty;
    var declared_paths = std.ArrayListUnmanaged([]const u8).empty;
    var unindexed_paths = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (fields.items) |field| {
            alloc.free(field.path);
            alloc.free(field.emitted_name);
            alloc.free(field.analyzer);
        }
        fields.deinit(alloc);
        for (dynamic_rules.items) |rule| {
            alloc.free(rule.parent_path);
            if (rule.segment_pattern) |pattern| alloc.free(pattern);
            alloc.free(rule.relative_path);
            for (rule.variants) |variant| {
                alloc.free(variant.suffix);
                alloc.free(variant.analyzer);
            }
            if (rule.variants.len > 0) alloc.free(rule.variants);
        }
        dynamic_rules.deinit(alloc);
        for (open_dynamic_paths.items) |open_path| alloc.free(open_path);
        open_dynamic_paths.deinit(alloc);
        for (infer_type_dynamic_paths.items) |infer_path| alloc.free(infer_path);
        infer_type_dynamic_paths.deinit(alloc);
        for (declared_paths.items) |declared_path| alloc.free(declared_path);
        declared_paths.deinit(alloc);
        for (unindexed_paths.items) |unindexed_path| alloc.free(unindexed_path);
        unindexed_paths.deinit(alloc);
    }

    for (document_schema.properties) |property| {
        try deriveRuntimeFullTextProperty(
            alloc,
            property.name,
            property,
            document_schema.include_in_all_fields,
            &fields,
        );
        try deriveRuntimeFullTextDynamicProperty(alloc, property.name, property, &dynamic_rules);
        try deriveRuntimeFullTextOpenDynamicProperty(alloc, property.name, property, &open_dynamic_paths);
        try deriveRuntimeFullTextInferTypeDynamicProperty(alloc, property.name, property, &infer_type_dynamic_paths);
        try deriveRuntimeFullTextDeclaredProperty(alloc, property.name, property, &declared_paths, &unindexed_paths);
    }
    for (document_schema.pattern_properties) |pattern_property| {
        try appendDynamicRuleFromProperty(alloc, "", pattern_property.pattern, pattern_property.property.*, &dynamic_rules);
    }
    if (document_schema.additional_properties_schema) |additional_properties| {
        try appendDynamicRuleFromProperty(alloc, "", null, additional_properties.*, &dynamic_rules);
    }
    if (document_schema.dynamic_infer_types and (document_schema.additional_properties_allowed orelse false) and document_schema.additional_properties_schema == null) {
        try appendUniqueOwnedPath(alloc, &infer_type_dynamic_paths, "");
    } else if ((document_schema.additional_properties_allowed orelse false) and document_schema.additional_properties_schema == null) {
        try appendUniqueOwnedPath(alloc, &open_dynamic_paths, "");
    }

    const name = try alloc.dupe(u8, document_schema.name);
    errdefer alloc.free(name);
    const owned_fields = try fields.toOwnedSlice(alloc);
    errdefer fields = .fromOwnedSlice(owned_fields);
    const owned_rules = try dynamic_rules.toOwnedSlice(alloc);
    errdefer dynamic_rules = .fromOwnedSlice(owned_rules);
    const owned_open_paths = try open_dynamic_paths.toOwnedSlice(alloc);
    errdefer open_dynamic_paths = .fromOwnedSlice(owned_open_paths);
    const owned_infer_paths = try infer_type_dynamic_paths.toOwnedSlice(alloc);
    errdefer infer_type_dynamic_paths = .fromOwnedSlice(owned_infer_paths);
    const owned_declared_paths = try declared_paths.toOwnedSlice(alloc);
    errdefer declared_paths = .fromOwnedSlice(owned_declared_paths);
    const owned_unindexed_paths = try unindexed_paths.toOwnedSlice(alloc);
    return .{
        .name = name,
        .fields = owned_fields,
        .dynamic_rules = owned_rules,
        .open_dynamic_paths = owned_open_paths,
        .infer_type_dynamic_paths = owned_infer_paths,
        .declared_paths = owned_declared_paths,
        .unindexed_paths = owned_unindexed_paths,
    };
}

/// Record every declared property path and the subtrees whose declaration
/// disables indexing. Declarations that emit no text field (numeric shorthand,
/// `blob`, `embedding`, `x-antfly-index: false`, ...) are otherwise invisible
/// to the runtime, and the dynamic mapper would treat them as undeclared
/// fields whenever the enclosing object opts into dynamic indexing.
fn deriveRuntimeFullTextDeclaredProperty(
    alloc: std.mem.Allocator,
    path: []const u8,
    property: impl.DocumentProperty,
    declared_paths: *std.ArrayListUnmanaged([]const u8),
    unindexed_paths: *std.ArrayListUnmanaged([]const u8),
) !void {
    try appendUniqueOwnedPath(alloc, declared_paths, path);

    const item_unindexed = if (property.item) |item| item.antfly_index != null and !item.antfly_index.? else false;
    if ((property.antfly_index != null and !property.antfly_index.?) or item_unindexed) {
        // The subtree is excluded wholesale; its children need no entries.
        try appendUniqueOwnedPath(alloc, unindexed_paths, path);
        return;
    }

    const children = if (property.item) |item| item.properties else property.properties;
    for (children) |child| {
        const child_path = try appendPath(alloc, path, child.name);
        defer alloc.free(child_path);
        try deriveRuntimeFullTextDeclaredProperty(alloc, child_path, child, declared_paths, unindexed_paths);
    }
}

fn deriveRuntimeFullTextProperty(
    alloc: std.mem.Allocator,
    path: []const u8,
    property: impl.DocumentProperty,
    include_in_all_fields: []const []const u8,
    fields: *std.ArrayListUnmanaged(storage_schema.FullTextField),
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;

    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        if (item.properties.len > 0) {
            const child_include = if (item.include_in_all_fields.len > 0) item.include_in_all_fields else property.include_in_all_fields;
            for (item.properties) |child| {
                const child_path = try appendPath(alloc, path, child.name);
                defer alloc.free(child_path);
                try deriveRuntimeFullTextProperty(alloc, child_path, child, child_include, fields);
            }
        } else {
            try deriveRuntimeFullTextLeaf(alloc, path, property, item.*, include_in_all_fields, fields);
        }
        return;
    }

    if (property.properties.len > 0) {
        for (property.properties) |child| {
            const child_path = try appendPath(alloc, path, child.name);
            defer alloc.free(child_path);
            try deriveRuntimeFullTextProperty(alloc, child_path, child, property.include_in_all_fields, fields);
        }
        return;
    }

    try deriveRuntimeFullTextLeaf(alloc, path, property, null, include_in_all_fields, fields);
}

fn deriveRuntimeFullTextLeaf(
    alloc: std.mem.Allocator,
    path: []const u8,
    property: impl.DocumentProperty,
    item: ?impl.DocumentProperty,
    include_in_all_fields: []const []const u8,
    fields: *std.ArrayListUnmanaged(storage_schema.FullTextField),
) !void {
    const types = effectiveAntflyTypes(property, item);
    if (types.len == 0) return;

    const field_name = fieldNameFromPath(path);
    const should_include_in_all = containsString(include_in_all_fields, field_name);
    const primary_analyzer = effectiveAntflyAnalyzer(property, item) orelse "standard";

    const has_text = containsString(types, "text");
    const has_html = containsString(types, "html");
    const has_primary = has_text or has_html;
    const has_keyword = containsString(types, "keyword") or containsString(types, "link");
    const has_search_as_you_type = containsString(types, "search_as_you_type");
    const has_substring = containsString(types, "substring");
    // Companion types always sit next to an analyzed root field.
    const has_companion = has_search_as_you_type or has_substring;

    if (has_text and has_html) return;

    if (has_text or (!has_primary and has_companion)) {
        try appendFullTextField(alloc, fields, path, path, primary_analyzer, should_include_in_all);
    } else if (has_html) {
        try appendFullTextField(alloc, fields, path, path, effectiveAntflyAnalyzer(property, item) orelse "html", should_include_in_all);
    }

    if (has_keyword) {
        const emitted_name = if (has_primary or has_companion)
            try std.fmt.allocPrint(alloc, "{s}.keyword", .{path})
        else
            try alloc.dupe(u8, path);
        defer alloc.free(emitted_name);
        const include = should_include_in_all and !has_primary and !has_companion;
        try appendFullTextField(alloc, fields, path, emitted_name, "keyword", include);
    }

    if (has_substring) {
        // Suffix-indexed companion answering "contains" queries; see
        // `analysis.substring_analyzer`.
        const emitted_substring = try std.fmt.allocPrint(alloc, "{s}._substring", .{path});
        defer alloc.free(emitted_substring);
        try appendFullTextField(alloc, fields, path, emitted_substring, "substring", false);
    }

    if (has_search_as_you_type) {
        // The root prefix companion is valid only for the default analyzer.
        // Other/custom analyzers retain the dictionary-prefix fallback until a
        // semantics-equivalent companion is available for that analyzer.
        if (std.mem.eql(u8, primary_analyzer, "standard") or std.mem.eql(u8, primary_analyzer, "default")) {
            const emitted_root_prefix = try std.fmt.allocPrint(alloc, "{s}._root_prefix", .{path});
            defer alloc.free(emitted_root_prefix);
            try appendFullTextField(alloc, fields, path, emitted_root_prefix, "search_as_you_type_root_prefix", false);
        }

        const emitted_2gram = try std.fmt.allocPrint(alloc, "{s}._2gram", .{path});
        defer alloc.free(emitted_2gram);
        try appendFullTextField(alloc, fields, path, emitted_2gram, "search_as_you_type_2gram", false);

        const emitted_3gram = try std.fmt.allocPrint(alloc, "{s}._3gram", .{path});
        defer alloc.free(emitted_3gram);
        try appendFullTextField(alloc, fields, path, emitted_3gram, "search_as_you_type_3gram", false);

        const emitted_index_prefix = try std.fmt.allocPrint(alloc, "{s}._index_prefix", .{path});
        defer alloc.free(emitted_index_prefix);
        try appendFullTextField(alloc, fields, path, emitted_index_prefix, "search_as_you_type_index_prefix", false);
    }
}

fn deriveRuntimeFullTextDynamicProperty(
    alloc: std.mem.Allocator,
    path: []const u8,
    property: impl.DocumentProperty,
    rules: *std.ArrayListUnmanaged(storage_schema.FullTextDynamicRule),
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;

    if (property.additional_properties_schema) |additional_properties| {
        try appendDynamicRuleFromProperty(alloc, path, null, additional_properties.*, rules);
    }
    for (property.pattern_properties) |pattern_property| {
        try appendDynamicRuleFromProperty(alloc, path, pattern_property.pattern, pattern_property.property.*, rules);
    }

    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        if (item.properties.len > 0) {
            for (item.properties) |child| {
                const child_path = try appendPath(alloc, path, child.name);
                defer alloc.free(child_path);
                try deriveRuntimeFullTextDynamicProperty(alloc, child_path, child, rules);
            }
        }
        if (item.additional_properties_schema) |additional_properties| {
            try appendDynamicRuleFromProperty(alloc, path, null, additional_properties.*, rules);
        }
        for (item.pattern_properties) |pattern_property| {
            try appendDynamicRuleFromProperty(alloc, path, pattern_property.pattern, pattern_property.property.*, rules);
        }
        return;
    }

    if (property.properties.len > 0) {
        for (property.properties) |child| {
            const child_path = try appendPath(alloc, path, child.name);
            defer alloc.free(child_path);
            try deriveRuntimeFullTextDynamicProperty(alloc, child_path, child, rules);
        }
    }
}

fn deriveRuntimeFullTextOpenDynamicProperty(
    alloc: std.mem.Allocator,
    path: []const u8,
    property: impl.DocumentProperty,
    open_dynamic_paths: *std.ArrayListUnmanaged([]const u8),
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;

    if (!property.dynamic_infer_types and (property.additional_properties_allowed orelse false) and property.additional_properties_schema == null) {
        try appendUniqueOwnedPath(alloc, open_dynamic_paths, path);
    }

    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        if (!item.dynamic_infer_types and (item.additional_properties_allowed orelse false) and item.additional_properties_schema == null) {
            try appendUniqueOwnedPath(alloc, open_dynamic_paths, path);
        }
        if (item.properties.len > 0) {
            for (item.properties) |child| {
                const child_path = try appendPath(alloc, path, child.name);
                defer alloc.free(child_path);
                try deriveRuntimeFullTextOpenDynamicProperty(alloc, child_path, child, open_dynamic_paths);
            }
        }
        return;
    }

    if (property.properties.len > 0) {
        for (property.properties) |child| {
            const child_path = try appendPath(alloc, path, child.name);
            defer alloc.free(child_path);
            try deriveRuntimeFullTextOpenDynamicProperty(alloc, child_path, child, open_dynamic_paths);
        }
    }
}

fn deriveRuntimeFullTextInferTypeDynamicProperty(
    alloc: std.mem.Allocator,
    path: []const u8,
    property: impl.DocumentProperty,
    infer_type_dynamic_paths: *std.ArrayListUnmanaged([]const u8),
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;

    if (property.dynamic_infer_types and (property.additional_properties_allowed orelse false) and property.additional_properties_schema == null) {
        try appendUniqueOwnedPath(alloc, infer_type_dynamic_paths, path);
    }

    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        if (item.dynamic_infer_types and (item.additional_properties_allowed orelse false) and item.additional_properties_schema == null) {
            try appendUniqueOwnedPath(alloc, infer_type_dynamic_paths, path);
        }
        if (item.properties.len > 0) {
            for (item.properties) |child| {
                const child_path = try appendPath(alloc, path, child.name);
                defer alloc.free(child_path);
                try deriveRuntimeFullTextInferTypeDynamicProperty(alloc, child_path, child, infer_type_dynamic_paths);
            }
        }
        return;
    }

    if (property.properties.len > 0) {
        for (property.properties) |child| {
            const child_path = try appendPath(alloc, path, child.name);
            defer alloc.free(child_path);
            try deriveRuntimeFullTextInferTypeDynamicProperty(alloc, child_path, child, infer_type_dynamic_paths);
        }
    }
}

fn appendDynamicRuleFromProperty(
    alloc: std.mem.Allocator,
    parent_path: []const u8,
    segment_pattern: ?[]const u8,
    property: impl.DocumentProperty,
    rules: *std.ArrayListUnmanaged(storage_schema.FullTextDynamicRule),
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;
    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        if (item.properties.len > 0) {
            for (item.properties) |child| {
                try appendDynamicRuleFromNestedProperty(alloc, parent_path, segment_pattern, child.name, child, rules);
            }
            return;
        }
        return try appendDynamicLeafRule(alloc, parent_path, segment_pattern, "", item.*, rules);
    }

    if (property.properties.len > 0) {
        for (property.properties) |child| {
            try appendDynamicRuleFromNestedProperty(alloc, parent_path, segment_pattern, child.name, child, rules);
        }
        return;
    }

    try appendDynamicLeafRule(alloc, parent_path, segment_pattern, "", property, rules);
}

fn appendDynamicRuleFromNestedProperty(
    alloc: std.mem.Allocator,
    parent_path: []const u8,
    segment_pattern: ?[]const u8,
    relative_path: []const u8,
    property: impl.DocumentProperty,
    rules: *std.ArrayListUnmanaged(storage_schema.FullTextDynamicRule),
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;
    if (property.item) |item| {
        if (item.antfly_index != null and !item.antfly_index.?) return;
        if (item.properties.len > 0) {
            for (item.properties) |child| {
                const child_relative = try appendPath(alloc, relative_path, child.name);
                defer alloc.free(child_relative);
                try appendDynamicRuleFromNestedProperty(alloc, parent_path, segment_pattern, child_relative, child, rules);
            }
            return;
        }
        return try appendDynamicLeafRule(alloc, parent_path, segment_pattern, relative_path, item.*, rules);
    }

    if (property.properties.len > 0) {
        for (property.properties) |child| {
            const child_relative = try appendPath(alloc, relative_path, child.name);
            defer alloc.free(child_relative);
            try appendDynamicRuleFromNestedProperty(alloc, parent_path, segment_pattern, child_relative, child, rules);
        }
        return;
    }

    try appendDynamicLeafRule(alloc, parent_path, segment_pattern, relative_path, property, rules);
}

fn appendDynamicLeafRule(
    alloc: std.mem.Allocator,
    parent_path: []const u8,
    segment_pattern: ?[]const u8,
    relative_path: []const u8,
    property: impl.DocumentProperty,
    rules: *std.ArrayListUnmanaged(storage_schema.FullTextDynamicRule),
) !void {
    if (property.antfly_index != null and !property.antfly_index.?) return;
    const types = effectiveAntflyTypes(property, null);
    if (types.len == 0) return;

    var variants = std.ArrayListUnmanaged(storage_schema.FullTextDynamicVariant).empty;
    errdefer {
        for (variants.items) |variant| {
            alloc.free(variant.suffix);
            alloc.free(variant.analyzer);
        }
        variants.deinit(alloc);
    }

    const has_text = containsString(types, "text");
    const has_html = containsString(types, "html");
    const has_primary = has_text or has_html;
    const has_keyword = containsString(types, "keyword") or containsString(types, "link");
    const has_search_as_you_type = containsString(types, "search_as_you_type");
    const has_substring = containsString(types, "substring");
    const has_companion = has_search_as_you_type or has_substring;

    if (has_text and has_html) return;

    if (has_text or (!has_primary and has_companion)) {
        try appendDynamicVariant(alloc, &variants, "", "standard", false);
    } else if (has_html) {
        try appendDynamicVariant(alloc, &variants, "", "html", false);
    }

    if (has_keyword) {
        const suffix = if (has_primary or has_companion) ".keyword" else "";
        try appendDynamicVariant(alloc, &variants, suffix, "keyword", false);
    }

    if (has_substring) {
        try appendDynamicVariant(alloc, &variants, "._substring", "substring", false);
    }

    if (has_search_as_you_type) {
        // The root companion mirrors the standard root analyzer. HTML dynamic
        // fields use different tokenization, so emitting this variant would
        // consume index space while query planning correctly refuses to use it.
        if (!has_html) {
            try appendDynamicVariant(alloc, &variants, "._root_prefix", "search_as_you_type_root_prefix", false);
        }
        try appendDynamicVariant(alloc, &variants, "._2gram", "search_as_you_type_2gram", false);
        try appendDynamicVariant(alloc, &variants, "._3gram", "search_as_you_type_3gram", false);
        try appendDynamicVariant(alloc, &variants, "._index_prefix", "search_as_you_type_index_prefix", false);
    }

    if (variants.items.len == 0) return;
    try rules.append(alloc, .{
        .parent_path = try alloc.dupe(u8, parent_path),
        .segment_pattern = if (segment_pattern) |pattern| try alloc.dupe(u8, pattern) else null,
        .relative_path = try alloc.dupe(u8, relative_path),
        .variants = try variants.toOwnedSlice(alloc),
    });
}

fn appendDynamicVariant(
    alloc: std.mem.Allocator,
    variants: *std.ArrayListUnmanaged(storage_schema.FullTextDynamicVariant),
    suffix: []const u8,
    analyzer: []const u8,
    include_in_all: bool,
) !void {
    const owned_suffix = try alloc.dupe(u8, suffix);
    errdefer alloc.free(owned_suffix);
    const owned_analyzer = try alloc.dupe(u8, analyzer);
    errdefer alloc.free(owned_analyzer);
    try variants.append(alloc, .{
        .suffix = owned_suffix,
        .analyzer = owned_analyzer,
        .include_in_all = include_in_all,
    });
}

fn appendFullTextField(
    alloc: std.mem.Allocator,
    fields: *std.ArrayListUnmanaged(storage_schema.FullTextField),
    path: []const u8,
    emitted_name: []const u8,
    analyzer: []const u8,
    include_in_all: bool,
) !void {
    const owned_path = try alloc.dupe(u8, path);
    errdefer alloc.free(owned_path);
    const owned_name = try alloc.dupe(u8, emitted_name);
    errdefer alloc.free(owned_name);
    const owned_analyzer = try alloc.dupe(u8, analyzer);
    errdefer alloc.free(owned_analyzer);
    try fields.append(alloc, .{
        .path = owned_path,
        .emitted_name = owned_name,
        .analyzer = owned_analyzer,
        .include_in_all = include_in_all,
    });
}

fn effectiveAntflyTypes(property: impl.DocumentProperty, item: ?impl.DocumentProperty) []const []const u8 {
    if (property.antfly_types.len > 0) return property.antfly_types;
    if (property.antfly_field) |mapping| {
        if (mapping.field_type) |field_type| {
            if (inferAntflyType(field_type)) |inferred| return inferred;
        }
    }
    if (item) |item_property| {
        if (item_property.antfly_types.len > 0) return item_property.antfly_types;
        if (item_property.antfly_field) |mapping| {
            if (mapping.field_type) |field_type| {
                if (inferAntflyType(field_type)) |inferred| return inferred;
            }
        }
        if (item_property.field_type) |field_type| {
            if (inferAntflyType(field_type)) |inferred| return inferred;
        }
    }
    if (property.field_type) |field_type| {
        if (inferAntflyType(field_type)) |inferred| return inferred;
    }
    return &.{};
}

fn effectiveAntflyAnalyzer(property: impl.DocumentProperty, item: ?impl.DocumentProperty) ?[]const u8 {
    if (property.antfly_field) |mapping| {
        if (mapping.analyzer) |analyzer| return analyzer;
    }
    if (property.analyzer) |analyzer| return analyzer;
    if (item) |item_property| {
        if (item_property.antfly_field) |mapping| {
            if (mapping.analyzer) |analyzer| return analyzer;
        }
        return item_property.analyzer;
    }
    return null;
}

fn inferAntflyType(field_type: []const u8) ?[]const []const u8 {
    if (std.mem.eql(u8, field_type, "string")) return &.{"text"};
    if (std.mem.eql(u8, field_type, "text")) return &.{"text"};
    if (std.mem.eql(u8, field_type, "html")) return &.{"html"};
    if (std.mem.eql(u8, field_type, "keyword")) return &.{"keyword"};
    if (std.mem.eql(u8, field_type, "link")) return &.{"link"};
    if (std.mem.eql(u8, field_type, "search_as_you_type")) return &.{"search_as_you_type"};
    if (std.mem.eql(u8, field_type, "substring")) return &.{"substring"};
    return null;
}

fn appendPath(alloc: std.mem.Allocator, prefix: []const u8, field_name: []const u8) ![]u8 {
    if (prefix.len == 0) return try alloc.dupe(u8, field_name);
    return try std.fmt.allocPrint(alloc, "{s}.{s}", .{ prefix, field_name });
}

fn containsString(items: []const []const u8, needle: []const u8) bool {
    for (items) |item| {
        if (std.mem.eql(u8, item, needle)) return true;
    }
    return false;
}

fn findFullTextField(fields: []const storage_schema.FullTextField, emitted_name: []const u8) ?storage_schema.FullTextField {
    for (fields) |field| {
        if (std.mem.eql(u8, field.emitted_name, emitted_name)) return field;
    }
    return null;
}

fn appendUniqueOwnedPath(
    alloc: std.mem.Allocator,
    paths: *std.ArrayListUnmanaged([]const u8),
    value: []const u8,
) !void {
    for (paths.items) |existing| {
        if (std.mem.eql(u8, existing, value)) return;
    }
    const owned = try alloc.dupe(u8, value);
    errdefer alloc.free(owned);
    try paths.append(alloc, owned);
}

fn fieldNameFromPath(path: []const u8) []const u8 {
    const idx = std.mem.lastIndexOfScalar(u8, path, '.') orelse return path;
    return path[idx + 1 ..];
}

fn findFieldCapability(capabilities: []const storage_schema.FieldCapability, field: []const u8) ?storage_schema.FieldCapability {
    for (capabilities) |capability| {
        if (capability.field) |capability_field| {
            if (std.mem.eql(u8, capability_field, field)) return capability;
        }
    }
    return null;
}

test "runtime schema materializes default-analyzed search-as-you-type root prefixes" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {"schema": {"type":"object", "properties": {
        \\      "title": {"type":"string", "x-antfly-types":["text","search_as_you_type"]},
        \\      "custom": {"type":"string", "x-antfly-types":["text","search_as_you_type"], "x-antfly-analyzer":"french"},
        \\      "html_meta": {"type":"object", "additionalProperties":{"type":"string", "x-antfly-types":["html","search_as_you_type"]}}
        \\    }}}
        \\  }
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);
    const fields = runtime.full_text_documents[0].fields;
    const root_prefix = findFullTextField(fields, "title._root_prefix") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("search_as_you_type_root_prefix", root_prefix.analyzer);
    try std.testing.expect(findFullTextField(fields, "custom._root_prefix") == null);

    var html_index_prefix = false;
    var html_root_prefix = false;
    for (runtime.full_text_documents[0].dynamic_rules) |rule| {
        if (!std.mem.eql(u8, rule.parent_path, "html_meta")) continue;
        for (rule.variants) |variant| {
            if (std.mem.eql(u8, variant.suffix, "._index_prefix")) html_index_prefix = true;
            if (std.mem.eql(u8, variant.suffix, "._root_prefix")) html_root_prefix = true;
        }
    }
    try std.testing.expect(html_index_prefix);
    try std.testing.expect(!html_root_prefix);
}

test "runtime schema records declared and unindexed paths for the dynamic mapper" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {"schema": {"type":"object", "additionalProperties": true, "properties": {
        \\      "body": {"type":"string", "x-antfly-types":["text"]},
        \\      "stored_only": {"type":"string", "x-antfly-index": false},
        \\      "attachment": {"type":"string", "x-antfly-types":["blob"]},
        \\      "count": {"type":"integer"},
        \\      "meta": {"type":"object", "properties": {
        \\        "label": {"type":"string"},
        \\        "secret": {"type":"object", "x-antfly-index": false, "properties": {"token": {"type":"string"}}}
        \\      }},
        \\      "notes": {"type":"array", "items": {"type":"string", "x-antfly-index": false}},
        \\      "entries": {"type":"array", "items": {"type":"object", "properties": {"name": {"type":"string"}}}}
        \\    }}}
        \\  }
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);
    const document = runtime.full_text_documents[0];

    // Only `body` and `meta.label` and `entries.name` emit text fields; the rest
    // is invisible to the mapper unless it is recorded as declared.
    try std.testing.expectEqual(@as(usize, 3), document.fields.len);
    try std.testing.expectEqual(@as(usize, 1), document.open_dynamic_paths.len);
    try std.testing.expectEqualStrings("", document.open_dynamic_paths[0]);

    const expected_declared = [_][]const u8{
        "body",       "stored_only", "attachment", "count",   "meta",
        "meta.label", "meta.secret", "notes",      "entries", "entries.name",
    };
    try std.testing.expectEqual(expected_declared.len, document.declared_paths.len);
    for (expected_declared) |path| {
        try std.testing.expect(storage_schema.containsPath(document.declared_paths, path));
    }
    // Children of an unindexed subtree are covered by the subtree entry.
    try std.testing.expect(!storage_schema.containsPath(document.declared_paths, "meta.secret.token"));

    try std.testing.expectEqual(@as(usize, 3), document.unindexed_paths.len);
    try std.testing.expect(storage_schema.containsPath(document.unindexed_paths, "stored_only"));
    try std.testing.expect(storage_schema.containsPath(document.unindexed_paths, "meta.secret"));
    try std.testing.expect(storage_schema.containsPath(document.unindexed_paths, "notes"));

    // The lists round-trip through the durable runtime schema encoding.
    const encoded = try storage_schema.serializeSchema(alloc, runtime);
    defer alloc.free(encoded);
    const loaded = try storage_schema.deserializeSchema(alloc, encoded);
    defer storage_schema.freeSchema(alloc, loaded);
    try std.testing.expect(try storage_schema.schemasEqual(alloc, runtime, loaded));
    try std.testing.expectEqual(document.declared_paths.len, loaded.full_text_documents[0].declared_paths.len);
    try std.testing.expectEqual(document.unindexed_paths.len, loaded.full_text_documents[0].unindexed_paths.len);
}

test "runtime schema derives substring companions" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {"schema": {"type":"object", "properties": {
        \\      "title": {"type":"string", "x-antfly-types":["text","substring"]},
        \\      "sku": {"type":"string", "x-antfly-types":["substring","keyword"]},
        \\      "meta": {"type":"object", "additionalProperties":{"type":"string", "x-antfly-types":["substring"]}},
        \\      "code": {"type":"substring"},
        \\      "part": {"type":"string", "x-antfly-field":{"type":"substring"}}
        \\    }}}
        \\  }
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);
    const fields = runtime.full_text_documents[0].fields;

    const title_root = findFullTextField(fields, "title") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("standard", title_root.analyzer);
    const title_substring = findFullTextField(fields, "title._substring") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("substring", title_substring.analyzer);

    // A lone substring type still gets an analyzed root, and keyword moves to
    // its companion name exactly as it does next to search_as_you_type.
    const sku_root = findFullTextField(fields, "sku") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("standard", sku_root.analyzer);
    try std.testing.expect(findFullTextField(fields, "sku.keyword") != null);
    try std.testing.expect(findFullTextField(fields, "sku._substring") != null);

    // The bare schema spelling and the explicit mapping form both emit the
    // analyzed root plus the companion.
    try std.testing.expect(findFullTextField(fields, "code") != null);
    try std.testing.expect(findFullTextField(fields, "code._substring") != null);
    try std.testing.expect(findFullTextField(fields, "part") != null);
    try std.testing.expect(findFullTextField(fields, "part._substring") != null);

    var dynamic_substring = false;
    for (runtime.full_text_documents[0].dynamic_rules) |rule| {
        if (!std.mem.eql(u8, rule.parent_path, "meta")) continue;
        for (rule.variants) |variant| {
            if (std.mem.eql(u8, variant.suffix, "._substring")) {
                try std.testing.expectEqualStrings("substring", variant.analyzer);
                dynamic_substring = true;
            }
        }
    }
    try std.testing.expect(dynamic_substring);
}

test "runtime schema derives authoritative relational columns" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"count":{"type":"integer"},"score":{"type":["number","null"]},"payload":{"type":"json"},"embedding":{"type":"embedding"}},"required":["id","count"],"additionalProperties":false}}}}
    );
    defer parsed.deinit(alloc);
    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);

    try std.testing.expectEqual(storage_schema.StorageMode.relational, runtime.storage_mode);
    try std.testing.expectEqual(@as(usize, 5), runtime.relational_columns.len);
    try std.testing.expectEqual(storage_schema.RelationalColumnType.string, runtime.relational_columns[0].column_type);
    try std.testing.expect(runtime.relational_columns[0].required);
    try std.testing.expectEqual(storage_schema.RelationalColumnType.integer, runtime.relational_columns[1].column_type);
    try std.testing.expect(runtime.relational_columns[2].allows_null);
    try std.testing.expectEqual(storage_schema.RelationalColumnType.json, runtime.relational_columns[3].column_type);
    try std.testing.expect(runtime.relational_columns[3].is_json);
    try std.testing.expectEqual(storage_schema.RelationalJsonKind.any, runtime.relational_columns[3].json_kind);
    try std.testing.expectEqual(storage_schema.RelationalColumnType.dense_vector, runtime.relational_columns[4].column_type);
    try std.testing.expect(!runtime.relational_columns[4].is_json);
}

test "runtime schema derives internal doc values from sortable scalar mappings" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"dates","path_match":"created_at","mapping":{"type":"datetime","sortable":true,"missing_null_policy":"missing_rejected"}},
        \\    {"name":"body","path_match":"body","mapping":{"type":"text"}},
        \\    {"name":"rank","path_match":"rank","mapping":{"type":"numeric","sortable":false}},
        \\    {"name":"points","path_match":"location","mapping":{"type":"geo_point","index":true}},
        \\    {"name":"unindexed_points","path_match":"hidden_location","mapping":{"type":"geopoint","index":false}}
        \\  ]
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);

    try std.testing.expectEqual(@as(usize, 5), runtime.dynamic_templates.len);
    try std.testing.expect(runtime.dynamic_templates[0].mapping.doc_values);
    try std.testing.expect(runtime.dynamic_templates[0].mapping.sortable);
    try std.testing.expectEqual(storage_schema.MissingNullPolicy.missing_rejected, runtime.dynamic_templates[0].mapping.missing_null_policy);
    try std.testing.expect(!runtime.dynamic_templates[1].mapping.doc_values);
    try std.testing.expect(!runtime.dynamic_templates[1].mapping.sortable);
    try std.testing.expect(!runtime.dynamic_templates[2].mapping.doc_values);
    try std.testing.expect(!runtime.dynamic_templates[2].mapping.sortable);
    try std.testing.expectEqual(storage_schema.AntflyType.geopoint, runtime.dynamic_templates[3].mapping.field_type);
    try std.testing.expect(runtime.dynamic_templates[3].mapping.doc_values);
    try std.testing.expect(!runtime.dynamic_templates[3].mapping.sortable);
    try std.testing.expectEqual(storage_schema.AntflyType.geopoint, runtime.dynamic_templates[4].mapping.field_type);
    try std.testing.expect(!runtime.dynamic_templates[4].mapping.doc_values);
    try std.testing.expect(!runtime.dynamic_templates[4].mapping.sortable);
}

test "schema rejects sortable non-scalar dynamic mappings" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"body","path_match":"body","mapping":{"type":"text","sortable":true}}
        \\  ]
        \\}
    ));

    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"location","path_match":"location","mapping":{"type":"geo_point","sortable":true}}
        \\  ]
        \\}
    ));
}

test "runtime schema lowers document field mappings to exact declared fields" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "created_at": {
        \\            "type": "string",
        \\            "format": "date-time",
        \\            "x-antfly-field": {"type":"date","sortable":true}
        \\          },
        \\          "meta": {
        \\            "type": "object",
        \\            "properties": {
        \\              "rank": {"type":"number","x-antfly-field":{"type":"number","sortable":true}}
        \\            }
        \\          },
        \\          "title": {
        \\            "type": "string",
        \\            "x-antfly-field": {
        \\              "type": "text",
        \\              "fields": {
        \\                "keyword": {"type":"keyword","sortable":true}
        \\              }
        \\            }
        \\          },
        \\          "status": {
        \\            "type": "string",
        \\            "x-antfly-field": {"type":"keyword","sortable":true}
        \\          },
        \\          "location": {
        \\            "type": "object",
        \\            "x-antfly-field": {"type":"geo_point"}
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);

    try std.testing.expectEqual(@as(usize, 6), runtime.exact_fields.len);
    try std.testing.expectEqual(@as(usize, 0), runtime.dynamic_templates.len);
    const created_exact = storage_schema.findExactField(runtime.exact_fields, "created_at") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("created_at", created_exact.source_field);
    try std.testing.expectEqual(storage_schema.AntflyType.datetime, created_exact.mapping.field_type);
    try std.testing.expect(created_exact.mapping.doc_values);
    try std.testing.expect(created_exact.mapping.sortable);

    const created_mapping = storage_schema.resolveDeclaredFieldType(runtime, "created_at") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.datetime, created_mapping.field_type);
    try std.testing.expect(created_mapping.doc_values);
    try std.testing.expect(created_mapping.sortable);

    const rank_mapping = storage_schema.resolveDeclaredFieldType(runtime, "meta.rank") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.numeric, rank_mapping.field_type);
    try std.testing.expect(rank_mapping.doc_values);
    try std.testing.expect(rank_mapping.sortable);

    const title_mapping = storage_schema.resolveDeclaredFieldType(runtime, "title") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.text, title_mapping.field_type);
    try std.testing.expect(!title_mapping.doc_values);
    try std.testing.expect(!title_mapping.sortable);

    const keyword_mapping = storage_schema.resolveDeclaredFieldType(runtime, "title.keyword") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.keyword, keyword_mapping.field_type);
    try std.testing.expect(keyword_mapping.doc_values);
    try std.testing.expect(keyword_mapping.sortable);
    const keyword_exact = storage_schema.findExactField(runtime.exact_fields, "title.keyword") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("title", keyword_exact.source_field);

    const status_mapping = storage_schema.resolveDeclaredFieldType(runtime, "status") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.keyword, status_mapping.field_type);
    try std.testing.expect(status_mapping.doc_values);
    try std.testing.expect(status_mapping.sortable);

    const location_mapping = storage_schema.resolveDeclaredFieldType(runtime, "location") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.geopoint, location_mapping.field_type);
    try std.testing.expect(location_mapping.doc_values);
    try std.testing.expect(!location_mapping.sortable);
    try std.testing.expectEqual(@as(usize, 1), runtime.full_text_documents.len);
    const status_field = findFullTextField(runtime.full_text_documents[0].fields, "status") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("status", status_field.path);
    try std.testing.expectEqualStrings("keyword", status_field.analyzer);

    const capabilities = try storage_schema.fieldCapabilitiesAlloc(alloc, runtime);
    defer storage_schema.freeFieldCapabilities(alloc, capabilities);
    const created_capability = findFieldCapability(capabilities, "created_at") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.datetime, created_capability.field_type);
    try std.testing.expect(created_capability.doc_values);
    try std.testing.expect(created_capability.sortable);
    try std.testing.expectEqualStrings("schema_declared", created_capability.doc_value_coverage);
    try std.testing.expectEqualStrings("document_schema", created_capability.provenance);
    try std.testing.expectEqualStrings("declared", created_capability.queryability_state);
    const keyword_capability = findFieldCapability(capabilities, "title.keyword") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.keyword, keyword_capability.field_type);
    try std.testing.expect(keyword_capability.doc_values);
    try std.testing.expect(keyword_capability.sortable);
    try std.testing.expectEqualStrings("schema_declared", keyword_capability.doc_value_coverage);

    const location_capability = findFieldCapability(capabilities, "location") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.geopoint, location_capability.field_type);
    try std.testing.expect(location_capability.searchable);
    try std.testing.expect(location_capability.filterable);
    try std.testing.expect(!location_capability.aggregatable);
    try std.testing.expect(location_capability.doc_values);
    try std.testing.expect(!location_capability.sortable);
    try std.testing.expectEqualStrings("schema_declared", location_capability.doc_value_coverage);
    try std.testing.expectEqualStrings("declared", location_capability.queryability_state);
}

test "explicit document field mappings take precedence over dynamic templates" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"fallback","path_match":"*","mapping":{"type":"text"}}
        \\  ],
        \\  "document_schemas": {
        \\    "doc": {"schema": {"type":"object", "properties": {
        \\      "price": {"type":"number","x-antfly-field":{"type":"number","sortable":true}}
        \\    }}}
        \\  }
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);

    try std.testing.expectEqual(@as(usize, 1), runtime.exact_fields.len);
    try std.testing.expectEqualStrings("price", runtime.exact_fields[0].field);
    try std.testing.expectEqual(@as(usize, 1), runtime.dynamic_templates.len);
    try std.testing.expectEqualStrings("fallback", runtime.dynamic_templates[0].name);

    const declared = storage_schema.resolveDeclaredFieldType(runtime, "price") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.numeric, declared.field_type);
    try std.testing.expect(declared.sortable);

    const observed = storage_schema.resolveFieldTypeForValue(runtime, "price", .{ .integer = 42 }) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.numeric, observed.field_type);
    try std.testing.expect(observed.sortable);
}

test "document field mappings deduplicate compatible paths and reject conflicts" {
    const alloc = std.testing.allocator;
    var compatible = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "invoice": {"schema": {"type":"object", "properties": {
        \\      "price": {"type":"number","x-antfly-field":{"type":"number","sortable":true}}
        \\    }}},
        \\    "product": {"schema": {"type":"object", "properties": {
        \\      "price": {"type":"number","x-antfly-field":{"type":"numeric","sortable":true}}
        \\    }}}
        \\  }
        \\}
    );
    defer compatible.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, compatible);
    defer storage_schema.freeSchema(alloc, runtime);
    try std.testing.expectEqual(@as(usize, 1), runtime.exact_fields.len);
    try std.testing.expectEqualStrings("price", runtime.exact_fields[0].field);
    try std.testing.expectEqual(@as(usize, 0), runtime.dynamic_templates.len);

    var conflicting = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "invoice": {"schema": {"type":"object", "properties": {
        \\      "value": {"type":"number","x-antfly-field":{"type":"number","sortable":true}}
        \\    }}},
        \\    "product": {"schema": {"type":"object", "properties": {
        \\      "value": {"type":"string","x-antfly-field":{"type":"keyword","sortable":true}}
        \\    }}}
        \\  }
        \\}
    );
    defer conflicting.deinit(alloc);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, deriveRuntimeTableSchema(alloc, conflicting));

    var conflicting_source = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "article": {"schema": {"type":"object", "properties": {
        \\      "title": {"type":"string","x-antfly-field":{"type":"text","fields":{
        \\        "keyword":{"type":"keyword","sortable":true}
        \\      }}}
        \\    }}},
        \\    "legacy": {"schema": {"type":"object", "properties": {
        \\      "title": {"type":"object","properties":{
        \\        "keyword":{"type":"string","x-antfly-field":{"type":"keyword","sortable":true}}
        \\      }}
        \\    }}}
        \\  }
        \\}
    );
    defer conflicting_source.deinit(alloc);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, deriveRuntimeTableSchema(alloc, conflicting_source));
}

test "write validation enforces table-wide exact mappings across document types" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "default_type":"event",
        \\  "document_schemas": {
        \\    "event": {"schema": {"type":"object", "properties": {
        \\      "created_at": {"type":"string","x-antfly-field":{"type":"datetime","sortable":true}}
        \\    }}},
        \\    "note": {"schema": {"type":"object", "properties": {
        \\      "created_at": {"type":"string"}
        \\    }}}
        \\  }
        \\}
    );
    defer parsed.deinit(alloc);

    // Exact mappings define one physical table column even when a different
    // logical document schema admits the same JSON path.
    try validateWritesAgainstTableSchema(alloc, parsed, &.{.{
        .value = "{\"_type\":\"note\",\"created_at\":\"2026-08-20T12:00:00Z\"}",
    }});
    try std.testing.expectError(error.InvalidBatchRequest, validateWritesAgainstTableSchema(alloc, parsed, &.{.{
        .value = "{\"_type\":\"note\",\"created_at\":\"not-a-date\"}",
    }}));
}

test "composed schemas lower only unconditional equivalent exact mappings" {
    const alloc = std.testing.allocator;
    var all_of = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {"schema": {"type":"object", "allOf": [
        \\      {"properties":{"rank":{"type":"number","x-antfly-field":{"type":"number","sortable":true}}}},
        \\      {"properties":{"rank":{"minimum":0}}}
        \\    ]}}
        \\  }
        \\}
    );
    defer all_of.deinit(alloc);
    const all_of_runtime = try deriveRuntimeTableSchema(alloc, all_of);
    defer storage_schema.freeSchema(alloc, all_of_runtime);
    try std.testing.expectEqual(@as(usize, 1), all_of_runtime.exact_fields.len);
    try std.testing.expectEqualStrings("rank", all_of_runtime.exact_fields[0].field);

    var equivalent_any_of = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {"schema": {"type":"object", "properties": {
        \\      "rank": {"anyOf":[
        \\        {"type":"number","x-antfly-field":{"type":"number","sortable":true}},
        \\        {"type":"integer","x-antfly-field":{"type":"numeric","sortable":true}}
        \\      ]}
        \\    }}}
        \\  }
        \\}
    );
    defer equivalent_any_of.deinit(alloc);
    const equivalent_runtime = try deriveRuntimeTableSchema(alloc, equivalent_any_of);
    defer storage_schema.freeSchema(alloc, equivalent_runtime);
    try std.testing.expectEqual(@as(usize, 1), equivalent_runtime.exact_fields.len);
    try std.testing.expectEqualStrings("rank", equivalent_runtime.exact_fields[0].field);

    var conditional = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {"schema": {"type":"object", "properties": {
        \\      "rank": {"anyOf":[
        \\        {"type":"number","x-antfly-field":{"type":"number","sortable":true}},
        \\        {"type":"string"}
        \\      ]}
        \\    }}}
        \\  }
        \\}
    );
    defer conditional.deinit(alloc);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, deriveRuntimeTableSchema(alloc, conditional));
}

test "runtime schema retains shorthand exact scalar declarations as non-sortable capabilities" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "title": {"type":"string","x-antfly-types":["text"]},
        \\          "title_and_keyword": {"type":"string","x-antfly-types":["text","keyword"]},
        \\          "label": {"type":"string","x-antfly-types":["keyword"]},
        \\          "size": {"type":"number","x-antfly-types":["numeric"]},
        \\          "modified_at": {"type":"string","format":"date-time","x-antfly-types":["datetime"]}
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);

    try std.testing.expectEqual(@as(usize, 0), runtime.dynamic_templates.len);
    try std.testing.expectEqual(@as(usize, 4), runtime.declared_fields.len);
    const keyword_mapping = storage_schema.resolveDeclaredFieldType(runtime, "title_and_keyword.keyword") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.keyword, keyword_mapping.field_type);
    try std.testing.expect(!keyword_mapping.doc_values);
    try std.testing.expect(!keyword_mapping.sortable);

    const label_mapping = storage_schema.resolveDeclaredFieldType(runtime, "label") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.keyword, label_mapping.field_type);
    const size_mapping = storage_schema.resolveDeclaredFieldType(runtime, "size") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.numeric, size_mapping.field_type);
    const modified_mapping = storage_schema.resolveDeclaredFieldType(runtime, "modified_at") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(storage_schema.AntflyType.datetime, modified_mapping.field_type);

    const capabilities = try storage_schema.fieldCapabilitiesAlloc(alloc, runtime);
    defer storage_schema.freeFieldCapabilities(alloc, capabilities);
    try std.testing.expectEqual(@as(usize, 7), capabilities.len);
    for ([_][]const u8{ "title_and_keyword.keyword", "label", "size", "modified_at" }) |field| {
        const capability = findFieldCapability(capabilities, field) orelse return error.TestExpectedEqual;
        try std.testing.expect(!capability.doc_values);
        try std.testing.expect(!capability.sortable);
        try std.testing.expectEqualStrings("not_declared", capability.doc_value_coverage);
        try std.testing.expectEqualStrings("document_schema", capability.provenance);
        try std.testing.expectEqualStrings("missing_doc_values", capability.queryability_state);
        try std.testing.expectEqualStrings("unsupported", capability.sort_lifecycle_state);
    }
}

test "schema rejects sortable non-scalar document field mappings" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "body": {
        \\            "type": "string",
        \\            "x-antfly-field": {"type":"text","sortable":true}
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ));

    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "tags": {
        \\            "type": "array",
        \\            "items": {"type":"string"},
        \\            "x-antfly-field": {"type":"keyword","sortable":true}
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ));

    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseValidatedTableSchema(alloc,
        \\{
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "events": {
        \\            "type": "array",
        \\            "items": {
        \\              "type": "object",
        \\              "properties": {
        \\                "created_at": {
        \\                  "type": "string",
        \\                  "format": "date-time",
        \\                  "x-antfly-field": {"type":"date","sortable":true}
        \\                }
        \\              }
        \\            }
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ));
}

test "runtime schema derives and validates index sort metadata" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}},
        \\    {"name":"rank","path_match":"rank","mapping":{"type":"numeric","sortable":false}}
        \\  ],
        \\  "index_sort": [
        \\    {"field":"created_at","order":"desc"}
        \\  ]
        \\}
    );
    defer parsed.deinit(alloc);

    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime);

    try std.testing.expectEqual(@as(usize, 2), runtime.index_sort.len);
    try std.testing.expectEqualStrings("created_at", runtime.index_sort[0].field);
    try std.testing.expect(runtime.index_sort[0].desc);
    try std.testing.expectEqualStrings("_id", runtime.index_sort[1].field);
    try std.testing.expect(!runtime.index_sort[1].desc);

    var explicit_id = try parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}
        \\  ],
        \\  "index_sort": [
        \\    {"field":"created_at","order":"asc"},
        \\    {"field":"_id","order":"asc"}
        \\  ]
        \\}
    );
    defer explicit_id.deinit(alloc);
    const explicit_runtime = try deriveRuntimeTableSchema(alloc, explicit_id);
    defer storage_schema.freeSchema(alloc, explicit_runtime);
    try std.testing.expectEqual(@as(usize, 2), explicit_runtime.index_sort.len);
    try std.testing.expectEqualStrings("_id", explicit_runtime.index_sort[1].field);

    var match_mapping_type = try parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"dates","path_match":"meta.*_at","match_mapping_type":"date","mapping":{"type":"datetime","sortable":true}}
        \\  ],
        \\  "index_sort": [
        \\    {"field":"meta.created_at","order":"desc"}
        \\  ]
        \\}
    );
    defer match_mapping_type.deinit(alloc);
    const match_mapping_runtime = try deriveRuntimeTableSchema(alloc, match_mapping_type);
    defer storage_schema.freeSchema(alloc, match_mapping_runtime);
    try std.testing.expectEqual(@as(usize, 2), match_mapping_runtime.index_sort.len);
    try std.testing.expectEqualStrings("meta.created_at", match_mapping_runtime.index_sort[0].field);
    try std.testing.expect(match_mapping_runtime.index_sort[0].desc);
    try std.testing.expectEqualStrings("_id", match_mapping_runtime.index_sort[1].field);

    var unsortable = try parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"rank","path_match":"rank","mapping":{"type":"numeric","sortable":false}}
        \\  ],
        \\  "index_sort": [
        \\    {"field":"rank","order":"asc"}
        \\  ]
        \\}
    );
    defer unsortable.deinit(alloc);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, deriveRuntimeTableSchema(alloc, unsortable));

    var id_not_final = try parseValidatedTableSchema(alloc,
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}
        \\  ],
        \\  "index_sort": [
        \\    {"field":"_id","order":"asc"},
        \\    {"field":"created_at","order":"asc"}
        \\  ]
        \\}
    );
    defer id_not_final.deinit(alloc);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, deriveRuntimeTableSchema(alloc, id_not_final));
}

test "external lake schema binding survives durable serialization and preserves ownership" {
    const alloc = std.testing.allocator;
    var parsed = try parseValidatedTableSchema(alloc,
        \\{"version":7,"storage_mode":"relational","default_type":"row","enforce_types":true,"base_source":{"kind":"external","table_id":"orders","format":"iceberg","uri":"s3://bucket/orders","credentials":{"ref":"lake","scope":"orders"},"snapshot":{"mode":"snapshot_id","id":"123"},"schema_fingerprint":"schema-v7"},"document_schemas":{"row":{"schema":{"type":"object","properties":{"amount":{"type":"integer"}},"additionalProperties":false}}}}
    );
    const runtime = try deriveRuntimeTableSchema(alloc, parsed);
    parsed.deinit(alloc);
    defer storage_schema.freeSchema(alloc, runtime);
    const bytes = try storage_schema.serializeSchema(alloc, runtime);
    defer alloc.free(bytes);
    const restored = try storage_schema.deserializeSchema(alloc, bytes);
    defer storage_schema.freeSchema(alloc, restored);
    try std.testing.expect(try storage_schema.schemasEqual(alloc, runtime, restored));
    const source = restored.external_base_source.?.binding;
    try std.testing.expectEqualStrings("123", source.snapshot_mode.snapshot_id);
    try std.testing.expectEqualStrings("lake", source.credential_ref.?.ref_id);
    const projection = try storage_schema.serializeTextProjectionSchema(alloc, runtime);
    defer alloc.free(projection);
    const text_schema = try storage_schema.deserializeSchema(alloc, projection);
    defer storage_schema.freeSchema(alloc, text_schema);
    try std.testing.expect(text_schema.external_base_source == null);
}

test "external lake logical key adapters validate native typed schema columns" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "id", "missing", "payload" }, 0..) |key, ordinal| {
        const json = try std.fmt.allocPrint(a,
            \\{{"storage_mode":"relational","default_type":"row","base_source":{{"kind":"external","table_id":"events","format":"parquet","uri":"s3://bucket/events","row_identity":{{"key_columns":["{s}"]}}}},"document_schemas":{{"row":{{"schema":{{"type":"object","properties":{{"id":{{"type":"integer"}},"payload":{{"type":"object"}}}},"additionalProperties":false}}}}}}}}
        , .{key});
        defer a.free(json);
        var parsed = try parseValidatedTableSchema(a, json);
        defer parsed.deinit(a);
        if (ordinal == 0) {
            const runtime = try deriveRuntimeTableSchema(a, parsed);
            @import("../storage/schema.zig").freeSchema(a, runtime);
        } else try std.testing.expectError(error.InvalidSchemaUpdateRequest, deriveRuntimeTableSchema(a, parsed));
    }
}

test "SQL range defaults retain typed literals immutable reader capabilities and generated display" {
    const a = std.testing.allocator;
    const sql = "CREATE TABLE range_defaults (id text PRIMARY KEY, value numrange DEFAULT numrange(1.00,10.000))";
    var compiled = try @import("../sql/compiler.zig").compile(a, sql, .{});
    defer compiled.deinit();
    const bytes = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, compiled.statement.create_table);
    defer a.free(bytes);
    var validator = try CompiledTableValidator.init(a, bytes);
    defer validator.deinit(a);
    const runtime = validator.execution.expressions.?.table;
    try std.testing.expect(runtime.requires_range_expressions);
    try std.testing.expectEqual(@as(u32, 35), storage_schema.requiredReaderVersion(runtime));
    const encoded = try storage_schema.serializeSchema(a, runtime);
    defer a.free(encoded);
    const restored = try storage_schema.deserializeSchema(a, encoded);
    defer storage_schema.freeSchema(a, restored);
    try std.testing.expect(restored.requires_range_expressions);
    try std.testing.expect(!storage_schema.readerRequirementsForSchema(restored).canInterpret(34));
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var document = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"id\":\"one\"}", .{});
    try validator.execution.expressions.?.applyJson(arena.allocator(), &document);
    try std.testing.expectEqualStrings("[1.00,10.000)", document.object.get("value").?.string);
}

test "SQL range temporal declarations fence old readers and distinguish equality generations" {
    const a = std.testing.allocator;
    var compiled = try @import("../sql/compiler.zig").compile(a, "CREATE TABLE temporal_products (sku TEXT, valid_at NUMRANGE, CONSTRAINT period_key UNIQUE (sku, valid_at WITHOUT OVERLAPS))", .{});
    defer compiled.deinit();
    const bytes = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, compiled.statement.create_table);
    defer a.free(bytes);
    var parsed = try impl.parseSchema(a, bytes);
    defer parsed.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, parsed);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.requires_temporal_keys);
    try std.testing.expectEqual(@as(u32, 36), storage_schema.requiredReaderVersion(runtime));
    const encoded = try storage_schema.serializeSchema(a, runtime);
    defer a.free(encoded);
    const restored = try storage_schema.deserializeSchema(a, encoded);
    defer storage_schema.freeSchema(a, restored);
    try std.testing.expect(restored.requires_temporal_keys);
    try std.testing.expect(!storage_schema.readerRequirementsForSchema(restored).canInterpret(35));
    const declarations = @import("relational_declarations.zig");
    const temporal = try declarations.definitionFingerprints(a, parsed, runtime);
    defer declarations.freeDefinitions(a, temporal);
    @constCast(parsed.unique_constraints.?.value)[0].without_overlaps_column = null;
    // This cohort does not activate ordinary equality-only range keys/FKs.
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, declarations.definitionFingerprints(a, parsed, runtime));
    @constCast(parsed.unique_constraints.?.value)[0].columns = parsed.unique_constraints.?.value[0].columns.?[0..1];
    const equality = try declarations.definitionFingerprints(a, parsed, runtime);
    defer declarations.freeDefinitions(a, equality);
    try std.testing.expect(!std.mem.eql(u8, &temporal[0].fingerprint, &equality[0].fingerprint));
}

test "document generated columns prepare ordered results and verify canonical restore without repair" {
    const a = std.testing.allocator;
    const definition =
        \\{"version":1,"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"decorated","expression":{"op":"concat","args":[{"op":"column","column":"lowered"},{"op":"literal","type":"string","value":"!"}]}},{"column":"lowered","expression":{"op":"lower_ascii","args":[{"op":"column","column":"title"}]}},{"column":"missing","expression":{"op":"column","column":"optional"}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"},"lowered":{"type":"keyword","x-antfly-column-name":"normalized"},"decorated":{"type":"keyword"},"optional":{"type":"keyword"},"missing":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var validator = try CompiledTableValidator.init(a, definition);
    defer validator.deinit(a);
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const r = region.allocator();
    var value = try std.json.parseFromSliceLeaky(std.json.Value, r, "{\"title\":\"LAUNCH\",\"lowered\":\"forged\",\"missing\":\"forged\",\"payload\":{\"keep\":[1,null]}}", .{});
    try validator.prepareValue(r, a, &value);
    try std.testing.expectEqualStrings("launch", value.object.get("lowered").?.string);
    try std.testing.expectEqualStrings("launch!", value.object.get("decorated").?.string);
    try std.testing.expect(!value.object.contains("missing"));
    try std.testing.expectEqual(@as(usize, 2), value.object.get("payload").?.object.get("keep").?.array.items.len);
    try validator.validateValue(a, &value);
    const layout = validator.document_layout.?;
    for (layout.columns) |column| {
        if (std.mem.eql(u8, column.name, "lowered") or std.mem.eql(u8, column.name, "normalized") or std.mem.eql(u8, column.name, "missing")) try std.testing.expect(column.generated);
        if (std.mem.eql(u8, column.name, "title")) try std.testing.expect(!column.generated);
    }
    try value.object.put(r, "lowered", .{ .string = "forged" });
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.validateValue(a, &value));
    try std.testing.expectEqualStrings("forged", value.object.get("lowered").?.string);
    try value.object.put(r, "lowered", .{ .string = "launch" });
    try value.object.put(r, "missing", .null);
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.validateValue(a, &value));
    _ = value.object.orderedRemove("missing");
    _ = value.object.orderedRemove("decorated");
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.validateValue(a, &value));
}

test "document generated columns require durable producer capabilities and strict target admission" {
    const a = std.testing.allocator;
    const definition =
        \\{"version":1,"enforce_types":true,"generated_columns":[{"column":"g","expression":{"op":"lower_ascii","args":[{"op":"column","column":"title"}]}}],"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"},"g":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var validator = try CompiledTableValidator.init(a, definition);
    defer validator.deinit(a);
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(runtime.storage_mode == .document);
    try std.testing.expect(runtime.requires_document_expressions and runtime.requires_public_schema);
    const required = storage_schema.readerRequirementsForSchema(runtime);
    try std.testing.expectEqual(@as(u32, 38), required.semantic_version);
    try std.testing.expect(!(@import("../common/schema_readers.zig").ReaderCapabilities{ .semantic_ceiling = 37, .encoding_ceiling = 38 }).supports(required));
    const encoded = try storage_schema.serializeSchema(a, runtime);
    defer a.free(encoded);
    const decoded = try storage_schema.deserializeSchema(a, encoded);
    defer storage_schema.freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_document_expressions and decoded.requires_public_schema);
    for (0..encoded.len) |length| {
        const truncated = storage_schema.deserializeSchema(a, encoded[0..length]) catch continue;
        storage_schema.freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, encoded);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    try std.testing.expectError(error.InvalidSchema, storage_schema.deserializeSchema(a, corrupt));
    const bad =
        \\{"generated_columns":[{"column":"undeclared","expression":{"op":"literal","type":"string","value":"x"}}],"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"}},"additionalProperties":true}}}}
    ;
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, CompiledTableValidator.init(a, bad));
}

test "document generated JSON nulls and owned batch preparation survive allocation failure" {
    const a = std.testing.allocator;
    const definition =
        \\{"version":1,"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"g","expression":{"op":"column","column":"data"}},{"column":"kind","expression":{"op":"jsonb_typeof","args":[{"op":"column","column":"data"}]}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"data":{"type":"object","nullable":true},"g":{"type":"object","nullable":true},"kind":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var validator = try CompiledTableValidator.init(a, definition);
    defer validator.deinit(a);
    const Run = struct {
        fn run(fault: std.mem.Allocator, owner: CompiledTableValidator) !void {
            var prepared = try @import("../storage/db/document_mapper.zig").PreparedDocumentBatch.init(fault, &.{
                .{ .key = "literal", .value = "{\"data\":null,\"unknown\":[1,2]}" },
                .{ .key = "absent", .value = "{\"g\":null,\"unknown\":true}" },
            }, owner, false);
            defer prepared.deinit();
            const literal = prepared.roots[0].?;
            const absent = prepared.roots[1].?;
            try std.testing.expect(literal.object.get("g").? == .null);
            try std.testing.expectEqualStrings("null", literal.object.get("kind").?.string);
            try std.testing.expect(!absent.object.contains("g") and !absent.object.contains("kind"));
            try std.testing.expectEqual(@as(usize, 0), prepared.writes[0].json_null_fields.len);
            var restored = try @import("../storage/db/document_mapper.zig").PreparedDocumentBatch.init(fault, prepared.writes, owner, true);
            defer restored.deinit();
            try std.testing.expectEqualStrings(prepared.writes[0].value, restored.writes[0].value);
        }
    };
    try Run.run(a, validator);
    try std.testing.checkAllAllocationFailures(a, Run.run, .{validator});
    var forged = try std.json.parseFromSlice(std.json.Value, a, "{\"data\":null,\"g\":null,\"kind\":\"missing\"}", .{});
    defer forged.deinit();
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, validator.validateValue(a, &forged.value));
    try std.testing.expectEqualStrings("missing", forged.value.object.get("kind").?.string);
}

test "document generated preparation shares row ownership and extraction without reparsing" {
    const a = std.testing.allocator;
    const mapper = @import("../storage/db/document_mapper.zig");
    const definition =
        \\{"version":1,"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"g","expression":{"op":"lower_ascii","args":[{"op":"column","column":"title"}]}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"},"g":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var validator = try CompiledTableValidator.init(a, definition);
    defer validator.deinit(a);
    for ([_]usize{ 32, 256 }) |count| {
        const input = try a.alloc(@import("../storage/db/types.zig").BatchWrite, count);
        defer a.free(input);
        for (input) |*write| write.* = .{ .key = "row", .value = "{\"title\":\"LAUNCH\",\"unknown\":{\"keep\":[1,2,3]}}" };
        // Both alternatives compute identical values. The comparison models
        // normalizing to bytes and reparsing for extraction versus retaining
        // the one owned parse through the existing mapper boundary.
        var separate = std.testing.FailingAllocator.init(a, .{});
        const before = separate.allocator();
        for (input) |write| {
            var parsed = try std.json.parseFromSlice(std.json.Value, before, write.value, .{ .parse_numbers = false });
            defer parsed.deinit();
            try validator.prepareValue(parsed.arena.allocator(), before, &parsed.value);
            const bytes = try std.json.Stringify.valueAlloc(before, parsed.value, .{});
            defer before.free(bytes);
            var extracted = try mapper.extractWrite(before, write.key, bytes);
            defer extracted.deinit(before);
            try std.testing.expectEqualStrings("launch", parsed.value.object.get("g").?.string);
        }
        var shared = std.testing.FailingAllocator.init(a, .{});
        const after = shared.allocator();
        {
            var prepared = try mapper.PreparedDocumentBatch.init(after, input, validator, false);
            defer prepared.deinit();
            for (prepared.writes, prepared.roots) |write, root| {
                var extracted = try mapper.extractWriteFromParsed(after, write.key, write.value, root.?);
                defer extracted.deinit(after);
                try std.testing.expectEqualStrings("launch", root.?.object.get("g").?.string);
                try std.testing.expectEqualStrings(write.value, extracted.cleaned_value.?);
            }
        }
        try std.testing.expectEqual(separate.allocated_bytes, separate.freed_bytes);
        try std.testing.expectEqual(shared.allocated_bytes, shared.freed_bytes);
        try std.testing.expect(shared.allocations < separate.allocations);
        std.debug.print("DOCUMENT_PRODUCER_BIND rows={d} reparsed_allocs={d} reparsed_bytes={d} shared_allocs={d} shared_bytes={d}\n", .{ count, separate.allocations, separate.allocated_bytes, shared.allocations, shared.allocated_bytes });
    }
}

test "document generated schema changes reject before publication without treating counts as authority" {
    const a = std.testing.allocator;
    const source =
        \\{"version":1,"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"g","expression":{"op":"lower_ascii","args":[{"op":"column","column":"title"}]}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"},"g":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var changed = try std.json.parseFromSlice(std.json.Value, a, source, .{});
    defer changed.deinit();
    const region = changed.arena.allocator();
    try changed.value.object.put(region, "version", .{ .integer = 2 });
    const same = try std.json.Stringify.valueAlloc(region, changed.value, .{});
    try @import("relational_expression.zig").validateSchemaUpdate(a, source, same);
    const expression = &changed.value.object.getPtr("generated_columns").?.array.items[0].object.getPtr("expression").?.object;
    try expression.put(region, "op", .{ .string = "upper_ascii" });
    const replacement = try std.json.Stringify.valueAlloc(region, changed.value, .{});
    try std.testing.expectError(error.GeneratedColumnRewriteRequired, @import("relational_expression.zig").validateSchemaUpdate(a, source, replacement));
    _ = changed.value.object.orderedRemove("generated_columns");
    const removed = try std.json.Stringify.valueAlloc(region, changed.value, .{});
    try std.testing.expectError(error.GeneratedColumnRewriteRequired, @import("relational_expression.zig").validateSchemaUpdate(a, source, removed));
}

test "document generated producers preserve artifact-only commands and reject reserved targets" {
    const a = std.testing.allocator;
    const definition =
        \\{"version":1,"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"g","expression":{"op":"literal","type":"string","value":"constant"}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"g":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var validator = try CompiledTableValidator.init(a, definition);
    defer validator.deinit(a);
    const mapper = @import("../storage/db/document_mapper.zig");
    var prepared = try mapper.PreparedDocumentBatch.init(a, &.{
        .{ .key = "artifact", .value = "{\"_embeddings\":{}}" },
        .{ .key = "empty", .value = "{}" },
    }, validator, false);
    defer prepared.deinit();
    try std.testing.expect(!prepared.roots[0].?.object.contains("g"));
    try std.testing.expectEqualStrings("constant", prepared.roots[1].?.object.get("g").?.string);
    var extracted = try mapper.extractWriteFromParsed(a, prepared.writes[0].key, prepared.writes[0].value, prepared.roots[0].?);
    defer extracted.deinit(a);
    try std.testing.expect(!extracted.hasDocument());
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, mapper.PreparedDocumentBatch.init(a, prepared.writes[0..1], validator, true));
    for ([_][]const u8{ "_id", "_doc", "_version", "_type", "_edges", "_embeddings", "_summaries", "_artifacts", "_chunks" }) |name| {
        var proposed = try std.json.parseFromSlice(std.json.Value, a, definition, .{});
        defer proposed.deinit();
        const r = proposed.arena.allocator();
        try proposed.value.object.getPtr("generated_columns").?.array.items[0].object.put(r, "column", .{ .string = name });
        const column = try std.json.parseFromSliceLeaky(std.json.Value, r, "{\"type\":\"keyword\"}", .{});
        try proposed.value.object.getPtr("document_schemas").?.object.getPtr("doc").?.object.getPtr("schema").?.object.getPtr("properties").?.object.put(r, name, column);
        const bytes = try std.json.Stringify.valueAlloc(r, proposed.value, .{});
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, CompiledTableValidator.init(a, bytes));
    }
}

test "document generated preservation retains historical bytes without applying future constraints" {
    const a = std.testing.allocator;
    const definition =
        \\{"version":2,"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"g","expression":{"op":"lower_ascii","args":[{"op":"column","column":"title"}]}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text","maxLength":2},"g":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var validator = try CompiledTableValidator.init(a, definition);
    defer validator.deinit(a);
    const mapper = @import("../storage/db/document_mapper.zig");
    const historical = "{ \"title\" : \"LAUNCH\", \"g\": \"launch\", \"unknown\": [1.00,null] }";
    var preserved = try mapper.PreparedDocumentBatch.init(a, &.{.{ .key = "old", .value = historical }}, validator, true);
    defer preserved.deinit();
    try std.testing.expectEqualStrings(historical, preserved.writes[0].value);
    try std.testing.expectError(error.InvalidBatchRequest, mapper.PreparedDocumentBatch.init(a, &.{.{ .key = "new", .value = historical }}, validator, false));
    try std.testing.expectError(error.InvalidRelationalGeneratedValue, mapper.PreparedDocumentBatch.init(a, &.{.{ .key = "old", .value = "{\"title\":\"LAUNCH\",\"g\":\"forged\"}" }}, validator, true));
}

test "document generated empty declarations preserve ordinary document admission" {
    const a = std.testing.allocator;
    var validator = try CompiledTableValidator.init(a, "{\"generated_columns\":[]}");
    defer validator.deinit(a);
    try std.testing.expect(validator.execution.expressions == null);
    const runtime = try deriveRuntimeTableSchema(a, validator.schema);
    defer storage_schema.freeSchema(a, runtime);
    try std.testing.expect(!runtime.requires_document_expressions and !runtime.requires_public_schema);
    var value: std.json.Value = .{ .integer = 42 };
    try validator.prepareValue(a, a, &value);
    try std.testing.expectEqual(@as(i64, 42), value.integer);
}

test "document generated dependencies require persisted sources and unwind rejected programs" {
    const a = std.testing.allocator;
    const definition =
        \\{"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"g","expression":{"op":"literal","type":"string","value":"constant"}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"g":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    for ([_][]const u8{ "_id", "_doc", "_version", "_edges", "_embeddings", "_summaries", "_artifacts", "_chunks", "_type" }) |name| {
        var proposed = try std.json.parseFromSlice(std.json.Value, a, definition, .{});
        defer proposed.deinit();
        const region = proposed.arena.allocator();
        const property = try std.json.parseFromSliceLeaky(std.json.Value, region, "{\"type\":\"keyword\"}", .{});
        try proposed.value.object.getPtr("document_schemas").?.object.getPtr("doc").?.object.getPtr("schema").?.object.getPtr("properties").?.object.put(region, name, property);
        // Merely declaring a directive is harmless if the program never reads it.
        const unused = try std.json.Stringify.valueAlloc(region, proposed.value, .{});
        if (std.mem.eql(u8, name, "_id")) {
            // The public document schema already reserves this virtual root.
            try std.testing.expectError(error.InvalidSchemaUpdateRequest, CompiledTableValidator.init(a, unused));
            continue;
        }
        var valid = try CompiledTableValidator.init(a, unused);
        valid.deinit(a);
        var reference: std.json.ObjectMap = .empty;
        try reference.put(region, "op", .{ .string = "column" });
        try reference.put(region, "column", .{ .string = name });
        try proposed.value.object.getPtr("generated_columns").?.array.items[0].object.put(region, "expression", .{ .object = reference });
        const bytes = try std.json.Stringify.valueAlloc(region, proposed.value, .{});
        if (std.mem.eql(u8, name, "_type")) {
            var persisted = try CompiledTableValidator.init(a, bytes);
            persisted.deinit(a);
        } else {
            const Run = struct {
                fn run(fault: std.mem.Allocator, schema_json: []const u8) !void {
                    var accepted = CompiledTableValidator.init(fault, schema_json) catch |err| switch (err) {
                        error.InvalidSchemaUpdateRequest => return,
                        else => return err,
                    };
                    accepted.deinit(fault);
                    return error.TestUnexpectedResult;
                }
            };
            try Run.run(a, bytes);
            try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Run.run, .{bytes});
        }
    }
}

test "document generated SQL COPY candidates defer NOT NULL and CHECK while selected rows finalize strictly" {
    const a = std.testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var create = try @import("../sql/compiler.zig").compile(a, "CREATE TABLE t(id BIGINT NOT NULL,n BIGINT DEFAULT 7,g BIGINT GENERATED ALWAYS AS (10 / (n - 7)) STORED,CHECK(n > 0))", .{});
    defer create.deinit();
    const json = try @import("../sql/ddl_runtime.zig").createSchemaAlloc(a, create.statement.create_table);
    defer a.free(json);
    for ([_][]const u8{ "relational", "document" }) |mode| {
        var declaration = try std.json.parseFromSliceLeaky(std.json.Value, owned, json, .{});
        try declaration.object.put(owned, "storage_mode", .{ .string = mode });
        if (std.mem.eql(u8, mode, "document")) {
            try declaration.object.put(owned, "enforce_types", .{ .bool = true });
            for ([_][]const u8{ "column_defaults", "checks", "relational_indexes", "unique_constraints", "foreign_keys" }) |name| _ = declaration.object.orderedRemove(name);
            const properties = declaration.object.get("document_schemas").?.object.get("row").?.object.get("schema").?.object.get("properties").?.object;
            for (properties.values()) |*property| _ = property.object.orderedRemove("x-antfly-sql-type");
        }
        const current = try std.json.Stringify.valueAlloc(a, declaration, .{});
        defer a.free(current);
        var validator = try CompiledTableValidator.init(a, current);
        defer validator.deinit(a);
        var candidate: std.json.Value = .{ .object = .empty };
        // Documents support generated fields, while omitted SQL defaults and
        // relational CHECK declarations remain relational schema features.
        if (std.mem.eql(u8, mode, "document")) try candidate.object.put(owned, "n", .{ .integer = 7 });
        const nulls = try validator.prepareCandidateValueWithNulls(owned, &candidate, &.{});
        try std.testing.expectEqual(@as(i64, 7), candidate.object.get("n").?.integer);
        try std.testing.expect(!candidate.object.contains("g"));
        try std.testing.expect(!candidate.object.contains("id"));
        try candidate.object.put(owned, "n", .{ .integer = 8 });
        try std.testing.expectError(error.SqlNotNullViolation, validator.prepareSelectedValueWithNulls(owned, &candidate, nulls.fields));
        try candidate.object.put(owned, "id", .{ .integer = 1 });
        _ = try validator.prepareSelectedValueWithNulls(owned, &candidate, nulls.fields);
        try std.testing.expectEqual(@as(i64, 10), candidate.object.get("g").?.integer);
        // Selection must not reapply a removed/null default.
        _ = candidate.object.orderedRemove("n");
        _ = try validator.prepareSelectedValueWithNulls(owned, &candidate, &.{});
        try std.testing.expect(!candidate.object.contains("n"));
    }
}

test "typed document paths advertise a semantic floor and leave write validation independent" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const authored =
        \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"metadata":{}},"additionalProperties":true}}},"document_sql_columns":[{"name":"plan","path":["metadata","plan"],"type":"keyword"}],"sql_view_requirements":[{"view_name":"support_view","required_indexes":["support_fts"]}]}
    ;
    var prepared = try PreparedSchemaDefinition.init(a, authored);
    defer prepared.deinit(a);
    const readers = @import("../common/schema_readers.zig");
    try std.testing.expectEqual(readers.sql_view_index_semantic_version, prepared.readerRequirements().semantic_version);
    const columns = try @import("../sql/document_row.zig").deriveColumns(a, prepared.public_schema);
    var found = false;
    for (columns) |column| {
        if (!std.mem.eql(u8, column.name, "plan")) continue;
        found = true;
        try std.testing.expect(column.generated);
        try std.testing.expectEqual(@as(usize, 2), column.document_path.len);
        try std.testing.expectEqualStrings("metadata", column.document_path[0]);
        try std.testing.expectEqualStrings("plan", column.document_path[1]);
    }
    try std.testing.expect(found);
    var validator = try CompiledTableValidator.initParsed(a, prepared.public_schema);
    defer validator.deinit(a);
    var body = try std.json.parseFromSlice(std.json.Value, a, "{\"metadata\":{\"plan\":17}}", .{});
    defer body.deinit();
    try validator.validateValue(a, &body.value);
}
