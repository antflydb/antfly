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

//! Request-owned SQL binding contract. Implementations resolve only referenced
//! names, authorize their current logical resources, and pin physical identity
//! and schema together. This is not another durable catalog or storage engine.
const std = @import("std");
const ast = @import("ast.zig");
pub const collations = @import("../system_catalog/collations.zig");
pub const collation_binding = @import("collation_binding.zig");
pub const collation_native = @import("native_collation.zig");

pub const graph_relation = @import("graph_relation.zig");
pub const Count = @import("cypher").multiplicity.Count;
pub const Multiplicity = @import("cypher").runtime.Multiplicity;

pub const enum_values = @import("../common/sql_enum_value.zig");
pub const domain_definitions = @import("domain_definition.zig");
pub const domain_rows = @import("../schema/domain_row.zig");
pub const domain_values = @import("../schema/domain_value.zig");
pub const domain_types = @import("../system_catalog/domain_types.zig");
pub const named_types = @import("../system_catalog/named_types.zig");
pub const view_index_requirements = @import("../common/sql_view_index_requirement.zig");
pub const collation_layouts = @import("../common/sql_collation_layout.zig");
pub const named_layouts = @import("../common/sql_named_type_layout.zig");
pub const type_retirement = @import("type_retirement.zig");
pub const schema_columns = @import("schema_columns.zig");

test {
    _ = named_types;
    _ = domain_types;
    _ = domain_values;
    _ = domain_rows;
    _ = domain_definitions;
    _ = named_layouts;
    _ = type_retirement;
    _ = enum_values;
    _ = @import("enum_execution_test.zig");
    _ = @import("domain_execution_test.zig");
    _ = @import("domain_mutation.zig");
    _ = @import("../storage/db/relational/rows/enum_test.zig");
}

pub const cloneDocumentPath = @import("document_path.zig").clone;

pub const Column = struct {
    name: []const u8,
    path: []const u8,
    /// Compiled literal object keys; path remains the logical SQL cell name.
    read_type_guard: bool = false,
    document_path: @import("document_path.zig").Path = &.{},
    type: ast.ColumnType,
    temporal_kind: ?@import("temporal/value.zig").Kind = null,
    element_type: ?@import("array/value.zig").ElementType = null,
    numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null,
    enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
    domain_view: ?*const @import("../schema/domain_value.zig").View = null,
    /// Physical immutable layout ordinal; SQL projections must not invent it.
    storage_ordinal: ?u32 = null,
    nullable: bool = true,
    /// Optional document properties that reject JSON null represent SQL NULL
    /// by absence. Raw _doc values never pass through this assignment boundary.
    document_null_is_absent: bool = false,

    /// Native stored generated columns are readable but never SQL assignable.
    generated: bool = false,
    /// Native row preparation fills absent DEFAULT cells after SQL evaluation.
    defaulted: bool = false,
    /// An omitted default depends on this SQL transaction's captured clock.
    clock_defaulted: bool = false,
    sequence_default: ?*const @import("../system_catalog/column_sequences.zig").Binding = null,

    pub fn assignStorageValue(self: Column, alloc: std.mem.Allocator, object: *std.json.ObjectMap, value: std.json.Value, sql_null: bool) !void {
        if (self.document_path.len != 0) return @import("document_path.zig").assign(alloc, object, self.document_path, value, sql_null and self.document_null_is_absent);
        if (sql_null and self.document_null_is_absent) {
            _ = object.orderedRemove(self.path);
        } else try object.put(alloc, self.path, value);
    }

    /// Borrow one immutable native layout's complete SQL domain. Shared by
    /// query binding and installed RLS: unrelated array/numeric columns must
    /// neither block activation nor lose their widths/modifiers in policies.
    pub fn fromRelational(column: anytype, view: ?*const enum_values.View) !Column {
        if ((column.column_type == .enumeration) != (view != null)) return error.UnsupportedSqlExecution;
        if (view) |bound| if (column.named_type_id != bound.record.identity.id) return error.InvalidSqlBackendResponse;
        return .{
            .name = column.name,
            .path = column.path,
            .enum_view = view,
            .nullable = !column.required or column.allows_null,
            .element_type = column.sql_element_type,
            .numeric_modifier = column.numeric_modifier,
            .type = switch (column.column_type) {
                .string => if (column.sql_element_type == .uuid) .uuid else .string,
                .numrange => .numrange,
                .daterange => .daterange,
                .tsrange => .tsrange,
                .tstzrange => .tstzrange,
                .integer => .integer,
                .number, .numeric => .number,
                .boolean => .boolean,
                .datetime => .datetime,
                .json => .json,
                .blob => .bytea,
                .sql_array => .array,
                .enumeration => .enumeration,
                else => return error.UnsupportedSqlExecution,
            },
        };
    }

    pub fn fromRelationalDomain(column: anytype, view: *const domain_values.View) !Column {
        const identity = view.identity orelse return error.InvalidSqlBackendResponse;
        if (column.named_type_id != identity.id or column.column_type != view.column.column_type or column.sql_element_type != view.column.sql_element_type or
            !@import("../common/sql_builtin_type.zig").NumericModifier.eql(column.numeric_modifier, view.column.numeric_modifier) or
            column.is_json != view.column.is_json or column.json_kind != view.column.json_kind) return error.InvalidSqlBackendResponse;
        var physical = column;
        physical.named_type_id = if (view.enumeration) |enumeration| enumeration.record.identity.id else null;
        var result = try fromRelational(physical, view.enumeration);
        result.domain_view = view;
        var current: ?*const domain_values.View = view;
        while (current) |contract| : (current = contract.parent) {
            if (contract.default != null) {
                result.defaulted = true;
                break;
            }
        }
        return result;
    }

    /// A view dependency binds a logical SQL domain, not the spelling of its
    /// name/path, nullability, generation expression, or DEFAULT clause.
    pub fn identitySignature(self: Column, _: std.mem.Allocator) ![32]u8 {
        if ((self.type == .enumeration) != (self.enum_view != null)) return error.InvalidSqlBackendResponse;
        if (self.enum_view != null and (self.element_type != null or self.numeric_modifier != null)) return error.InvalidSqlBackendResponse;
        if (self.temporal_kind != null and (self.type != .datetime or self.element_type != null or self.numeric_modifier != null)) return error.InvalidSqlBackendResponse;
        const Kind = @import("../common/sql_builtin_type.zig").Type;
        const identity: ?Kind = self.element_type orelse switch (self.type) {
            .void => return error.SqlInvalidTableDefinition,
            .integer => Kind.int64,
            .number => Kind.float64,
            .string => Kind.text,
            .uuid => Kind.uuid,
            .boolean => Kind.boolean,
            .json => Kind.jsonb,
            .datetime, .numrange, .daterange, .tsrange, .tstzrange, .bytea => null,
            .array => return error.InvalidSqlBackendResponse,
            .enumeration => null,
        };
        if (self.numeric_modifier) |modifier| {
            if (identity != .numeric or (self.type != .number and self.type != .array)) return error.InvalidSqlBackendResponse;
            try modifier.validate();
        }
        // This descriptor contains only enum tags and bounded numeric modifiers.
        // Hash its historical JSON bytes without allocating per dependency.
        var storage: [512]u8 = undefined;
        var writer: std.Io.Writer = .fixed(&storage);
        std.json.Stringify.value(.{ .kind = self.type, .identity = identity, .numeric_modifier = self.numeric_modifier }, .{}, &writer) catch return error.InvalidSqlBackendResponse;
        const bytes = writer.buffered();
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly:sql-column-domain:v1\x00");
        hash.update(bytes);
        // Preserve existing scalar signatures and the implicit timestamptz
        // domain. Other temporal kinds cannot share that identity: replacement
        // and nested-view dependencies must fail closed on a type change.
        if (self.type == .datetime) if (self.temporal_kind) |kind| if (kind != .timestamp_tz) {
            hash.update("\x00temporal-kind\x00");
            hash.update(&.{@backingInt(kind)});
        };
        if (self.enum_view) |view| {
            hash.update("\x00enum-domain\x00");
            var id: [8]u8 = undefined;
            std.mem.writeInt(u64, &id, view.record.identity.id, .little);
            hash.update(&id);
            hash.update(&view.record.identity.origin_id);
        }
        if (self.domain_view) |view| {
            const domain = view.identity orelse return error.InvalidSqlBackendResponse;
            hash.update("\x00named-domain\x00");
            var id: [8]u8 = undefined;
            std.mem.writeInt(u64, &id, domain.id, .little);
            hash.update(&id);
            hash.update(&domain.origin_id);
        }
        if (self.read_type_guard) hash.update("\x00demanded-document-type-guard\x00");
        return hash.finalResult();
    }
};

/// Owned declared columns for a pinned native schema. Preparation deduplicates
/// by type ID; row loops borrow the compiled directory without catalog access.
/// All allocations belong to the caller's region.
pub fn relationalColumnsLeaky(a: std.mem.Allocator, schema: anytype) ![]Column {
    const columns = try a.alloc(Column, schema.relational_columns.len);
    var views: std.AutoHashMapUnmanaged(u64, *const enum_values.View) = .empty;
    var domains: ?*domain_values.Registry = null;
    for (schema.named_types) |record| if (record.definition == .domain) {
        const registry = try a.create(domain_values.Registry);
        registry.* = try domain_values.Registry.init(a, schema.named_types);
        domains = registry;
        break;
    };
    for (schema.relational_columns, columns, 0..) |column, *out, ordinal| {
        if (domains) |registry| if (column.named_type_id) |id| {
            const entry = registry.byId(id) orelse return error.InvalidSchema;
            out.* = if (entry.executable.? == .domain) try Column.fromRelationalDomain(column, &entry.executable.?.domain) else try Column.fromRelational(column, &entry.executable.?.enumeration);
            out.storage_ordinal = @intCast(ordinal);
            out.name = try a.dupe(u8, column.name);
            out.path = try a.dupe(u8, column.path);
            continue;
        };
        const view = if (column.column_type == .enumeration) resolve: {
            const id = column.named_type_id orelse return error.InvalidSchema;
            if (views.get(id)) |existing| break :resolve existing;
            const record = @import("../storage/schema.zig").namedType(schema, id) orelse return error.InvalidSchema;
            const prepared = try a.create(enum_values.View);
            prepared.* = try enum_values.View.init(a, try record.cloneOwned(a));
            try views.put(a, id, prepared);
            break :resolve prepared;
        } else null;
        out.* = try Column.fromRelational(column, view);
        out.storage_ordinal = @intCast(ordinal);
        out.name = try a.dupe(u8, column.name);
        out.path = try a.dupe(u8, column.path);
    }
    return columns;
}

test "SQL column identity signatures normalize defaults and retain exact builtin array and numeric domains" {
    const a = std.testing.allocator;
    const base: Column = .{ .name = "a", .path = "a", .type = .integer };
    var renamed = base;
    renamed.name = "renamed";
    renamed.path = "physical";
    renamed.nullable = false;
    renamed.defaulted = true;
    renamed.clock_defaulted = true;
    renamed.element_type = .int64;
    const signature = try base.identitySignature(a);
    try std.testing.expectEqual(signature, try renamed.identitySignature(a));
    renamed.element_type = .int32;
    try std.testing.expect(!std.mem.eql(u8, &signature, &try renamed.identitySignature(a)));
    const text_array: Column = .{ .name = "a", .path = "a", .type = .array, .element_type = .text };
    var json_array = text_array;
    json_array.element_type = .jsonb;
    try std.testing.expect(!std.mem.eql(u8, &try text_array.identitySignature(a), &try json_array.identitySignature(a)));
    const numeric: Column = .{ .name = "a", .path = "a", .type = .number, .element_type = .numeric, .numeric_modifier = .{ .precision = 20, .scale = 4 } };
    var wide = numeric;
    wide.numeric_modifier = .{ .precision = 22, .scale = 4 };
    try std.testing.expect(!std.mem.eql(u8, &try numeric.identitySignature(a), &try wide.identitySignature(a)));
}

pub fn hasColumnDefault(schema: anytype, name: []const u8) bool {
    const entries = schema.column_defaults orelse return false;
    if (entries.value != .array) return false;
    for (entries.value.array.items) |entry| {
        if (entry != .object) continue;
        const column = entry.object.get("column") orelse continue;
        if (column == .string and std.mem.eql(u8, column.string, name)) return true;
    }
    return false;
}

/// Derived once with the immutable column layout, never by parsing on writes.
/// Native declaration admission owns validation of operators and tree bounds.
pub fn columnDefaultUsesClock(schema: anytype, name: []const u8) bool {
    const entries = schema.column_defaults orelse return false;
    if (entries.value != .array) return false;
    for (entries.value.array.items) |entry| {
        if (entry != .object) continue;
        const column = entry.object.get("column") orelse continue;
        if (column != .string or !std.mem.eql(u8, column.string, name)) continue;
        return defaultExpressionUsesClock(entry.object.get("expression") orelse return false, 0);
    }
    return false;
}

fn defaultExpressionUsesClock(expression: std.json.Value, depth: usize) bool {
    // Conservatively retain preparation on a shape outside native admission.
    if (depth >= 16) return true;
    if (expression != .object) return false;
    if (expression.object.get("op")) |op| if (op == .string) {
        if (std.mem.eql(u8, op.string, "transaction_timestamp")) return true;
        if (std.mem.eql(u8, op.string, "literal")) return false;
    };
    if (expression.object.get("args")) |args| if (args == .array) {
        for (args.array.items) |arg| if (defaultExpressionUsesClock(arg, depth + 1)) return true;
    };
    return false;
}

pub const Index = struct {
    name: []const u8,
    /// Only direct ordered-tuple keys are exposed to SQL access planning.
    /// Expression and partial indexes require a separate implication proof.
    columns: []const []const u8,
};

/// Immutable declared access shapes, not proof of readiness or membership.
/// Keep these separate from `Index`: existing direct-total probe consumers
/// must not accidentally treat a partial or expression index as total.
pub const IndexDefinition = struct {
    const native = @import("../storage/relational_index.zig");
    pub const KeyIdentity = native.ExpressionKeyIdentity;
    pub const Key = struct {
        column: []const u8,
        expression: ?std.json.Value,
        result_type: ?@import("../storage/schema.zig").RelationalColumnType,
        collation: ?[]const u8,
        direction: native.RelationalIndexKeyDirection,
        nulls: native.RelationalIndexKeyNulls,
        identity: ?KeyIdentity = null,

        pub fn bindIdentity(self: Key, temporary: std.mem.Allocator, table: @import("../storage/schema.zig").TableSchema) !KeyIdentity {
            var column: std.json.ObjectMap = .empty;
            defer column.deinit(temporary);
            const expression = self.expression orelse blk: {
                try column.put(temporary, "op", .{ .string = "column" });
                try column.put(temporary, "column", .{ .string = self.column });
                break :blk std.json.Value{ .object = column };
            };
            const expected = self.result_type orelse for (table.relational_columns) |item| {
                if (std.mem.eql(u8, item.name, self.column)) break item.column_type;
            } else return error.RelationalIndexColumnNotFound;
            var plan = try @import("../schema/relational_expression.zig").Plan.init(temporary, table, expression, expected);
            defer plan.deinit();
            return .{ .fingerprint = plan.fingerprint, .kind = plan.result_kind, .builtin = plan.result_sql_type };
        }

        /// Equality shape only, not readiness, membership or a range proof.
        /// Collation is part of the comparison domain; direction/NULL ordering
        /// remain tuple-encoding properties owned by the selected index.
        pub fn matchesEquality(self: Key, query: KeyIdentity, collation: ?[]const u8) !bool {
            const stored = self.identity orelse return false;
            if (stored.kind != query.kind or stored.builtin != query.builtin or !std.mem.eql(u8, &stored.fingerprint, &query.fingerprint)) return false;
            const expressions = @import("../schema/relational_expression.zig");
            const stored_fold = if (self.collation) |name| try expressions.foldAsciiCollation(stored.kind, name) else false;
            const query_fold = if (collation) |name| try expressions.foldAsciiCollation(query.kind, name) else false;
            return stored_fold == query_fold;
        }
    };
    pub const Predicate = struct {
        constant: ?bool,
        column: []const u8,
        op: native.UniquePredicateOp,
        value: ?std.json.Value,
        collation: ?[]const u8,
    };
    name: []const u8,
    keys: []const Key,
    include_columns: []const []const u8,
    where: []const Predicate,

    fn copyOptional(a: std.mem.Allocator, value: ?[]const u8) !?[]const u8 {
        return if (value) |bytes| try a.dupe(u8, bytes) else null;
    }

    /// Both embedded and server resolvers consume the same validated schema
    /// vocabulary. Temporary wire conversion never escapes into a binding.
    pub fn deriveLeaky(a: std.mem.Allocator, temporary: std.mem.Allocator, parsed: anytype, table: @import("../storage/schema.zig").TableSchema) ![]const IndexDefinition {
        const declared = (try parsed.relationalIndexDefinitions(temporary)) orelse return &.{};
        const output = try a.alloc(IndexDefinition, declared.len);
        for (declared, output) |definition, *out| {
            out.* = try fromNativeLeaky(a, definition);
            for (@constCast(out.keys)) |*key| key.identity = try key.bindIdentity(temporary, table);
        }
        return output;
    }

    /// All allocations, including partial failure, belong to the caller's
    /// preparation region. Decode only on schema derivation, never cache hits.
    pub fn fromNativeLeaky(a: std.mem.Allocator, definition: native.RelationalIndexDefinition) !IndexDefinition {
        // This view describes the schema's ordered tuple declarations only.
        // Other access methods and legacy expression channels need their own
        // binding contracts rather than an incomplete tuple approximation.
        if (definition.access_method != .ordered_tuple or definition.expressions.len != 0 or definition.where_expressions.len != 0 or
            definition.keys.len == 0 or definition.keys.len > 32 or definition.where.len > 256 or definition.include_columns.len > 256)
            return error.InvalidSqlBackendResponse;
        const keys = try a.alloc(Key, definition.keys.len);
        for (definition.keys, keys) |source, *key| {
            if ((source.expression_json != null) != (source.result_type != null) or
                (source.expression_json != null) == (source.column.len != 0)) return error.InvalidSqlBackendResponse;
            key.* = .{
                .column = try a.dupe(u8, source.column),
                .expression = if (source.expression_json) |bytes| try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .parse_numbers = false, .allocate = .alloc_always }) else null,
                .result_type = source.result_type,
                .collation = try copyOptional(a, source.collation),
                .direction = source.direction,
                .nulls = source.nulls,
            };
        }
        const predicates = try a.alloc(Predicate, definition.where.len);
        for (definition.where, predicates) |source, *predicate| {
            if (source.constant != null) {
                if (source.field.len != 0 or source.op != .eq or source.value_json != null or source.collation != null)
                    return error.InvalidSqlBackendResponse;
            } else if (source.field.len == 0) return error.InvalidSqlBackendResponse;
            predicate.* = .{
                .constant = source.constant,
                .column = try a.dupe(u8, source.field),
                .op = source.op,
                .value = if (source.value_json) |bytes| try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .parse_numbers = false, .allocate = .alloc_always }) else null,
                .collation = try copyOptional(a, source.collation),
            };
        }
        return .{ .name = try a.dupe(u8, definition.name), .keys = keys, .include_columns = try copyNames(a, definition.include_columns), .where = predicates };
    }

    fn copyNames(a: std.mem.Allocator, input: []const []const u8) ![]const []const u8 {
        const output = try a.alloc([]const u8, input.len);
        for (input, output) |name, *copy| copy.* = try a.dupe(u8, name);
        return output;
    }

    /// Request ownership survives cache eviction. Clone the compact trees
    /// directly, preserving exact literal tokens without stringify/reparse.
    pub fn cloneLeaky(self: IndexDefinition, a: std.mem.Allocator) !IndexDefinition {
        const keys = try a.alloc(Key, self.keys.len);
        for (self.keys, keys) |source, *key| {
            key.* = source;
            key.column = try a.dupe(u8, source.column);
            key.collation = try copyOptional(a, source.collation);
            key.expression = if (source.expression) |value| try @import("../storage/typed_json.zig").clone(a, value) else null;
        }
        const predicates = try a.alloc(Predicate, self.where.len);
        for (self.where, predicates) |source, *predicate| {
            predicate.* = source;
            predicate.column = try a.dupe(u8, source.column);
            predicate.collation = try copyOptional(a, source.collation);
            predicate.value = if (source.value) |value| try @import("../storage/typed_json.zig").clone(a, value) else null;
        }
        return .{ .name = try a.dupe(u8, self.name), .keys = keys, .include_columns = try copyNames(a, self.include_columns), .where = predicates };
    }
};

test "SQL index descriptors reject incomplete native access shapes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const native = @import("../storage/relational_index.zig");
    const valid: native.RelationalIndexDefinition = .{ .name = "key", .owner_kind = .table, .owner_name = native.relational_table_index_owner_name, .access_method = .ordered_tuple, .keys = &.{.{ .column = "id" }} };
    _ = try IndexDefinition.fromNativeLeaky(a, valid);
    for ([_][]const native.RelationalIndexKey{
        &.{},
        &.{.{}},
        &.{.{ .column = "id", .expression_json = "{}", .result_type = .integer }},
        &.{.{ .expression_json = "{}" }},
        &.{.{ .column = "id", .result_type = .integer }},
    }) |keys| {
        var malformed = valid;
        malformed.keys = keys;
        try std.testing.expectError(error.InvalidSqlBackendResponse, IndexDefinition.fromNativeLeaky(a, malformed));
    }
    for ([_]native.UniquePredicate{
        .{},
        .{ .constant = true, .field = "id" },
        .{ .constant = false, .op = .ne },
        .{ .constant = true, .value_json = "null" },
        .{ .constant = true, .collation = "binary" },
    }) |predicate| {
        var malformed = valid;
        malformed.where = &.{predicate};
        try std.testing.expectError(error.InvalidSqlBackendResponse, IndexDefinition.fromNativeLeaky(a, malformed));
    }
    var other_method = valid;
    other_method.access_method = .scalar_column;
    try std.testing.expectError(error.InvalidSqlBackendResponse, IndexDefinition.fromNativeLeaky(a, other_method));
}

/// Pinned declarative constraints, not similarly named access indexes. Native
/// execution independently rebinds the name to its guarded durable generation.
pub const Constraint = struct {
    name: []const u8,
    kind: enum { unique, check, foreign_key },
    deferrable: bool = false,
    /// Temporal uniqueness is an exclusion arbiter, not a DO UPDATE key.
    without_overlaps: bool = false,

    fn namedConstraint(definition: anytype) bool {
        if (comptime @hasField(@TypeOf(definition), "origin")) return (definition.origin orelse .constraint) != .index;
        return true;
    }

    pub fn derive(alloc: std.mem.Allocator, schema: anytype) ![]const Constraint {
        var count: usize = 0;
        inline for (.{ "unique_constraints", "checks", "foreign_keys" }) |field| {
            if (@field(schema, field)) |values| for (values.value) |definition| {
                if (namedConstraint(definition)) count = try std.math.add(usize, count, 1);
            };
        }
        const output = try alloc.alloc(Constraint, count);
        errdefer alloc.free(output);
        var initialized: usize = 0;
        errdefer for (output[0..initialized]) |value| alloc.free(value.name);
        inline for (.{ "unique_constraints", "checks", "foreign_keys" }, .{ .unique, .check, .foreign_key }) |field, kind| {
            if (@field(schema, field)) |values| for (values.value) |definition| {
                // Native uniqueness ownership and SQL constraint identity are
                // distinct. Classify once in this immutable schema view, not
                // by scanning access indexes or mutable labels per request.
                if (!namedConstraint(definition)) continue;
                output[initialized] = .{ .name = try alloc.dupe(u8, definition.name), .kind = kind, .deferrable = if (@hasField(@TypeOf(definition), "deferrable")) definition.deferrable orelse false else false, .without_overlaps = if (@hasField(@TypeOf(definition), "without_overlaps_column")) definition.without_overlaps_column != null else false };
                initialized += 1;
            };
        }
        return output;
    }
};

pub const Table = struct {
    pub fn effectiveLogicalRelationId(self: @This()) u64 {
        return self.logical_relation_id orelse self.id;
    }
    pub const ExternalIndexes = struct {
        /// Fresh query-definition metadata, allocated for this execution. A
        /// schema/prepared-plan cache must never retain a publication pointer.
        catalog_json: []const u8,
        object_generation: u64 = 0,
        indexes_json: []const u8,
        schema_json: []const u8 = "",
        desired: [32]u8,
    };
    pub const Scope = struct {
        database: []const u8,
        namespace: []const u8,
        name: []const u8,
        revision: u64,

        /// SQL identifiers are separated by NUL. A dot inside a quoted
        /// identifier is part of its name.
        pub fn parseQualifier(qualifier: []const u8) ?ast.Name {
            var parts = std.mem.splitScalar(u8, qualifier, 0);
            const first = parts.next().?;
            if (first.len == 0) return null;
            const second = parts.next() orelse return .{ .table = first };
            if (second.len == 0) return null;
            const third = parts.next() orelse return .{ .namespace = first, .table = second };
            if (third.len == 0 or parts.next() != null) return null;
            return .{ .database = first, .namespace = second, .table = third };
        }

        pub fn matchesQualifier(self: Scope, qualifier: []const u8) bool {
            const requested = parseQualifier(qualifier) orelse return false;
            if (requested.database) |db| if (!std.mem.eql(u8, db, self.database)) return false;
            if (requested.namespace) |ns| if (!std.mem.eql(u8, ns, self.namespace)) return false;
            return std.mem.eql(u8, requested.table, self.name);
        }
    };
    /// SQL identity is independent of the opaque physical generation id.
    /// Runtime-only identity for an unpublished relation in a SQL transaction.
    managed_relational: ?@import("../system_catalog/domain.zig").ManagedRelationalVersion = null,
    /// The managed owner checked implicit NATURAL keys against the full peer schema.
    managed_natural_peer_id: ?u64 = null,
    /// Physical salt and tag bytes per opened cell. Structural metadata
    /// supplied by the owner, independent of keys and logical read identity.
    managed_frame_bytes: u16 = 0,
    /// The distributed managed reader admits equality joins. In-memory
    /// and other backends may also implement residual-only joins.
    requires_join_equality: bool = false,
    managed_private_projections: []const []const u8 = &.{},
    managed_private_columns: []const []const u8 = &.{},
    /// A single managed column may be encoded directly, while a named
    /// policy uses a field bundle even at width one.
    managed_raw_value: bool = false,
    /// Discovery exposes a complete typed schema to lexical binding only.
    /// Both transient masks are indexed by policy ordinal and cleared when
    /// the owner accepts this alias's exact private projection.
    managed_read_pending: bool = false,
    managed_read_grants: u64 = 0,
    managed_read_selection: ?u64 = null,
    private_generation: ?struct { transaction: [16]u8, nonce: [16]u8 } = null,
    required_indexes: []const @import("../common/sql_view_index_requirement.zig").Requirement = &.{},
    logical_relation_id: ?u64 = null,
    /// Immutable schema declaration; enables complete OLD images during writes.
    has_triggers: bool = false,
    is_partition_parent: bool = false,
    partition_family: ?*const PartitionFamily = null,
    partition_parent: ?*const Table = null,
    partition_guard: ?*const @import("../system_catalog/domain.zig").RelationMutationGuard = null,
    partition_route: ?@import("../system_catalog/table_partitions.zig").Route = null,
    /// Fresh source-cut evidence; unknown is not proof of FK absence.
    incoming_foreign_keys: ?@import("../system_catalog/domain.zig").QualifiedIncomingForeignKeys = null,
    has_incoming_foreign_keys: bool = false,
    trigger_functions_active: bool = false,
    publication_capture: bool = false,
    /// Read-only physical generation reached through a stable catalog view.
    materialized_view_id: ?u64 = null,
    /// Captured catalog lifetime; never substituted from a schema cache.
    sql_persistence: ?@import("../common/relation_persistence.zig").Descriptor = null,
    schema_json: []const u8 = "",
    graph: ?*const @import("graph_relation.zig").Binding = null,
    id: u64,
    physical_name: []const u8,
    schema_version: u32,
    column_lineage: ?u32 = null,
    storage_mode: enum { relational, document } = .relational,
    /// Relational legacy TTL/version source only. Document revisions are
    /// allocated under the durable apply fence independently of TTL and HLC.
    version_field: ?[]const u8 = null,
    /// External bindings are read-only and pinned by the serving cursor.
    external_base_source: ?@import("../serverless/external_source/schema_binding.zig").OwnedExternalTableBinding = null,
    external_indexes: ?ExternalIndexes = null,
    /// Execution-owned catalog cut for resolving explicit index aliases.
    /// Never retain this in a schema or prepared-plan cache.
    index_catalog_json: []const u8 = "{}",
    columns: []const Column,
    /// Optional directory retained by the same immutable owner as columns.
    column_index: ?*const std.StringHashMapUnmanaged(usize) = null,
    indexes: []const Index = &.{},
    index_definitions: []const IndexDefinition = &.{},
    constraints: []const Constraint = &.{},
    /// Request-owned logical authority. Never use a mutable adapter's last
    /// resolved name to validate an earlier table in a join or subquery.
    scope: ?Scope = null,
    row_policy_purpose: @import("../usermgr/row_policy_authority.zig").Purpose = .ordinary,
    sql_select_required: bool = false,
    /// Request-owned effective rights; never stored in schema or plan caches.
    sql_access: ?@import("../system_catalog/privileges.zig").Access = null,
    sql_native_rights: u16 = 0,
    sql_required_privileges: u16 = 0,
    /// Stored SQL keeps creation-time lexical names independently of the
    /// current logical scope used for catalog and authorization checks.
    binding_scope: ?Scope = null,
    /// Request-owned read authority. Never serialized, cached in a plan, or
    /// inferred from a SQL identifier; native owners receive signed proofs.
    read_authority: ?*const anyopaque = null,
    /// Definition-only logical shapes can suppress physical row-envelope
    /// columns. Executable stored views use ReadRelation, never table routing.
    virtual_columns_override: ?[]const Column = null,

    /// Hidden SQL columns owned by the row envelope, not the user schema.
    /// Binders enumerate these explicitly so SELECT * keeps its stored shape.
    const identity_virtual_columns = [_]Column{.{ .name = "_id", .path = "_id", .type = .string, .nullable = false }};
    const document_virtual_columns = identity_virtual_columns ++ [_]Column{
        .{ .name = "_doc", .path = "_doc", .type = .json, .element_type = .jsonb, .nullable = false },
        .{ .name = "_version", .path = "_version", .type = .integer, .element_type = .int64, .nullable = false, .generated = true },
    };

    pub fn virtualColumns(self: Table) []const Column {
        if (self.virtual_columns_override) |columns| return columns;
        return if (self.storage_mode == .document) &document_virtual_columns else &identity_virtual_columns;
    }

    /// A virtual JSONB value, never a stored property or a SELECT * column.
    pub fn isDocumentRoot(self: Table, name: []const u8) bool {
        if (self.storage_mode != .document) return false;
        if (std.mem.eql(u8, name, "_doc")) return true;
        if (!std.mem.endsWith(u8, name, "\x00_doc")) return false;
        const resolved = self.column(name) catch return false;
        return std.mem.eql(u8, resolved.name, "_doc");
    }

    pub fn isDocumentVersion(self: Table, name: []const u8) bool {
        if (self.storage_mode != .document) return false;
        const resolved = self.column(name) catch return false;
        return std.mem.eql(u8, resolved.name, "_version");
    }

    pub fn preparedVersion(self: Table, row: std.json.Value, fallback: u64) !u64 {
        if (self.storage_mode == .document) return error.UnsupportedSqlExecution;
        if (self.version_field) |field| if (row == .object) {
            if (row.object.get(field)) |value| if (value != .null)
                return std.math.cast(u64, try @import("../schema/table_schema_impl.zig").parseTtlTimestampNs(value)) orelse error.InvalidTimestamp;
        };
        return fallback;
    }

    /// Inserts may supply the physical key; updates cannot move an engine
    /// envelope or assign its observed version. All mutation planners share
    /// this binding check before capturing source rows or proposing writes.
    pub fn updateTarget(self: Table, name: []const u8) !Column {
        const selected = try self.assignmentColumn(name);
        if (std.mem.eql(u8, selected.name, "_id") or self.isDocumentVersion(selected.name)) return error.SqlSystemColumnWrite;
        return selected;
    }

    /// Assignment dots denote composite-field indirection, never relation
    /// qualifiers. JSON and SQL arrays are not composite types. A quoted
    /// identifier containing a literal dot remains one ordinary column name.
    /// No allocation or source-row access belongs at this binding boundary.
    pub fn assignmentColumn(self: Table, name: []const u8) !Column {
        if (std.mem.indexOfScalar(u8, name, 0)) |separator| {
            _ = try self.column(name[0..separator]);
            return error.SqlAssignmentTypeMismatch;
        }
        return self.column(name);
    }

    pub fn validateInsertTargets(self: Table, names: []const []const u8) !void {
        // Plain targets are resolved by the existing binding pass. Avoid a
        // duplicate schema lookup on the ordinary INSERT fast path.
        for (names) |name| if (std.mem.indexOfScalar(u8, name, 0) != null) {
            _ = try self.assignmentColumn(name);
        };
    }

    pub fn validateDocumentWriteColumns(self: Table, names: []const []const u8) !void {
        var root = false;
        var fields = false;
        for (names) |name| {
            root = root or self.isDocumentRoot(name);
            fields = fields or (!self.isDocumentRoot(name) and !std.mem.eql(u8, name, "_id"));
        }
        if (root and fields) return error.UnsupportedSqlShape;
        if (self.storage_mode != .document) return;
        for (names, 0..) |name, position| {
            if (self.isDocumentRoot(name) or self.isDocumentVersion(name) or std.mem.eql(u8, name, "_id")) continue;
            const selected_column = try self.column(name);
            const fallback = [_][]const u8{selected_column.path};
            const path = if (selected_column.document_path.len != 0) selected_column.document_path else &fallback;
            for (names[0..position]) |previous| {
                if (self.isDocumentRoot(previous) or self.isDocumentVersion(previous) or std.mem.eql(u8, previous, "_id")) continue;
                const other = try self.column(previous);
                const previous_fallback = [_][]const u8{other.path};
                const other_path = if (other.document_path.len != 0) other.document_path else &previous_fallback;
                if (selected_column.document_path.len == 0 and other.document_path.len == 0) continue;
                var overlaps = true;
                for (path[0..@min(path.len, other_path.len)], other_path[0..@min(path.len, other_path.len)]) |left, right| overlaps = overlaps and std.mem.eql(u8, left, right);
                if (overlaps) return error.UnsupportedSqlShape;
            }
        }
    }

    /// Explicit JSON null members in a whole-document value are JSON datums,
    /// not SQL NULL property assignments. Names borrow the pinned schema;
    /// only the compact provenance slice belongs to the preparation arena.
    pub fn documentRootNulls(self: Table, alloc: std.mem.Allocator, root: std.json.Value) ![]const []const u8 {
        if (self.storage_mode != .document or root != .object) return error.InvalidSqlBackendResponse;
        var names: std.ArrayList([]const u8) = .empty;
        errdefer names.deinit(alloc);
        for (self.columns) |field| if (field.type == .json) {
            if (root.object.get(field.path)) |value| if (value == .null) try names.append(alloc, field.path);
        };
        return names.toOwnedSlice(alloc);
    }

    pub fn requireManagedAdmission(self: *const Table) !void {
        if (self.managed_read_pending or self.managed_read_selection != null or self.managed_read_grants != 0)
            return error.Forbidden;
    }

    /// Resolve by the physical path. SQL aliases and column order can
    /// differ from the authenticated policy's ordinal order.
    pub fn managedReadBit(self: *const Table, field: Column) !u64 {
        for (self.managed_private_columns, 0..) |path, i| {
            if (!std.mem.eql(u8, path, field.path)) continue;
            if (i >= @bitSizeOf(u64)) return error.InvalidSqlBackendResponse;
            return @as(u64, 1) << @intCast(i);
        }
        return error.InvalidSqlBackendResponse;
    }

    /// Validate the whole policy layout before picking any grants. A
    /// missing field could otherwise change a NATURAL join's equality set.
    pub fn selectManagedRead(self: *Table, names: *const std.StringHashMapUnmanaged(void)) !void {
        if (!self.managed_read_pending) return;
        const maximum = @import("../storage/lite/protected_table_definition.zig").max_protected_fields;
        comptime std.debug.assert(maximum <= @bitSizeOf(u64));
        const paths = self.managed_private_columns;
        if (self.managed_relational == null or paths.len == 0 or (self.managed_raw_value and paths.len != 1) or paths.len > maximum or paths.len > self.columns.len or
            self.managed_private_projections.len != 0) return error.InvalidSqlBackendResponse;
        for (paths, 0..) |path, i| {
            if (path.len == 0) return error.InvalidSqlBackendResponse;
            for (paths[0..i]) |earlier| if (std.mem.eql(u8, path, earlier)) return error.InvalidSqlBackendResponse;
        }
        var present: u64 = 0;
        var selected: u64 = 0;
        for (self.columns) |field| {
            if (!self.isManagedPrivateColumn(field)) continue;
            const bit = try self.managedReadBit(field);
            if (present & bit != 0) return error.InvalidSqlBackendResponse;
            present |= bit;
            if (names.contains(field.name)) selected |= bit;
        }
        if (@popCount(present) != paths.len or self.managed_read_grants & ~present != 0)
            return error.InvalidSqlBackendResponse;
        // Check every alias during proposal, before the first prepared
        // binding is recorded. Admission checks again after frame merging.
        if (selected & ~self.managed_read_grants != 0) return error.Forbidden;
        self.managed_read_selection = selected;
    }

    /// Managed filters sent to storage run on the public row. Check both
    /// the physical field and SQL name before exporting a predicate. The
    /// full policy can outlive an alias's narrowed projection.
    pub fn isManagedPrivateColumn(self: Table, field: Column) bool {
        // Managed blobs are protected even on an owner without a name
        // list. Some execution-only sources supply the projection list
        // without a persistent managed table descriptor.
        if (self.managed_relational != null and field.type == .bytea) return true;
        for ([_][]const []const u8{ self.managed_private_columns, self.managed_private_projections }) |names| {
            for (names) |name| {
                if (std.mem.eql(u8, field.path, name) or std.mem.eql(u8, field.name, name)) return true;
            }
        }
        return false;
    }

    pub fn column(self: Table, name: []const u8) !Column {
        for (self.virtualColumns()) |value| if (std.mem.eql(u8, value.name, name)) return value;
        if (self.column_index) |index| {
            if (index.get(name)) |ordinal| {
                if (ordinal >= self.columns.len) return error.InvalidSqlBackendResponse;
                return self.columns[ordinal];
            }
        } else for (self.columns) |value| if (std.mem.eql(u8, value.name, name)) return value;
        // Point predicate planning must use the same pinned logical authority
        // as relation binding; never strip a namespace before validating it.
        const separator = std.mem.lastIndexOfScalar(u8, name, 0) orelse return error.UndefinedColumn;
        const scope = self.scope orelse return error.UndefinedColumn;
        if (!scope.matchesQualifier(name[0..separator])) return error.UndefinedColumn;
        const column_name = name[separator + 1 ..];
        for (self.virtualColumns()) |value| if (std.mem.eql(u8, value.name, column_name)) return value;
        if (self.column_index) |index| {
            if (index.get(column_name)) |ordinal| {
                if (ordinal >= self.columns.len) return error.InvalidSqlBackendResponse;
                return self.columns[ordinal];
            }
        } else for (self.columns) |value| if (std.mem.eql(u8, value.name, column_name)) return value;
        return error.UndefinedColumn;
    }

    /// Compiler-only typed input view. It grants no native capability or
    /// storage authority and must never be published as a storage schema.
    /// Identity is compared only within this already-authorized pinned table.
    /// The region owns the column vector; names/paths borrow that pinned table.
    pub fn expressionSchemaLeaky(self: Table, a: std.mem.Allocator) !@import("../storage/schema.zig").TableSchema {
        if (self.storage_mode != .relational) return error.UnsupportedSqlShape;
        const native_schema = @import("../storage/schema.zig");
        const columns = try a.alloc(native_schema.RelationalColumn, self.columns.len);
        for (self.columns, columns) |column_, *out| out.* = .{
            .name = column_.name,
            .path = column_.path,
            .column_type = switch (column_.type) {
                .void => return error.SqlInvalidTableDefinition,
                .enumeration => return error.UnsupportedSqlShape,
                .bytea => .blob,
                .string, .uuid => .string,
                .integer => .integer,
                .number => if (column_.element_type == .numeric) .numeric else .number,
                .array => .sql_array,
                .numrange => .numrange,
                .daterange => .daterange,
                .tsrange => .tsrange,
                .tstzrange => .tstzrange,
                .boolean => .boolean,
                .datetime => .datetime,
                .json => .json,
            },
            .required = !column_.nullable,
            .allows_null = column_.nullable,
            .sql_element_type = column_.element_type,
            .numeric_modifier = column_.numeric_modifier,
        };
        return .{ .storage_mode = .relational, .version = self.schema_version, .relational_columns = columns, .requires_json_expressions = true };
    }

    pub fn columnAliases(self: Table, alloc: std.mem.Allocator, name: []const u8) ![]const []const u8 {
        const scope = self.scope orelse return &.{};
        const aliases = try alloc.alloc([]const u8, 3);
        aliases[0] = try std.fmt.allocPrint(alloc, "{s}\x00{s}", .{ scope.name, name });
        aliases[1] = try std.fmt.allocPrint(alloc, "{s}\x00{s}\x00{s}", .{ scope.namespace, scope.name, name });
        aliases[2] = try std.fmt.allocPrint(alloc, "{s}\x00{s}\x00{s}\x00{s}", .{ scope.database, scope.namespace, scope.name, name });
        return aliases;
    }
};

pub const Action = enum { read, write, read_write, admin };
pub const Condition = struct {
    pub const Op = enum { eq, neq, lt, lte, gt, gte, is_null, is_not_null };
    /// Native relational three-valued comparison; only TRUE rows match.
    /// Equality with NULL is UNKNOWN, distinct from the explicit null tests.
    column: []const u8,
    op: Op,
    value: std.json.Value = .null,
    /// Exact statement-owned operand. `value` is its lossless compatibility
    /// encoding for tuple bounds; typed consumers must retain this identity.
    operand: ?@import("scalar.zig").Datum = null,
    pub fn datum(self: Condition) @import("scalar.zig").Datum {
        return self.operand orelse @import("scalar.zig").Datum.fromJson(self.value);
    }
};
test "SQL document root virtual columns preserve narrow storage projections and authority" {
    const table: Table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = &.{.{ .name = "title", .path = "title", .type = .string }}, .scope = .{ .database = "default", .namespace = "public", .name = "docs", .revision = 1 } };
    const root = try table.column("_doc");
    try std.testing.expectEqual(ast.ColumnType.json, root.type);
    try std.testing.expectEqual(@import("array/value.zig").ElementType.jsonb, root.element_type.?);
    try std.testing.expect(table.isDocumentRoot("public\x00docs\x00_doc"));
    try std.testing.expect(!table.isDocumentRoot("other\x00docs\x00_doc"));
    try std.testing.expectError(error.UndefinedColumn, table.column("other\x00docs\x00_doc"));
    try std.testing.expectEqual(@as(usize, 1), table.columns.len);
    var empty: std.heap.FixedBufferAllocator = .init(&.{});
    const narrow: Scan = .{ .fields = &.{"title"}, .limit = 1 };
    try std.testing.expect((try narrow.physicalFields(empty.allocator(), table)).ptr == narrow.fields.ptr);
    try std.testing.expect(!narrow.needsDocument(table));
    const whole: Scan = .{ .fields = &.{ "_doc", "title" }, .limit = 1 };
    const fields = try whole.physicalFields(std.testing.allocator, table);
    defer std.testing.allocator.free(fields);
    try std.testing.expectEqual(@as(usize, 1), fields.len);
    try std.testing.expectEqualStrings("title", fields[0]);
    try std.testing.expect(whole.needsDocument(table));
    var relational = table;
    relational.storage_mode = .relational;
    relational.columns = &.{.{ .name = "_doc", .path = "_doc", .type = .string }};
    try std.testing.expectEqual(ast.ColumnType.string, (try relational.column("_doc")).type);
    try std.testing.expect(!whole.needsDocument(relational));
    try std.testing.expect((try whole.physicalFields(empty.allocator(), relational)).ptr == whole.fields.ptr);
    const invalid: Row = .{ .id = "bad", .version = 1, .value = .null, .document = .null };
    try std.testing.expectError(error.InvalidSqlBackendResponse, invalid.cell("_doc"));
    try std.testing.expectError(error.InvalidSqlBackendResponse, invalid.hasField("_doc"));
}

test "SQL document root null provenance marks only explicit declared JSON members" {
    const alloc = std.testing.allocator;
    var root = try std.json.parseFromSlice(std.json.Value, alloc, "{\"metadata\":null,\"title\":null,\"unknown\":null}", .{});
    defer root.deinit();
    const table: Table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = &.{
        .{ .name = "metadata", .path = "metadata", .type = .json },
        .{ .name = "missing", .path = "missing", .type = .json },
        .{ .name = "title", .path = "title", .type = .string },
    } };
    const fields = try table.documentRootNulls(alloc, root.value);
    defer alloc.free(fields);
    try std.testing.expectEqual(@as(usize, 1), fields.len);
    try std.testing.expectEqualStrings("metadata", fields[0]);
    const Faults = struct {
        fn run(a: std.mem.Allocator, definition: Table, value: std.json.Value) !void {
            const nulls = try definition.documentRootNulls(a, value);
            defer a.free(nulls);
            try std.testing.expectEqual(@as(usize, 1), nulls.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Faults.run, .{ table, root.value });
}

pub const Scan = struct {
    pub fn withManagedBudget(self: Scan, limits: ManagedReadBudget) Scan {
        var request = self;
        request.managed_budget.constrain(limits);
        return request;
    }

    pub const max_managed_primary_keys = 256;
    pub const max_managed_key_bytes = 64 * 1024;

    /// A certified public ordering for one managed scan. The best K of
    /// each disjoint shard contain the global best K. The SQL operator
    /// still applies its full ordering and OFFSET after merging the shards.
    /// Storage returns candidates in primary order to preserve stable ties.
    pub const ManagedCandidates = struct {
        pub const max_rows = 64;
        column: []const u8,
        descending: bool,
        count: u16,

        pub fn valid(self: ManagedCandidates) bool {
            return self.count != 0 and self.count <= max_rows and self.column.len != 0 and
                self.column.len <= 256 and std.mem.indexOfScalar(u8, self.column, 0) == null and
                std.unicode.utf8ValidateSlice(self.column);
        }

        /// Hydration must return the public score for the global merge,
        /// including when it was introduced as a hidden ORDER BY input.
        pub fn validProjection(self: ManagedCandidates, projection: ?[]const []const u8) bool {
            const fields = projection orelse return true;
            for (fields) |field| if (std.mem.eql(u8, field, self.column)) return true;
            return false;
        }

        /// Shape check shared by direct SQL, relation plans and the
        /// retained owner adapter. The caller must first prove that every
        /// predicate is enforced by these public conditions and endpoints.
        pub fn planScan(table: Table, request: *const Scan, orders: []const Order, window: u64) ?ManagedCandidates {
            if (table.external_base_source != null or table.graph != null or
                request.primary_key != null or request.managed_primary_bounds.alternatives.len != 0 or
                request.expression_equalities.len != 0 or request.index_equality != null or request.index_range != null or
                request.search != null or request.graph != null or request.text_predicate != null or request.include_primary_digest or request.include_document or
                request.after != null or request.before != null or request.physical_selection != null or request.row_refs != null or
                request.primary_order or request.ordered_window != null) return null;
            const bounds = request.managed_primary_bounds;
            for ([_]?ManagedPrimaryBounds.Bound{ bounds.lower, bounds.upper }) |maybe| {
                const endpoint = maybe orelse continue;
                const key = endpoint.key;
                if (key.len == 0 or key.len > 1024 or std.mem.indexOfScalar(u8, key, 0) != null or
                    !std.unicode.utf8ValidateSlice(key)) return null;
            }
            return plan(table, orders, window);
        }

        pub fn plan(table: Table, orders: []const Order, window: u64) ?ManagedCandidates {
            if (window == 0 or window > max_rows or table.managed_relational == null or
                table.managed_private_projections.len == 0 or orders.len == 0 or orders.len > 2) return null;
            if (orders.len == 2 and (orders[1].descending or !std.mem.eql(u8, orders[1].column, "_id"))) return null;
            // Managed schemas require an exact non-null public value. There
            // is no collation conversion or NULL ordering to approximate.
            for (table.columns) |column| {
                if (!std.mem.eql(u8, orders[0].column, column.path)) continue;
                if (table.isManagedPrivateColumn(column) or column.read_type_guard or column.nullable or
                    (column.type != .integer and column.type != .boolean)) return null;
                const result: ManagedCandidates = .{
                    .column = column.path,
                    .descending = orders[0].descending,
                    .count = @intCast(window),
                };
                return if (result.valid()) result else null;
            }
            return null;
        }
    };
    pub const ManagedPrimaryBounds = struct {
        pub const Bound = @import("../storage/read_reader_values.zig").PrimaryBound;
        lower: ?Bound = null,
        upper: ?Bound = null,
        /// A necessary set of public _id alternatives for this invocation.
        /// Empty declines this optimization. The interval still applies.
        alternatives: []const []const u8 = &.{},

        pub fn sortedAlternatives(keys: [][]const u8) []const []const u8 {
            if (keys.len > max_managed_primary_keys) return &.{};
            std.mem.sortUnstable([]const u8, keys, {}, struct {
                fn less(_: void, left: []const u8, right: []const u8) bool {
                    return std.mem.order(u8, left, right) == .lt;
                }
            }.less);
            var count: usize = 0;
            var bytes: usize = 0;
            for (keys) |key| {
                if (count != 0 and std.mem.eql(u8, keys[count - 1], key)) continue;
                if (key.len == 0 or key.len > 1024 or std.mem.indexOfScalar(u8, key, 0) != null or
                    !std.unicode.utf8ValidateSlice(key)) return &.{};
                bytes += key.len;
                if (bytes > max_managed_key_bytes) return &.{};
                keys[count] = key;
                count += 1;
            }
            return keys[0..count];
        }

        pub fn restrict(self: *ManagedPrimaryBounds, keys: []const []const u8) void {
            // Each conjunct supplies a necessary set. Use the smallest
            // without materializing intersections across a join chain.
            if (keys.len != 0 and (self.alternatives.len == 0 or keys.len < self.alternatives.len))
                self.alternatives = keys;
        }

        /// Keys borrow the pattern or allocator. Null selects a literal
        /// prefix, and SQL ESCAPE '' disables quoting in a LIKE pattern.
        pub fn fromPrefix(allocator: std.mem.Allocator, pattern: []const u8, like_escape: ?[]const u8) !ManagedPrimaryBounds {
            if (pattern.len == 0) return .{};
            var prefix = pattern;
            if (like_escape) |escape| {
                if (escape.len > 4 or (std.unicode.utf8CountCodepoints(escape) catch return .{}) > 1) return .{};
                if (prefix.len > 1024 or !std.unicode.utf8ValidateSlice(prefix)) return .{};
                var wildcard = false;
                if (escape.len != 0 and std.mem.indexOf(u8, prefix, escape) != null) {
                    const decoded = try allocator.alloc(u8, prefix.len);
                    var used: usize = 0;
                    var chars = std.unicode.Utf8View.initUnchecked(prefix).iterator();
                    // Consume quoted codepoints before checking wildcards.
                    // Validate the suffix too so pruning cannot hide a
                    // dangling escape error from the residual expression.
                    while (chars.nextCodepointSlice()) |raw| {
                        const quoted = std.mem.eql(u8, raw, escape);
                        const ch = if (quoted) chars.nextCodepointSlice() orelse return .{} else raw;
                        if (!quoted and (ch[0] == '%' or ch[0] == '_')) wildcard = true;
                        if (!wildcard) {
                            @memcpy(decoded[used..][0..ch.len], ch);
                            used += ch.len;
                        }
                    }
                    prefix = decoded[0..used];
                } else if (std.mem.indexOfAny(u8, prefix, "%_")) |end| {
                    wildcard = true;
                    prefix = prefix[0..end];
                }
                if (prefix.len == 0) return .{};
                if (!wildcard) {
                    const point: Bound = .{ .key = prefix, .inclusive = true };
                    return .{ .lower = point, .upper = point };
                }
            }
            var bounds: ManagedPrimaryBounds = .{ .lower = .{ .key = prefix, .inclusive = true } };
            // Routing compares raw key bytes. Increment the last
            // non-FF byte, dropping the suffix. Limit scratch even
            // for oversized parameters. The residual checks all bytes.
            var end = @min(prefix.len, 1024);
            while (end > 0 and prefix[end - 1] == 0xff) end -= 1;
            if (end > 0) {
                const successor = try allocator.dupe(u8, prefix[0..end]);
                successor[end - 1] += 1;
                bounds.upper = .{ .key = successor, .inclusive = false };
            }
            return bounds;
        }

        pub fn narrow(self: *ManagedPrimaryBounds, op: ast.Comparison, key: []const u8) void {
            const lower = switch (op) {
                .gt, .gte => true,
                .lt, .lte => false,
                else => return,
            };
            const bound = if (lower) &self.lower else &self.upper;
            const stricter_order: std.math.Order = if (lower) .gt else .lt;
            const inclusive = op == .gte or op == .lte;
            if (bound.*) |current| {
                const order = std.mem.order(u8, key, current.key);
                if (order != stricter_order and !(order == .eq and current.inclusive and !inclusive)) return;
            }
            bound.* = .{ .key = key, .inclusive = inclusive };
        }
    };

    pub fn needsDocument(self: Scan, table: Table) bool {
        if (self.include_document) return true;
        for (self.fields) |name| if (table.isDocumentRoot(name)) return true;
        return false;
    }

    /// Virtual document values travel as page-owned preimages, never as a
    /// fictitious storage field. Ordinary narrow projections borrow unchanged.
    pub fn physicalFields(self: Scan, alloc: std.mem.Allocator, table: Table) ![]const []const u8 {
        var mapped = false;
        for (self.fields) |name| {
            if (table.isDocumentRoot(name) or table.isDocumentVersion(name)) {
                mapped = true;
                continue;
            }
            if (table.storage_mode == .document and (try table.column(name)).document_path.len != 0) mapped = true;
        }
        if (!mapped) return self.fields;
        var selected: std.StringArrayHashMapUnmanaged(void) = .empty;
        defer selected.deinit(alloc);
        for (self.fields) |name| {
            if (table.isDocumentRoot(name) or table.isDocumentVersion(name)) continue;
            const column = try table.column(name);
            const path = if (table.storage_mode == .document and column.document_path.len != 0) column.document_path[0] else name;
            try selected.put(alloc, path, {});
        }
        return alloc.dupe([]const u8, selected.keys());
    }
    pub const GraphCondition = struct { column: []const u8, op: @FieldType(Condition, "op"), operand: @import("scalar.zig").Program };
    pub const GraphPredicate = union(enum) { comparison: GraphCondition, all: []const GraphPredicate, any: []const GraphPredicate };
    pub const GraphFilter = union(enum) { comparison: Condition, all: []const GraphFilter, any: []const GraphFilter };
    pub const Order = struct { column: []const u8, descending: bool = false, nulls_first: bool = false };
    pub const IndexEquality = struct {
        name: []const u8,
        values: []const std.json.Value,
    };
    pub const IndexRange = struct {
        pub const Bound = struct { values: []const std.json.Value, inclusive: bool = true };
        name: []const u8,
        lower: ?Bound = null,
        upper: ?Bound = null,
        after: ?[]const u8 = null,
    };
    pub const Search = struct { expression: ast.Search, request_text: ?[]const u8 = null, limit: ?u32 = null };
    pub const TextPredicate = struct { expressions: []const ast.Value, query: ?[]const u8 = null };
    /// Independent of the advisory row goal. Only the single-table executor
    /// can certify that every residual has already been applied by storage.
    managed_candidates: ?ManagedCandidates = null,
    /// A point owner may have to read at open to fix the statement cut.
    /// Carry admission limits into capture, before any such owner I/O.
    /// The cursor owns counters and any shared remaining budget.
    managed_budget: ManagedReadBudget = .{},
    search: ?*const Search = null,
    graph: ?*const ast.Graph = null,
    text_predicate: ?*const TextPredicate = null,
    /// SQL slots used inside a shared graph fragment retain their bound SQL
    /// types; graph-only unknown slots use JSON data semantics.
    graph_parameter_types: []const ?ast.ColumnType = &.{},
    /// Immutable row-local predicates selected by relational binding. Operands
    /// bind at execution, so prepared invocations never mutate the scan plan.
    graph_conditions: []const GraphCondition = &.{},
    /// Boolean optimization hints bind once per invocation. SQL retains the
    /// complete residual predicate; unsupported arms decline an entire hint.
    graph_predicates: []const GraphPredicate = &.{},
    graph_filters: []const GraphFilter = &.{},
    graph_source_ordinals: bool = false,
    /// A request, never proof. Providers explicitly attest the entire order.
    order: []const Order = &.{},
    /// Advisory SQL OFFSET + LIMIT for costing only. Never a scan stop bound.
    /// Absent when residual selectivity is unknown. Page size remains limit.
    row_goal: ?u64 = null,
    /// Explicit consumer proof of an exact finite ordered prefix. A provider
    /// may truncate only when it also attests order_satisfied. Advisory row_goal
    /// alone never grants this capability.
    ordered_window: ?u64 = null,
    /// Complete outer SQL predicate, bound per invocation. A graph provider
    /// may cap a prefix only after translating every arm exactly. SQL retains
    /// its residual evaluation even when this certificate is consumed.
    exact_graph_filter: ?GraphFilter = null,
    index_range: ?IndexRange = null,
    fields: []const []const u8,
    /// Full document preimage for replacement preparation or explicit _doc.
    include_document: bool = false,
    include_primary_digest: bool = false,
    /// Ordered SQL must not be satisfied by an unrelated secondary-key order.
    primary_order: bool = false,
    /// Exact physical identity, not a schema predicate. Point pages exhaust
    /// after their matching row (or absence), without a continuation probe.
    primary_key: ?[]const u8 = null,
    /// Bytewise primary-key interval for managed relational reads.
    /// The SQL predicate remains authoritative for residual evaluation.
    managed_primary_bounds: ManagedPrimaryBounds = .{},
    /// Snapshot-bound remote candidates. null means a full scan; an empty
    /// slice means no rows. Consumers retain ranking separately from physical
    /// hydration order. The lake cursor owns and validates the selection.
    physical_selection: ?@import("../serverless/query/lake_row_selection.zig").Selection = null,
    lake_speculation: ?@import("../serverless/query/lake_stream.zig").Speculation = null,
    row_refs: ?[]const @import("../storage/rowsource/types.zig").RowRef = null,
    /// Require a READY schema-bound index. Unlike auto_index this must fail
    /// closed; the coordinated owner read returns one exact-span proof.
    index_equality: ?IndexEquality = null,
    conditions: []const Condition = &.{},
    expression_equalities: []const @import("../storage/relational_index.zig").ExpressionEqualityHint = &.{},
    after: ?[]const u8 = null,
    /// External scan upper bound, validated against the opened snapshot.
    before: ?[]const u8 = null,
    limit: u32,
};
pub const Row = struct {
    id: []const u8,
    version: u64,
    origin_table_id: ?u64 = null,
    /// An explicitly assigned document-envelope version may differ from its
    /// physical OCC fence. Availability below must be preserved independently;
    /// a transaction HLC or TTL value never assigns a document revision.
    document_version: ?u64 = null,
    /// Availability of the virtual document version, independent of the OCC
    /// fence above. Committed legacy version zero remains genuinely assigned.
    document_version_state: enum { assigned, unassigned } = .assigned,
    value: std.json.Value,
    index_cursor: ?[]const u8 = null,
    /// Digest of the exact primary bytes in this snapshot. Timestamps alone
    /// are not a version fence when a custom TTL field is unchanged.
    expected_content_digest: ?[32]u8 = null,
    expected_mutation_revision: ?u64 = null,
    stale_frozen_birth: bool = false,
    frozen_order_key: ?[]const u8 = null,
    superseded_frozen_birth: bool = false,
    document: ?std.json.Value = null,
    /// Native document metadata is not a relational user column of the same
    /// spelling. Only schema-bound document projections grant this identity.
    document_envelope: bool = false,
    /// Authoritative native null flags aligned with value.object insertion
    /// order. Null means a legacy JSON-only backend without that distinction.
    sql_nulls: ?[]const bool = null,
    pattern_sources: ?[]const ?*@import("scalar.zig").PatternSet = null,
    /// Internal relation rows retain complete, owned Datums and share a single
    /// page-local name directory, without constructing per-row JSON objects.
    /// Legacy backend rows continue to use JSON and the null/pattern channels.
    typed_cells: ?TypedCells = null,

    pub const TypedCells = struct {
        layout: *const TypedLayout,
        values: []const Cell = &.{},
        presence: ?[]const bool = null,
        /// Shared immutable column blocks, owned by the enclosing page lease.
        columnar: ?Columnar = null,
        pub const Columnar = struct { blocks: []const @import("spill.zig").ColumnarBlock, row: usize };
        pub fn count(self: TypedCells) usize {
            if (self.columnar != null) return self.layout.names.len;
            return self.values.len;
        }
        pub fn frozenJson(self: TypedCells, ordinal: usize) !?@import("execution_batch.zig").FrozenJson {
            if (ordinal >= self.count()) return error.InvalidSqlBackendResponse;
            const source = self.columnar orelse return null;
            if (self.values.len != 0) return error.InvalidSqlBackendResponse;
            if (self.presence) |flags| if (!flags[ordinal]) return null;
            var first: usize = 0;
            for (source.blocks) |block| {
                if (ordinal - first < block.values.len) return block.frozenJson(source.row, ordinal - first, false);
                first += block.values.len;
            }
            return error.InvalidSqlBackendResponse;
        }
        pub fn encodedJson(self: TypedCells, ordinal: usize) !?[]const u8 {
            if (ordinal >= self.count()) return error.InvalidSqlBackendResponse;
            const source = self.columnar orelse return null;
            if (self.values.len != 0) return error.InvalidSqlBackendResponse;
            if (self.presence) |flags| if (!flags[ordinal]) return null;
            var first: usize = 0;
            for (source.blocks) |block| {
                if (ordinal - first < block.values.len) return block.encodedJson(source.row, ordinal - first, false);
                first += block.values.len;
            }
            return error.InvalidSqlBackendResponse;
        }
        pub fn at(self: TypedCells, ordinal: usize) !Cell {
            if (self.columnar) |source| {
                if (self.values.len != 0 or ordinal >= self.layout.names.len) return error.InvalidSqlBackendResponse;
                var first: usize = 0;
                for (source.blocks) |block| {
                    if (ordinal - first < block.values.len) return block.cell(source.row, ordinal - first);
                    first += block.values.len;
                }
                return error.InvalidSqlBackendResponse;
            }
            if (ordinal >= self.values.len) return error.InvalidSqlBackendResponse;
            return self.values[ordinal];
        }
    };

    pub const Cell = @import("scalar.zig").Datum;
    pub const TypedLayout = struct {
        names: []const []const u8 = &.{},
        ordinals: std.StringHashMapUnmanaged(usize) = .empty,

        /// Names borrow the immutable relation binding; entries belong to the
        /// page arena. Duplicate names must not silently overwrite an ordinal.
        pub fn init(arena: std.mem.Allocator, names: []const []const u8) !*const TypedLayout {
            const result = try arena.create(TypedLayout);
            result.* = .{ .names = names };
            for (names, 0..) |name, index| {
                const entry = try result.ordinals.getOrPut(arena, name);
                if (entry.found_existing) return error.InvalidSqlBackendResponse;
                entry.value_ptr.* = index;
            }
            return result;
        }

        /// Clone once per emitted page, not once per row. No names or directory
        /// entries may borrow a cursor that can close before the page consumer.
        pub fn clone(self: *const TypedLayout, alloc: std.mem.Allocator) !*const TypedLayout {
            const names = try alloc.alloc([]const u8, self.names.len);
            for (self.names, names) |name, *out| out.* = try alloc.dupe(u8, name);
            return init(alloc, names);
        }
    };

    /// Clone once at the page ownership boundary; consumers borrow the typed
    /// cells until that page is released. Layout and allocations must belong
    /// to the same page owner (or a longer-lived immutable binding).
    pub fn fromDatums(alloc: std.mem.Allocator, id: []const u8, layout: *const TypedLayout, values: []const Cell) !Row {
        if (layout.ordinals.count() != values.len) return error.InvalidSqlBackendResponse;
        const owned = try alloc.alloc(Cell, values.len);
        for (values, owned) |value, *out| out.* = try @import("operators.zig").cloneDatum(alloc, value);
        return .{ .id = try alloc.dupe(u8, id), .version = 0, .value = .null, .typed_cells = .{ .layout = layout, .values = owned } };
    }

    /// Decoding is explicit about the SQL/JSON null boundary. The native
    /// projection's field names are literal names, never dotted JSON paths.
    pub fn frozenJson(self: Row, name: []const u8) !?@import("execution_batch.zig").FrozenJson {
        if (std.mem.eql(u8, name, "_id")) return null;
        const cells = self.typed_cells orelse return null;
        try self.validateTyped();
        const ordinal = cells.layout.ordinals.get(name) orelse return null;
        return cells.frozenJson(ordinal);
    }
    pub fn encodedJson(self: Row, name: []const u8) !?[]const u8 {
        if (std.mem.eql(u8, name, "_id")) return null;
        const cells = self.typed_cells orelse return null;
        try self.validateTyped();
        const ordinal = cells.layout.ordinals.get(name) orelse return null;
        return cells.encodedJson(ordinal);
    }
    pub fn virtualVersion(self: Row) !u64 {
        if (self.document_version_state == .unassigned) return error.UnsupportedSqlExecution;
        return self.document_version orelse self.version;
    }
    pub fn cell(self: Row, name: []const u8) !Cell {
        if (std.mem.eql(u8, name, "_id")) return .{ .value = .{ .string = self.id }, .sql_null = false };
        if (self.document_envelope and std.mem.eql(u8, name, "_version")) return Cell.json(.{ .integer = std.math.cast(i64, try self.virtualVersion()) orelse return error.SqlNumericOutOfRange });
        if (std.mem.eql(u8, name, "_doc")) if (self.document) |document| {
            if (document != .object) return error.InvalidSqlBackendResponse;
            return Cell.json(document);
        };
        if (self.typed_cells) |cells| {
            try self.validateTyped();
            const index = cells.layout.ordinals.get(name) orelse return .{};
            if (index >= cells.count()) return error.InvalidSqlBackendResponse;
            const result = try cells.at(index);
            if (cells.presence) |present| if (!present[index] and !result.sql_null) return error.InvalidSqlBackendResponse;
            if (result.array != null and (result.sql_null or result.value != .null or result.patterns() != null)) return error.InvalidSqlBackendResponse;
            if (result.sql_null and result.value != .null) return error.InvalidSqlBackendResponse;
            return result;
        }
        if (self.value != .object) return error.InvalidSqlBackendResponse;
        if (self.sql_nulls) |flags| if (flags.len != self.value.object.count()) return error.InvalidSqlBackendResponse;
        const index = self.value.object.getIndex(name) orelse return .{ .value = .null, .sql_null = true };
        const value = self.value.object.values()[index];
        const sql_null = if (self.sql_nulls) |flags| flags[index] else value == .null;
        if (sql_null and value != .null) return error.InvalidSqlBackendResponse;
        return @import("scalar.zig").Datum.fromParts(value, sql_null, if (self.pattern_sources) |sources| if (index < sources.len) sources[index] else return error.InvalidSqlBackendResponse else null);
    }

    fn validateTyped(self: Row) !void {
        const cells = self.typed_cells orelse return error.InvalidSqlBackendResponse;
        if (cells.count() != cells.layout.ordinals.count() or cells.count() != cells.layout.names.len or
            self.value != .null or self.sql_nulls != null or self.pattern_sources != null)
            return error.InvalidSqlBackendResponse;
        if (cells.presence) |present| if (present.len != cells.count()) return error.InvalidSqlBackendResponse;
    }

    pub fn fieldNames(self: Row) ![]const []const u8 {
        if (self.typed_cells) |cells| {
            try self.validateTyped();
            return cells.layout.names;
        }
        if (self.value != .object) return error.InvalidSqlBackendResponse;
        return self.value.object.keys();
    }

    pub fn hasField(self: Row, name: []const u8) !bool {
        if (self.document_envelope and std.mem.eql(u8, name, "_version")) return true;
        if (std.mem.eql(u8, name, "_doc")) if (self.document) |document| {
            if (document != .object) return error.InvalidSqlBackendResponse;
            return true;
        };
        if (self.typed_cells) |cells| {
            try self.validateTyped();
            const index = cells.layout.ordinals.get(name) orelse return false;
            if (index >= cells.count()) return error.InvalidSqlBackendResponse;
            return if (cells.presence) |present| present[index] else true;
        }
        if (self.value != .object) return error.InvalidSqlBackendResponse;
        return self.value.object.contains(name);
    }

    pub fn cloneOwned(self: Row, alloc: std.mem.Allocator) !Row {
        return self.cloneWithLayout(alloc, if (self.typed_cells) |cells| try cells.layout.clone(alloc) else null);
    }

    /// Payload ownership transfer with a page-shared, owned name directory.
    /// Compiled pattern objects retain their existing statement-owner lifetime.
    pub fn cloneWithLayout(self: Row, alloc: std.mem.Allocator, layout: ?*const TypedLayout) !Row {
        var result = self;
        result.id = try alloc.dupe(u8, self.id);
        if (self.frozen_order_key) |key| result.frozen_order_key = try alloc.dupe(u8, key);
        if (self.index_cursor) |cursor| result.index_cursor = try alloc.dupe(u8, cursor);
        if (self.document) |document| result.document = try @import("../storage/typed_json.zig").clone(alloc, document);
        if (self.typed_cells) |cells| {
            try self.validateTyped();
            const owned_layout = layout orelse return error.InvalidSqlBackendResponse;
            if (owned_layout.names.len != cells.count()) return error.InvalidSqlBackendResponse;
            const values = try alloc.alloc(Cell, cells.count());
            for (values, cells.layout.names, owned_layout.names, 0..) |*out, old_name, new_name, ordinal| {
                const value = try cells.at(ordinal);
                if (!std.mem.eql(u8, old_name, new_name)) return error.InvalidSqlBackendResponse;
                _ = try self.cell(old_name);
                out.* = try @import("operators.zig").cloneDatum(alloc, value);
            }
            result.typed_cells = .{ .layout = owned_layout, .values = values, .presence = if (cells.presence) |present| try alloc.dupe(bool, present) else null };
        } else {
            result.value = try @import("../storage/typed_json.zig").clone(alloc, self.value);
            if (self.sql_nulls) |flags| result.sql_nulls = try alloc.dupe(bool, flags);
            if (self.pattern_sources) |sources| result.pattern_sources = try alloc.dupe(?*@import("scalar.zig").PatternSet, sources);
        }
        return result;
    }
};
pub const AggregateInput = @import("cypher").statistic.Input;
pub const Page = struct {
    rows: []const Row,
    /// Optional bag weights, negotiated by aggregate consumers before pulling.
    /// Ordinary SQL rows carry no per-row storage overhead.
    multiplicities: ?[]const u64 = null,
    /// Promoted exact counts override the compact weights for this page.
    exact_multiplicities: ?[]const Count = null,
    /// Only after enable_aggregate_weights: this page contributes to these
    /// reducer slots, not to an ordinary logical SQL row stream.
    aggregate_slots: ?[]const usize = null,
    /// Certified arguments aligned with rows, each tagged with its reducer slot.
    /// Slots must belong to the negotiated aggregate_slots for this page.
    /// Ordinary pages allocate no argument vector or row metadata.
    aggregate_inputs: ?[]const ?AggregateInput = null,
    owned_arena: ?std.heap.ArenaAllocator = null,
    /// Owned private cell copies to erase before releasing page storage.
    sensitive_bytes: []const []u8 = &.{},
    storage_page: ?@import("../storage/relational_read_view.zig").View.Page = null,
    /// Exclusive native continuation; null proves exhaustion. Implementations
    /// must not report a short filtered page as exhaustion without that proof.
    after: ?[]const u8 = null,

    pub fn counted(a: std.mem.Allocator, rows: []const Row, counts: []const Count, slots: ?[]const usize, after: ?[]const u8) !Page {
        if (rows.len != counts.len) return error.InvalidSqlBackendResponse;
        const weights = try a.alloc(u64, counts.len);
        var promoted = false;
        for (counts, weights) |count, *out| {
            out.* = count.cap(std.math.maxInt(u64));
            promoted = promoted or count.exact() == null;
        }
        return .{ .rows = rows, .multiplicities = weights, .exact_multiplicities = if (promoted) counts else null, .aggregate_slots = slots, .after = after };
    }
    pub fn validateWeights(self: Page) !void {
        if (self.aggregate_inputs) |inputs| {
            if (inputs.len != self.rows.len or self.aggregate_slots == null or self.multiplicities == null) return error.InvalidSqlBackendResponse;
            var licensed = std.StaticBitSet(256).empty;
            for (self.aggregate_slots.?) |slot| {
                if (slot >= 256) return error.InvalidSqlBackendResponse;
                licensed.set(slot);
            }
            for (inputs) |input| if (input) |argument| {
                if (argument.batch.len != 0) {
                    if (argument.batch.len > 256 or argument.support != null) return error.InvalidSqlBackendResponse;
                    var seen = std.StaticBitSet(256).empty;
                    for (argument.batch) |part| {
                        if (part.slot >= 256 or !licensed.isSet(part.slot) or seen.isSet(part.slot) or !part.valid()) return error.InvalidSqlBackendResponse;
                        seen.set(part.slot);
                    }
                } else {
                    if (argument.slot >= 256 or !licensed.isSet(argument.slot)) return error.InvalidSqlBackendResponse;
                    if (argument.support) |support| if (!support.valid()) return error.InvalidSqlBackendResponse;
                }
            };
        }
        if (self.multiplicities) |weights| {
            if (weights.len != self.rows.len) return error.InvalidSqlBackendResponse;
            for (weights) |weight_value| if (weight_value == 0) return error.InvalidSqlBackendResponse;
        }
        if (self.exact_multiplicities) |counts| {
            const weights = self.multiplicities orelse return error.InvalidSqlBackendResponse;
            if (counts.len != weights.len) return error.InvalidSqlBackendResponse;
            for (counts, weights) |count, compact| if (count.cap(std.math.maxInt(u64)) != compact) return error.InvalidSqlBackendResponse;
        }
    }
    pub fn weight(self: Page, index: usize) Count {
        return if (self.exact_multiplicities) |weights| weights[index] else Count.init(if (self.multiplicities) |weights| weights[index] else 1);
    }
    pub fn cloneAggregateInputs(self: Page, a: std.mem.Allocator) !?[]const ?AggregateInput {
        const inputs = self.aggregate_inputs orelse return null;
        const owned = try a.alloc(?AggregateInput, inputs.len);
        errdefer a.free(owned);
        var initialized: usize = 0;
        errdefer for (owned[0..initialized]) |input| if (input) |argument| argument.deinitOwned(a);
        for (inputs, owned) |input, *out| {
            out.* = if (input) |argument| try argument.clone(a) else null;
            initialized += 1;
        }
        return owned;
    }
    pub fn cloneWeights(self: Page, a: std.mem.Allocator) !?[]const Count {
        const counts = self.exact_multiplicities orelse return null;
        const owned = try a.alloc(Count, counts.len);
        for (owned, counts) |*out, count| out.* = try count.clone(a);
        return owned;
    }
    pub fn deinit(self: Page) void {
        for (self.sensitive_bytes) |bytes| std.crypto.secureZero(u8, bytes);
        if (self.storage_page) |owned| {
            var page = owned;
            page.deinit();
        }
        if (self.owned_arena) |owned| {
            var arena = owned;
            arena.deinit();
        }
    }
};

/// Borrowed typed vectors plus a page-owned selection. Vectors remain valid
/// until the cursor's next pull or close; consumers retain only their results.
/// SQL names are literal, and null bitmaps distinguish SQL NULL from JSON null.
pub const ColumnPage = struct {
    batch: @import("../storage/rowsource/types.zig").ColumnBatch = .{ .snapshot = .{ .table_id = "sql-relation", .snapshot_id = "statement" }, .row_refs = &.{}, .columns = &.{} },
    /// Borrowed operator columns, preserving JSON and retained typed storage.
    /// The pointer avoids embedding mutually recursive Batch/ColumnPage values.
    native: ?struct { values: *const @import("execution_batch.zig").Batch, names: []const []const u8 } = null,
    /// Optional producer capability; call before the next pull. A successful
    /// lease owns vector payloads, independently of page/cursor allocators.
    retain_columns: ?struct {
        ptr: *anyopaque,
        retain_fn: *const fn (*anyopaque, std.mem.Allocator) anyerror!?@import("../storage/rowsource/types.zig").ColumnOwner,
    } = null,
    selection: []const usize,
    after: ?[]const u8 = null,
    pub fn validate(self: ColumnPage) !void {
        if (self.native) |native| {
            if (native.values.len() != 0 and native.names.len != native.values.width()) return error.InvalidSqlBackendResponse;
            for (self.selection) |index| if (index >= native.values.len()) return error.InvalidSqlBackendResponse;
        } else {
            try self.batch.validate();
            for (self.selection) |index| if (index >= self.batch.rowCount()) return error.InvalidSqlBackendResponse;
        }
    }
    /// Declared NUMERIC reads fixed coefficients directly. Raw callers retain
    /// the established exact string contract for detected decimal columns.
    pub fn typedCell(self: ColumnPage, alloc: std.mem.Allocator, row: usize, name: []const u8, numeric: bool) !Row.Cell {
        if (row >= self.selection.len) return error.InvalidSqlBackendResponse;
        if (numeric and self.native == null) if (self.batch.findColumn(name)) |column| {
            const index = self.selection[row];
            if (index >= self.batch.rowCount() or index >= column.rowCount()) return error.InvalidSqlBackendResponse;
            if (column.values == .decimal128 and !column.nulls.isNull(index)) {
                const decimal = column.values.decimal128;
                @import("../common/decimal128.zig").validateCoefficient(decimal.values[index], decimal.precision, decimal.scale) catch return error.InvalidSqlBackendResponse;
                var context: @import("numeric/value.zig").Context = .{ .alloc = alloc };
                var number = try @import("numeric/value.zig").fromScaledInteger(&context, decimal.values[index], @intCast(decimal.scale));
                errdefer number.deinit();
                const value = try alloc.create(@import("numeric/value.zig").Value);
                value.* = number.value;
                return @import("scalar.zig").Datum.typedNumeric(value);
            }
        };
        return self.cell(alloc, row, name);
    }
    pub fn frozenJson(self: ColumnPage, row: usize, name: []const u8) !?@import("execution_batch.zig").FrozenJson {
        if (row >= self.selection.len) return error.InvalidSqlBackendResponse;
        if (self.native) |native| {
            for (native.names, 0..) |column, ordinal| if (std.mem.eql(u8, column, name)) return native.values.frozenJson(self.selection[row], ordinal);
        }
        return null;
    }
    pub fn encodedJson(self: ColumnPage, row: usize, name: []const u8) !?[]const u8 {
        if (row >= self.selection.len) return error.InvalidSqlBackendResponse;
        if (self.native) |native| {
            for (native.names, 0..) |column, ordinal| if (std.mem.eql(u8, column, name)) return native.values.encodedJson(self.selection[row], ordinal);
        }
        return null;
    }
    pub fn cell(self: ColumnPage, alloc: std.mem.Allocator, row: usize, name: []const u8) !Row.Cell {
        if (row >= self.selection.len) return error.InvalidSqlBackendResponse;
        const index = self.selection[row];
        if (self.native) |native| {
            if (index >= native.values.len() or native.names.len != native.values.width()) return error.InvalidSqlBackendResponse;
            for (native.names, 0..) |column, ordinal| if (std.mem.eql(u8, column, name)) {
                const value = try native.values.cell(alloc, index, ordinal);
                return value;
            };
            return .{ .value = .null, .sql_null = true };
        }
        if (index >= self.batch.rowCount()) return error.InvalidSqlBackendResponse;
        if (std.mem.eql(u8, name, "_id")) return .{ .value = .{ .string = try @import("../storage/rowsource/identity.zig").allocId(alloc, self.batch.rowRef(index)) }, .sql_null = false };
        const column = self.batch.findColumn(name) orelse return .{ .value = .null, .sql_null = true };
        if (column.nulls.isNull(index)) return .{ .value = .null, .sql_null = true };
        const value: std.json.Value = switch (column.values) {
            .encoded => |values| try values.at(index),
            .dictionary_i64 => |values| .{ .integer = values.at(index) },
            .dictionary_f64 => |values| .{ .float = values.at(index) },
            .i64 => |values| .{ .integer = values[index] },
            .f64 => |values| .{ .float = values[index] },
            .bool => |values| .{ .bool = values[index] },
            .bytes => |values| .{ .string = values[index] },
            .dictionary_bytes => |values| .{ .string = values.at(index) },
            .json => |values| try std.json.parseFromSliceLeaky(std.json.Value, alloc, values[index], .{ .allocate = .alloc_always, .parse_numbers = false }),
            .decimal128 => |values| .{ .string = try values.text(alloc, index) },
            .vector_f32 => try column.values.jsonAt(alloc, index),
        };
        return .{ .value = value, .sql_null = false };
    }
};

/// Owned statement read view. Opening pins data, not just routing metadata.
/// Page values belong to the next() allocator; the cursor lives until close().
/// A summary field is read only by an integer affine, non-DISTINCT COUNT/SUM/AVG/MIN/MAX.
/// Invariants name dependencies of grouping, filtering and other observations;
/// their values must be constant within each compressed bag.
/// Adapters must clear it whenever a filter, expression or barrier observes its
/// distribution. Exact integer representative bags may preserve its statistics.
/// Each alternative names one varying marginal and every dependency that
/// must be constant inside its bag. Alternatives are disjunctive, never merged.
pub const SummaryCertificate = struct {
    field: []const u8,
    invariants: []const []const u8 = &.{},
    /// A consumer obligation over several private length columns. The graph
    /// producer checks every observed projection against its own geometry;
    /// this never asserts correlation between arbitrary public columns.
    joint: bool = false,
    /// Request-local scalar certificate. Legacy checks negotiate marginal
    /// moments; statistic callbacks negotiate integer costs, cross moments or
    /// support sets. The producer independently certifies geometry and totality.
    /// Context and parameter slots stay pinned for this query, never a cached
    /// prepared plan or an external transport.
    linear: ?@import("cypher").linear_bounds.Check = null,
};
/// Exact finite prefix of group keys; negotiated only by total scalar reducers.
pub const ObserverWindow = struct { descending: []const bool, maximum: u64, prefix_skip: u64 = 0, retained_bytes: usize = 0 };
pub const AggregateWeight = struct { observer_window: ?ObserverWindow = null, observer_reducer_filter: ?Scan.GraphFilter = null, observer_field: ?[]const u8 = null, observer_keys: []const []const u8 = &.{}, observer_filter: ?Scan.GraphFilter = null, observer: ?@import("cypher").runtime.NodeCursor.ScalarObserver = null, fields: []const []const u8, multiplicity: Multiplicity, summary: ?[]const u8 = null, invariants: []const []const u8 = &.{}, summaries: []const SummaryCertificate = &.{} };
/// Borrowed snapshot-local costing evidence. Providers never perform I/O for
/// optimizer statistics; absent fields remain unknown. Frequencies and hashes
/// describe semantic equality keys, and are advisory rather than pruning proof.
pub const ColumnStatistics = @import("../serverless/external_source/types.zig").ColumnStatistics;
/// Mergeable, advisory snapshot statistics. Fixed binary aggregates fit ordered
/// page summaries; no sketch or frequency estimate can authorize pruning.
pub const StatisticsSketch = struct {
    pub const encoded_bytes = 224;
    rows: u64 = 0,
    non_null: u64 = 0,
    bytes: u64 = 0,
    registers: [64]u8 = @splat(0),
    bounded: bool = true,
    minimum: i64 = std.math.maxInt(i64),
    maximum: i64 = std.math.minInt(i64),
    hot: [4]ColumnStatistics.Frequency = @splat(.{ .hash = 0, .rows = 0 }),
    fn frequency(self: *@This(), hash: u64, count: u64) void {
        if (count == 0) return;
        var least: usize = 0;
        for (&self.hot, 0..) |*value, i| {
            if (value.rows != 0 and value.hash == hash) {
                value.rows +|= count;
                return;
            }
            if (value.rows < self.hot[least].rows) least = i;
        }
        // Weighted Misra-Gries cancellation keeps counts as lower bounds.
        if (self.hot[least].rows == 0) {
            self.hot[least] = .{ .hash = hash, .rows = count };
            return;
        }
        const removed = @min(count, self.hot[least].rows);
        for (&self.hot) |*value| value.rows -= removed;
        if (count > removed) self.frequency(hash, count - removed);
    }
    pub fn add(self: *@This(), value: @import("scalar.zig").Datum, width: usize) !void {
        self.rows +|= 1;
        self.bytes +|= 1;
        if (value.sql_null) return;
        self.non_null +|= 1;
        self.bytes +|= width;
        const digest = try @import("scalar.zig").semanticHashDatum(value);
        const bucket: usize = @intCast(digest & 63);
        self.registers[bucket] = @max(self.registers[bucket], @as(u8, @intCast(@min(59, @ctz(digest >> 6) + 1))));
        self.frequency(digest, 1);
        const integer: ?i64 = if (value.numeric != null) null else switch (value.value) {
            .integer => |v| v,
            .bool => |v| @intFromBool(v),
            else => null,
        };
        if (integer) |v| {
            self.minimum = @min(self.minimum, v);
            self.maximum = @max(self.maximum, v);
        } else self.bounded = false;
    }
    pub fn merge(self: *@This(), other: @This()) void {
        self.rows +|= other.rows;
        self.non_null +|= other.non_null;
        self.bytes +|= other.bytes;
        for (&self.registers, other.registers) |*r, value| r.* = @max(r.*, value);
        self.bounded = self.bounded and other.bounded;
        self.minimum = @min(self.minimum, other.minimum);
        self.maximum = @max(self.maximum, other.maximum);
        for (other.hot) |value| self.frequency(value.hash, value.rows);
    }
    pub fn estimate(self: @This(), a: std.mem.Allocator, name: []const u8) !ColumnStatistics {
        var inverse: f64 = 0;
        var empty: f64 = 0;
        for (self.registers) |rank| {
            inverse += std.math.pow(f64, 2, -@as(f64, @floatFromInt(rank)));
            if (rank == 0) empty += 1;
        }
        const raw = if (empty != 0) 64 * @log(64 / empty) else 0.709 * 64 * 64 / inverse;
        const count: u64 = @intFromFloat(@min(@as(f64, @floatFromInt(self.non_null)), @max(0, @min(@as(f64, @floatFromInt(std.math.maxInt(u64) - 2048)), @round(raw)))));
        var frequencies: std.ArrayList(ColumnStatistics.Frequency) = .empty;
        errdefer frequencies.deinit(a);
        for (self.hot) |value| if (value.rows != 0) try frequencies.append(a, value);
        return .{ .name = name, .population_rows = self.rows, .non_null_rows = self.non_null, .distinct_count = count, .average_bytes = @intCast(@min(std.math.maxInt(u32), @max(1, self.bytes / @max(1, self.rows)))), .min_integer = if (self.bounded and self.non_null != 0) self.minimum else null, .max_integer = if (self.bounded and self.non_null != 0) self.maximum else null, .frequencies = try frequencies.toOwnedSlice(a) };
    }
    pub fn encode(self: @This()) [encoded_bytes]u8 {
        var bytes: [encoded_bytes]u8 = @splat(0);
        bytes[0] = 1;
        bytes[1] = @intFromBool(self.bounded);
        std.mem.writeInt(u64, bytes[8..16], self.rows, .little);
        std.mem.writeInt(u64, bytes[16..24], self.non_null, .little);
        std.mem.writeInt(u64, bytes[24..32], self.bytes, .little);
        std.mem.writeInt(i64, bytes[32..40], self.minimum, .little);
        std.mem.writeInt(i64, bytes[40..48], self.maximum, .little);
        bytes[48..112].* = self.registers;
        for (self.hot, 0..) |value, i| {
            const offset = 112 + i * 16;
            std.mem.writeInt(u64, bytes[offset..][0..8], value.hash, .little);
            std.mem.writeInt(u64, bytes[offset + 8 ..][0..8], value.rows, .little);
        }
        return bytes;
    }
    pub fn decode(bytes: []const u8) !@This() {
        if (bytes.len != encoded_bytes or bytes[0] != 1 or bytes[1] > 1) return error.InvalidSqlBackendResponse;
        var result: @This() = .{ .rows = std.mem.readInt(u64, bytes[8..16], .little), .non_null = std.mem.readInt(u64, bytes[16..24], .little), .bytes = std.mem.readInt(u64, bytes[24..32], .little), .minimum = std.mem.readInt(i64, bytes[32..40], .little), .maximum = std.mem.readInt(i64, bytes[40..48], .little), .bounded = bytes[1] != 0, .registers = bytes[48..112].* };
        if (result.non_null > result.rows or (result.bounded and result.non_null != 0 and result.minimum > result.maximum)) return error.InvalidSqlBackendResponse;
        for (result.registers) |rank| if (rank > 59) return error.InvalidSqlBackendResponse;
        for (&result.hot, 0..) |*value, i| {
            const offset = 112 + i * 16;
            value.* = .{ .hash = std.mem.readInt(u64, bytes[offset..][0..8], .little), .rows = std.mem.readInt(u64, bytes[offset + 8 ..][0..8], .little) };
            if (value.rows > result.non_null) return error.InvalidSqlBackendResponse;
        }
        return result;
    }
};
/// Durable, authorized external read identity exported from an already pinned
/// statement cursor. It must never acquire a newer snapshot or WAL cut.
pub const BucketLayout = struct { column: []const u8, count: u32 };
pub const ReadCapability = struct {
    bucket: ?BucketLayout = null,
    /// Minimum parallelism for bounded retained WAL images, independent of
    /// the committed base scan row budget.
    min_splits: u32 = 1,
    token: []const u8,
    schema: [64]u8,
    snapshot: []const u8,
    wal_cut: u64,
    expires_ms: u64,
    estimated_bytes: u64,
    estimated_rows: u64,
};
/// Result batches borrow the producer's current page until the next pull or
/// close. A pull may return fewer than maximum rows at a physical page boundary;
/// only an empty batch marks EOF. Retaining consumers copy before advancing.
pub const RelationCursor = struct {
    ptr: *anyopaque,
    next: *const fn (*anyopaque, std.mem.Allocator, usize) anyerror!@import("execution_batch.zig").Batch,
    close: *const fn (*anyopaque) void,
};
pub const DistributedJoin = struct {
    ptr: *anyopaque,
    /// A local lowering port. The provider must emit its own versioned IR;
    /// relation nodes and captured cursor pointers never cross the transport.
    open: *const fn (*anyopaque, std.mem.Allocator, *const @import("relation_binding.zig").Node, []const StatementScan, []const Cursor, []const std.json.Value, @import("../api/operation.zig").RequestContext) anyerror!?RelationCursor,
};
/// Structural observations from a captured managed scan. Operand values,
/// private names, generation identities and policy material stay with storage.
pub const ManagedAccess = struct {
    path: enum { point, sparse, range, scan, empty, public_index },
    public_conditions: u32,
    public_columns_per_row: u32 = 0,
    private_cells_per_row: u32,
    candidate_limit_per_shard: u16 = 0,
};

/// The data owner measures work before filtering and late materialization.
/// Values are per page. No operand, identity or private value crosses here.
pub const ManagedPageWork = struct {
    records_examined: u32 = 0,
    primary_lookups: u32 = 0,
    public_scores: u32 = 0,
    projected_bytes: u32 = 0,

    pub const max_records = 1024;
    pub const max_projected_bytes = 1024 * 1024;

    pub fn valid(self: ManagedPageWork, records: usize, bytes: usize, rows: usize) bool {
        return self.records_examined <= records and self.primary_lookups <= self.records_examined and
            self.public_scores <= self.records_examined and self.projected_bytes <= bytes and
            rows <= self.records_examined and (self.public_scores == 0 or rows == 0);
    }
};

/// One physical budget per captured statement, shared by joined scans and
/// their shards. The SQL result and logical scan caps are independent.
pub const ManagedReadBudget = struct {
    owner_pages: u64 = 65_536,
    records: u64 = 20_000_000,

    pub fn constrain(self: *ManagedReadBudget, requested: ManagedReadBudget) void {
        self.owner_pages = @min(self.owner_pages, requested.owner_pages);
        self.records = @min(self.records, requested.records);
    }

    pub fn nextRecords(self: ManagedReadBudget) !u32 {
        if (self.owner_pages == 0 or self.records == 0) return error.SqlProgramLimitExceeded;
        return @intCast(@min(self.records, ManagedPageWork.max_records));
    }
};

pub const ManagedWork = struct {
    owner_pages: u64 = 0,
    records_examined: u64 = 0,
    primary_lookups: u64 = 0,
    public_scores: u64 = 0,
    projected_bytes: u64 = 0,
    decrypted_cells: u64 = 0,
};

pub const ManagedMeter = struct {
    remaining: *ManagedReadBudget,
    work: ManagedWork = .{},

    pub fn account(self: *ManagedMeter, page: ManagedPageWork, rows: usize, private_cells: u32) !void {
        try self.accountBounded(page, rows, private_cells, ManagedPageWork.max_projected_bytes);
    }

    /// Local native pages have a larger single-row limit than remote frames.
    /// Batch lookup may exceed the soft target by its last legal row.
    pub const native_row_limit = 16 * 1024 * 1024;
    pub const native_page_target = 256 * 1024;

    pub fn accountNative(self: *ManagedMeter, page: ManagedPageWork, rows: usize, private_cells: u32) !void {
        try self.accountBounded(page, rows, private_cells, native_row_limit + native_page_target);
    }

    fn accountBounded(self: *ManagedMeter, page: ManagedPageWork, rows: usize, private_cells: u32, max_bytes: usize) !void {
        const records = try self.remaining.nextRecords();
        if (!page.valid(records, max_bytes, rows)) return error.InvalidSqlBackendResponse;
        self.remaining.owner_pages -= 1;
        self.remaining.records -= page.records_examined;
        self.work.owner_pages += 1;
        self.work.records_examined +|= page.records_examined;
        self.work.primary_lookups +|= page.primary_lookups;
        self.work.public_scores +|= page.public_scores;
        self.work.projected_bytes +|= page.projected_bytes;
        self.work.decrypted_cells +|= @as(u64, rows) *| private_cells;
    }
};

/// Borrowed only for the duration of a local page pull. Never serialize
/// this, install it as a remote filter, or retain it on the storage cursor.
pub const ManagedProbe = struct {
    pub const max_keys = 8;
    columns: []const []const u8,
    candidates: @import("operators.zig").HashJoin.CandidateKeys,

    pub fn mayMatch(self: ManagedProbe, row: Row) !bool {
        if (self.columns.len == 0 or self.columns.len > max_keys) return error.InvalidSqlBackendResponse;
        var keys: [max_keys]Row.Cell = undefined;
        for (self.columns, keys[0..self.columns.len]) |name, *key| {
            if (!std.mem.eql(u8, name, "_id") and !try row.hasField(name)) return error.InvalidSqlBackendResponse;
            key.* = try row.cell(name);
        }
        return self.candidates.mayMatch(keys[0..self.columns.len]);
    }
};

pub const Cursor = struct {
    /// A transparent owner may preserve the physical scan's facts, never
    /// its raw callbacks. The wrapper still gates each operation and owns
    /// the inner cursor for the lifetime of borrowed statistics.
    pub fn wrappedBy(self: Cursor, guarded: Cursor) Cursor {
        var result = guarded;
        result.managed_access = self.managed_access;
        result.managed_meter = self.managed_meter;
        result.row_upper_bound = self.row_upper_bound;
        result.column_statistics = self.column_statistics;
        result.estimated_filtered_rows = self.estimated_filtered_rows;
        result.estimated_rows = self.estimated_rows;
        result.estimated_bytes = self.estimated_bytes;
        result.order_satisfied = self.order_satisfied;
        result.ordered_split_bytes = self.ordered_split_bytes;
        return result;
    }

    managed_access: ?ManagedAccess = null,
    /// Borrowed from the live statement, never a plan or cache entry.
    managed_meter: ?*ManagedMeter = null,
    export_snapshot: ?struct { ptr: *anyopaque, export_cut: *const fn (*anyopaque, std.mem.Allocator) anyerror!?ReadCapability } = null,
    /// True only when this cursor preserves every requested Scan.order key.
    order_satisfied: bool = false,
    /// Snapshot-local optimizer estimates; absent means unknown, never zero.
    /// Optional estimate after the captured Scan.conditions, never an execution cap.
    column_statistics: []const ColumnStatistics = &.{},
    estimated_filtered_rows: ?u64 = null,
    estimated_rows: ?u64 = null,
    estimated_bytes: ?u64 = null,
    /// Proven maximum for this captured cursor, independent of estimates.
    row_upper_bound: ?u64 = null,
    ptr: *anyopaque,
    next: *const fn (*anyopaque, std.mem.Allocator, u32) anyerror!Page,
    close: *const fn (*anyopaque) void,
    /// Optional native column path; consumers may fall back to next().
    next_columns: ?*const fn (*anyopaque, std.mem.Allocator, u32) anyerror!ColumnPage = null,
    /// Only in-process owners that can evaluate public keys before field
    /// decryption may opt in. Wrappers do not inherit this callback.
    next_managed_probe: ?*const fn (*anyopaque, std.mem.Allocator, u32, ManagedProbe) anyerror!Page = null,
    /// Borrow immutable filter evidence before any pull; false declines it.
    set_dynamic_filter: ?*const fn (*anyopaque, *const @import("dynamic_filter.zig").Filter) anyerror!bool = null,
    /// Negotiate complete key spooling before building the filter. Absent
    /// means Bloom/domain evidence suffices; do not spill unused exact tuples.
    /// Planning may also inspect this capability for identity join keys.
    /// Read captured metadata only; do not start scans or fetch source objects.
    wants_exact_filter: ?*const fn (*anyopaque, []const @import("dynamic_filter.zig").Column) anyerror!bool = null,
    /// Split an unopened pinned scan into disjoint work for exact associative
    /// reducers. Providers may distribute row groups dynamically; child order
    /// is not source order. Children share the snapshot and close before their parent.
    split_scan: ?*const fn (*anyopaque, std.mem.Allocator, usize) anyerror!?[]Cursor = null,
    /// Release dynamically claimed work when a reducer completes or stops
    /// early. This does not close the cursor; its owner still calls close().
    finish_partition: ?*const fn (*anyopaque) void = null,
    /// Ordered, disjoint ranges whose concatenation preserves source order.
    split_ordered: ?*const fn (*anyopaque, std.mem.Allocator, usize) anyerror!?[]Cursor = null,
    /// Rolling ordered ranges. Consume and close every child before asking for
    /// the next bounded batch; null is end of source. Later file/footer errors
    /// are reported only when the caller reaches that batch.
    split_ordered_batch: ?*const fn (*anyopaque, std.mem.Allocator, usize) anyerror!?[]Cursor = null,
    /// Provider estimate of retained metadata per ordered child. Planning
    /// limits fan-out before cloning a large immutable inventory.
    ordered_split_bytes: usize = 0,
    /// Exact snapshot count; null means the retained cursor must be scanned.
    /// Providers may use metadata only after accounting for filters/deletes.
    count_rows: ?*const fn (*anyopaque) anyerror!?u64 = null,
    /// Before the first pull, negotiate exact bags, duplicate-insensitive
    /// presence, or capped lower bounds for finite windows. Capped counts must
    /// never be consumed as exact numeric aggregate multiplicities. Other
    /// consumers receive ordinary logical rows.
    enable_weights: ?*const fn (*anyopaque, Multiplicity) anyerror!bool = null,
    /// Global aggregate consumers may negotiate serial dependency partitions
    /// before the first pull. A successful provider shares the read cut and
    /// work/memory quotas across all passes; each page identifies reducer slots.
    /// Other consumers must never receive partitioned pages.
    /// Complete, ordered groups over certified idempotent scalar observers.
    /// Borrowed from this cursor until close; SQL evaluates HAVING and outputs.
    enable_groups: ?*const fn (*anyopaque, []const AggregateWeight, []const @import("cypher").runtime.NodeCursor.GroupOrder, *@import("operators.zig").Grouped) anyerror!bool = null,
    enable_aggregate_weights: ?*const fn (*anyopaque, []const AggregateWeight) anyerror!bool = null,
};

/// Planning-only metadata. Estimates may be stale and never establish an
/// execution snapshot, exact count, visibility proof or row-admission bound.
pub const ScanEstimate = struct {
    estimated_rows: ?u64 = null,
    estimated_filtered_rows: ?u64 = null,
    estimated_bytes: ?u64 = null,
};
pub const StatementScan = struct {
    table: Table,
    request: Scan,

    /// Keep cached plans immutable. Default limits need no new allocation.
    pub fn withManagedBudget(alloc: std.mem.Allocator, scans: []const StatementScan, limits: ManagedReadBudget) ![]const StatementScan {
        const defaults: ManagedReadBudget = .{};
        if (limits.owner_pages >= defaults.owner_pages and limits.records >= defaults.records) return scans;
        for (scans) |scan| {
            if (scan.table.managed_relational == null) continue;
            const bounded = try alloc.dupe(StatementScan, scans);
            for (bounded) |*entry| if (entry.table.managed_relational != null) {
                entry.request.managed_budget.constrain(limits);
            };
            return bounded;
        }
        return scans;
    }
};
/// Every physical scan instance is pinned to one coordinated visibility cut.
/// Cursor handles and their storage belong to this owner; callers invoke only
/// next(), never cursor.close(). close() releases every cursor exactly once.
pub const StatementRead = struct {
    ptr: *anyopaque,
    cursors: []const Cursor,
    close: *const fn (*anyopaque) void,
};
pub const DocumentRevision = struct {
    scope: *const @import("../storage/document_revision_reservation.zig").Scope,
    version: u64,
};

pub const Mutation = struct {
    document_revision: ?DocumentRevision = null,
    /// Statement-owned trigger stage; never encoded or trusted from ingress.
    prepared_trigger: ?*const anyopaque = null,
    /// BEFORE ROW returned NULL. Carries no primary write or absence claim.
    trigger_suppressed: bool = false,
    /// Compiler-owned coercion witnesses, retained only through preparation.
    domain_admission: ?domain_rows.Admission = null,
    /// Completed preparation authority, never constructed from public JSON.
    prepared_domain: ?*const @import("../schema/domain_handoff.zig").Contract = null,
    row_policy_requirement: @import("../usermgr/row_policy_authority.zig").MutationRequirement = .native,
    /// Owned native authority envelope. The SQL engine carries but never
    /// interprets native claim keys, generation fences or commands.
    conflict_guard: ?*const anyopaque = null,
    /// Read-set fence only; never a delete, write or affected result row.
    predicate_only: bool = false,
    key: []const u8,
    expected_version: u64,
    expected_content_digest: ?[32]u8 = null,
    expected_mutation_revision: ?u64 = null,
    /// A server-authored INSERT identity constraint, rather than an observed read.
    unique_absence: bool = false,
    row: ?std.json.Value,
    json_null_fields: []const []const u8 = &.{},
    /// Owned preimage retained for row triggers and DELETE RETURNING. The observed version
    /// predicate makes it authoritative only after a successful commit.
    previous: ?*const Row = null,
};
pub const ConflictExpression = struct { json: []const u8, result_type: ast.ColumnType };
pub const ConflictTarget = struct {
    columns: []const []const u8 = &.{},
    expressions: []const ConflictExpression = &.{},
    conditions: []const Condition = &.{},
    constraint_name: ?[]const u8 = null,
};

pub const ConflictOwner = struct {
    key: ?[]const u8,
    identity: ?[]const u8,
    identities: []const []const u8 = &.{},
    guard: ?*const anyopaque,
    /// The bound schema declares no native unique arbiters. The ordinary
    /// schema-version and primary predicates protect this negative proof.
    primary_only: bool = false,
};
pub const MutationOutcome = enum {
    committed,
    committed_pending,
    committed_repair_required,
    committed_graph_metric_materialization_rejected,
};

/// Synchronous, bounded producer borrowed only for the DDL callback. A job may
/// retain its immutable capture identity, never these request-owned callbacks.
pub const PopulationSource = struct {
    schema_json: []const u8,
    definition: [32]u8,
    source_definition: [32]u8,
    ptr: *anyopaque,
    next: *const fn (*anyopaque, u32) anyerror!?[]const @import("../storage/db/relational/schema_change/population_contract.zig").Row,
    finish: *const fn (*anyopaque) anyerror!void,
};

/// A request-owned definition-bound producer factory. TEMP creation admits its
/// private namespace before binding the query; refresh first resolves its stored
/// definition. Workers never retain callbacks.
pub const PopulationPreparation = struct {
    ptr: *anyopaque,
    prepare: *const fn (*anyopaque, std.mem.Allocator, ast.RelationPopulation) anyerror!PopulationSource,
    release: *const fn (*anyopaque) void,
};

pub const routines = @import("routine_definition.zig");
pub const triggers = @import("../system_catalog/triggers.zig");
pub const trigger_manifest = @import("trigger_manifest.zig");
pub const trigger_runtime = @import("trigger_runtime.zig");
pub const trigger_preparation = @import("trigger_preparation.zig");
pub const trigger_provider = @import("trigger_provider.zig");
pub const trigger_handoff = @import("trigger_handoff.zig");
pub const trigger_restore = @import("trigger_restore.zig");
pub const trigger_native_admission = @import("trigger_native_admission.zig");
pub const trigger_native_admission_tests = @import("trigger_native_admission_test.zig");
test {
    _ = triggers;
    _ = trigger_manifest;
    _ = trigger_runtime;
    _ = trigger_preparation;
    _ = trigger_restore;
    _ = @import("trigger_native_admission_test.zig");
}
pub const builtin_casts = @import("../system_catalog/builtin_casts.zig");
pub const casts = @import("../system_catalog/casts.zig");
pub const callable_dependencies = @import("../system_catalog/callable_dependencies.zig");
pub const notices = @import("notices.zig");

pub const DefinitionCopyLimits = @import("immutable_plan.zig").Limits;

pub const CreateTableDefinition = struct {
    name: ast.Name,
    partition_by: ?ast.PartitionBy = null,
    partition_of: ?ast.PartitionOf = null,
    persistence: ast.RelationPopulation.Persistence = .permanent,
    on_commit: ?ast.RelationPopulation.OnCommit = null,
    creation_sources: []const @import("../system_catalog/domain.zig").RelationMutationGuard = &.{},
    /// Copy native column annotations at the same linearization point as CREATE.
    creation_comment_sources: []const u64 = &.{},
    creation_object_comments: []const @import("../system_catalog/object_annotations.zig").Copy = &.{},
    creation_revision: ?u64 = null,
    existing: bool = false,
    managed_cluster_enrollment: ?ast.ManagedClusterEnrollment = null,
    managed_enrollment: bool = false,
    schema_json: []const u8,
    if_not_exists: bool,
    tablespace: ?[]const u8 = null,
    column_sequences: []const @import("../system_catalog/column_sequences.zig").Creation = &.{},
    /// Compiler-owned provenance for admission-time name selection.
    /// Explicit user names must never be included or silently renamed.
    generated_constraint_names: []const []const u8 = &.{},
};

pub const Ddl = union(enum) {
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        // Request-owned producer callbacks cannot become stored catalog data.
        if (self == .populate) return error.WriteFailed;
        try writer.beginObject();
        try writer.objectField(@tagName(self));
        switch (self) {
            .populate => unreachable,
            inline else => |value| try writer.write(value),
        }
        try writer.endObject();
    }
    populate: struct { intent: ast.RelationPopulation, source: ?PopulationSource = null, preparation: ?PopulationPreparation = null },
    create_table: CreateTableDefinition,
    drop_table: ast.DropTable,
    catalog_ddl: ast.CatalogDdl,
    policy_ddl: ast.PolicyDdl,
};
pub const DdlReceipt = struct {
    pub const State = enum { ready, pending, invalid, admission_unknown };

    database: []const u8,
    namespace: []const u8,
    table: []const u8,
    table_id: []const u8,
    schema_version: u32,
    state: State,
    diagnostic: ?[]const u8 = null,
    restore_job_id: ?[]const u8 = null,
    idempotency_key: ?[]const u8 = null,
    fk_generation_publication_id: ?[]const u8 = null,
    index_publication_token: ?[]const u8 = null,
    schema_validation_token: ?[]const u8 = null,
    managed_installation_digest: ?[]const u8 = null,
    enrolled_file_id: ?[]const u8 = null,

    pub fn initPending(alloc: std.mem.Allocator, database_name: []const u8, namespace_name: []const u8, table_name: []const u8, table_id: u64, version: u32) !DdlReceipt {
        const database = try alloc.dupe(u8, database_name);
        errdefer alloc.free(database);
        const namespace = try alloc.dupe(u8, namespace_name);
        errdefer alloc.free(namespace);
        const table = try alloc.dupe(u8, table_name);
        errdefer alloc.free(table);
        return .{ .database = database, .namespace = namespace, .table = table, .table_id = try std.fmt.allocPrint(alloc, "{d}", .{table_id}), .schema_version = version, .state = .pending };
    }

    pub fn jsonStringify(self: DdlReceipt, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(DdlReceipt).@"struct".field_names) |field| {
            const value = @field(self, field);
            const managed_identity = comptime std.mem.eql(u8, field, "enrolled_file_id") or std.mem.eql(u8, field, "managed_installation_digest");
            const omit = if (@typeInfo(@TypeOf(value)) == .optional)
                value == null and (!writer.options.emit_null_optional_fields or managed_identity)
            else
                false;
            if (!omit) {
                try writer.objectField(field);
                try writer.write(value);
            }
        }
        try writer.endObject();
    }
};

/// Native catalog operations have no physical table/schema receipt. Identity
/// integers stay native here and stringify as exact decimal strings on wire.
pub const CatalogOperationReceipt = struct {
    pub const Kind = enum { sequence, function, procedure, operator, aggregate, cast, type, authorization, table, index, database, namespace, tablespace, query_source, view, extension, collation, publication, subscription };
    pub const Operation = enum { create, alter, rename, drop };
    pub const State = enum { committed, rejected, unknown, pending };
    pub const Diagnostic = struct { code: []const u8, message: []const u8, retryable: bool };
    kind: Kind = .sequence,
    operation: Operation,
    database: []const u8,
    namespace: []const u8,
    name: []const u8,
    state: State = .unknown,
    recovery_token: []const u8,
    object_id: ?u64 = null,
    generation: ?u64 = null,
    catalog_revision: ?u64 = null,
    diagnostic: ?Diagnostic = null,

    /// These four strings are owned by the result allocator. Result arenas
    /// can reclaim them together; direct callers may release individually.
    pub fn deinit(self: CatalogOperationReceipt, a: std.mem.Allocator) void {
        a.free(self.database);
        a.free(self.namespace);
        a.free(self.name);
        a.free(self.recovery_token);
    }

    pub fn jsonStringify(self: CatalogOperationReceipt, writer: anytype) !void {
        // Match the generated HTTP model independently of the outer encoder's
        // options: optional identity/diagnostic fields are absent, never null.
        try writer.beginObject();
        inline for (.{ "kind", "operation", "database", "namespace", "name", "state", "recovery_token" }) |field| {
            try writer.objectField(field);
            try writer.write(@field(self, field));
        }
        inline for (.{ "object_id", "generation", "catalog_revision" }) |field| {
            if (@field(self, field)) |value| {
                var buffer: [20]u8 = undefined;
                try writer.objectField(field);
                try writer.write(std.fmt.bufPrint(&buffer, "{d}", .{value}) catch unreachable);
            }
        }
        if (self.diagnostic) |value| {
            try writer.objectField("diagnostic");
            try writer.write(value);
        }
        try writer.endObject();
    }
};
/// Scratch must reclaim individual allocations; result may be an arena. DDL
/// implementations reserve durable receipts in result before admission and
/// release parsing/validation/plan memory through scratch before returning.
pub const DdlAllocators = struct {
    /// HTTP can return a pre-owned recovery receipt after bounded observation;
    /// PostgreSQL wire waits for terminal completion within its request budget.
    pub const Completion = enum { bounded, until_deadline };
    result: std.mem.Allocator,
    scratch: std.mem.Allocator,
    completion: Completion = .bounded,
};

pub const DdlOutcome = struct { rows_affected: u64 = 0, population_skipped: bool = false, mutation_outcome: ?MutationOutcome = .committed, receipt: ?DdlReceipt = null, catalog_receipt: ?CatalogOperationReceipt = null };

pub const ScanQuota = @import("native_scan_quota.zig").Quota;

/// Complete, authorized aggregate states for one pinned table and recipe.
/// Keys and versioned aggregate cells borrow the supplied page allocator until the next pull.
/// A provider must return null before opening if it cannot prove equivalence;
/// errors after selection abort execution rather than mixing source snapshots.
pub const GroupSelection = struct {
    spill: ?*@import("spill.zig").Manager = null,
    memory_bytes: usize = 8 * 1024 * 1024,
    row_limit: usize = std.math.maxInt(usize),
    page_limit: usize = std.math.maxInt(usize),
    conditions: []const Condition = &.{},
    order: []const Scan.Order = &.{},
    /// The caller accepts any source prefix (SQL has no ORDER BY).
    unordered_prefix: bool = false,
    /// Proven upper bound on the consumed prefix, including OFFSET.
    /// Absent when SQL still needs residual filtering or an unbounded result.
    maximum_groups: ?usize = null,
    batch_rows: u32 = 4096,
};
pub const FinalGroupRequest = struct {
    page_limit: usize,
    row_limit: usize = std.math.maxInt(usize),
    selection: GroupSelection = .{},
    /// Input batch size is independent of the requested result fragment.
    batch_rows: u32 = 4096,
    /// Complete, exactly typed grouping key for native hash/range pruning.
    point: ?[]const @import("scalar.zig").Datum = null,
    predicate: ?struct {
        ptr: *anyopaque,
        matches: *const fn (*anyopaque, std.mem.Allocator, []const @import("scalar.zig").Datum) anyerror!bool,
    } = null,
};

pub const AggregatePartialCursor = struct {
    /// Providers may prove a unique complete cohort before the first pull.
    /// Slots refer to the requested recipe, independent of physical order.
    final_group_proof: ?struct { count: u64, slots: []const u16 } = null,
    select_keys: ?*const fn (*anyopaque, GroupSelection) anyerror!bool = null,
    select_point: ?*const fn (*anyopaque, []const @import("scalar.zig").Datum) anyerror!void = null,
    /// Transfer the cursor's ownership into an empty result operator. False
    /// preserves the ordinary partial path; a successful transfer is streamed.
    adopt_final_groups: ?*const fn (*anyopaque, *@import("operators.zig").Grouped, FinalGroupRequest) anyerror!bool = null,
    /// Optional ownership transfer before the first pull. The provider proves
    /// one state per final recipe key, with the exact recipe slots and limits.
    /// A successful transfer leaves close responsible only for cursor resources.
    /// Upper key predicates and FILTER adjustments must be absent for adoption.
    take_final_groups: ?*const fn (*anyopaque) anyerror!?*@import("operators.zig").Grouped = null,
    ptr: *anyopaque,
    next: *const fn (*anyopaque, std.mem.Allocator, u32) anyerror!?[]const @import("operators.zig").GroupResult,
    close: *const fn (*anyopaque) void,
};

pub const Clock = @import("statement_clock.zig");
pub const ViewExposure = struct { ordinal: usize, name: []const u8 };
/// Statement-owned authorization predicate over complete typed view outputs.
/// Providers reuse their existing filter compiler; SQL never invents a second
/// public policy grammar or serializes a row to invoke it.
pub const ViewRowFilter = struct {
    ptr: *const anyopaque,
    matches: *const fn (*const anyopaque, std.mem.Allocator, []const @import("scalar.zig").Datum) anyerror!bool,
};
pub const ReadRelation = union(enum) {
    table: Table,
    view: struct {
        id: u64,
        generation: u32,
        query: *const ast.Select,
        columns: []const Column,
        exposure: ?[]const ViewExposure = null,
        backend: Backend,
        security_barrier: bool,
        row_filter: ?ViewRowFilter = null,
    },
};

/// Statement-owned native row normalizer. The owner pins one schema and policy
/// cut while preparing rows, and releases it before writer admission. Stateful
/// defaults can be evaluated row by row without repeated remote opens.
pub const MutationPreparation = struct {
    candidates: ?*const fn (*anyopaque, std.mem.Allocator, []const Mutation) anyerror![]const Mutation = null,
    ptr: *anyopaque,
    prepare: *const fn (*anyopaque, std.mem.Allocator, []const Mutation) anyerror![]const Mutation,
    finish: *const fn (*anyopaque, std.mem.Allocator) anyerror!void,
    close: *const fn (*anyopaque) void,
};

pub const CopyFilter = struct {
    predicate: *const ast.Predicate,
    parameter_count: usize = 0,
    descriptors: []const @import("scalar.zig").Type = &.{},
    inputs: []const @import("parameter_frame.zig").Input = &.{},
};

pub const Backend = struct {
    pub const StatementMutations = struct {
        ptr: *anyopaque,
        bind: ?*const fn (*anyopaque, @import("describe.zig").BoundStatement) anyerror!void = null,
        /// Live logical statement scope; never an ordinal per shard or row.
        set_scope: ?*const fn (*anyopaque, *const usize) anyerror!void = null,
        begin_step: ?*const fn (*anyopaque, usize, @import("describe.zig").BoundStatement, ast.Statement) anyerror!void = null,
        end_step: ?*const fn (*anyopaque, usize, @import("describe.zig").BoundStatement, ast.Statement) anyerror!void = null,
        finish: *const fn (*anyopaque) anyerror!void,
        abort: *const fn (*anyopaque) void,
    };
    pub fn authorizeManagedRead(self: *const Backend, a: std.mem.Allocator, table: *Table) !void {
        if (!table.managed_read_pending) return;
        const owner = self.managed_read_authorizer orelse return error.Forbidden;
        var selected = table.managed_read_selection orelse return error.Forbidden;
        if (selected & ~table.managed_read_grants != 0) return error.Forbidden;
        const fields = try a.alloc([]const u8, @popCount(selected));
        errdefer a.free(fields);
        for (fields) |*field| {
            const ordinal = @ctz(selected);
            if (ordinal >= table.managed_private_columns.len) return error.InvalidSqlBackendResponse;
            field.* = table.managed_private_columns[ordinal];
            selected &= selected - 1;
        }
        var admitted = table.*;
        admitted.managed_private_projections = fields;
        admitted.managed_read_pending = false;
        admitted.managed_read_grants = 0;
        admitted.managed_read_selection = null;
        try owner.authorize(owner.ptr, a, &admitted);
        table.* = admitted;
    }

    pub const PreparedRead = struct { name: ast.Name, relation: ReadRelation };
    index_attribution: ?struct { ptr: *anyopaque, bind: *const fn (*anyopaque, ?@import("cypher").backend.IndexObserver) void } = null,
    distributed_join: ?DistributedJoin = null,
    distributed_context: @import("../api/operation.zig").RequestContext = .{},
    /// Immutable name/type scope pinned by one statement-effect binding.
    statement_ctes: ?*const @import("statement_cte_scope.zig").Scope = null,
    statement_cte_visibility: usize = std.math.maxInt(usize),
    /// Execution-owned typed replays and per-command tuple ownership.
    statement_effect_execution: ?@import("statement_cte_scope.zig").Execution = null,
    /// Private command collection, followed by one native validated stage.
    /// finish runs after statement read leases close; abort always retires the
    /// owner and discards unpublished effects, including on finish failure.
    statement_mutations: ?struct {
        ptr: *anyopaque,
        begin: *const fn (*anyopaque, std.mem.Allocator) anyerror!StatementMutations,
    } = null,

    /// Bound callbacks retain their native receiver when a backend decorator
    /// replaces ptr/vtable for authorization or prepared-read routing.
    validate_persisted_expressions: ?struct { ptr: *anyopaque, validate: *const fn (*anyopaque, std.mem.Allocator, ast.Statement) anyerror!void } = null,
    /// Private resolver namespace. Distinct delegated view contexts must not
    /// share name bindings even when their SQL references have the same text.
    copy_filter: ?CopyFilter = null,
    binding_scope: usize = 0,
    prepared_read: ?*const PreparedRead = null,
    /// Execution-owned callback. The receiver survives resolver wrappers
    /// which replace backend.ptr, never a persisted or cached plan.
    managed_read_authorizer: ?struct {
        ptr: *anyopaque,
        authorize: *const fn (*anyopaque, std.mem.Allocator, *const Table) anyerror!void,
    } = null,
    /// Trusted execution source and authorized durable transaction start.
    /// Neither is populated from SQL parameters, request JSON or cached plans.
    clock_source: ?Clock.Source = null,
    transaction_start: ?Clock.Instant = null,
    /// Capability for planning is distinct from an execution-owned stamp.
    /// A prepared plan must never retain another transaction's write version.
    write_version: ?u64 = null,
    /// Value-owned by this statement/cursor. Child adapters copy it unchanged.
    statement_clock: ?Clock.View = null,
    /// Immutable typed precision slots borrowed from the result/cursor owner.
    /// A child adapter preserves this address; it must never cache it in plans.
    clock_values: ?*const Clock.Frame = null,
    error_context: ?*@import("errors.zig").Context = null,
    /// Execution-local only: never store this owner in an immutable plan.
    regex_execution: ?*@import("regex_execution.zig") = null,
    /// Native scalar callbacks cannot suspend/yield or perform provider I/O.
    /// Carry an explicit context so lowering can change Backend.ptr safely.
    scalar_control: ?struct { ptr: ?*anyopaque, checkpoint: *const fn (?*anyopaque) anyerror!void } = null,
    supports_search_relations: bool = false,
    supports_graph_relations: bool = false,
    /// The DDL owner captures native placement and connection lifetime.
    supports_native_relation_lifetimes: bool = false,
    /// The DDL owner can atomically publish an enrolled physical table.
    supports_managed_table_enrollment: bool = false,
    supports_native_partition_membership: bool = false,
    /// Captured connection identity for relation namespace lookup only.
    temporary_relation_owner: ?@import("../common/relation_persistence.zig").Owner = null,
    supports_text_predicates: bool = false,
    /// Advisory expression probes with mandatory SQL residual evaluation.
    /// This is an execution optimization, never a readiness/capability proof.
    supports_expression_access_hints: bool = false,
    execution_io: ?std.Io = null,
    spill_manager: ?*@import("spill.zig").Manager = null,
    /// Statement preparation only; native schemas retain owned definitions.
    resolve_declared_types: ?struct { ptr: *anyopaque, resolve: *const fn (*anyopaque, std.mem.Allocator, ast.CreateTable) anyerror!ast.CreateTable } = null,
    /// Carries its own owner because lowering wrappers can replace Backend.ptr.
    prepare_definition_copy: ?struct {
        ptr: *anyopaque,
        prepare: *const fn (*anyopaque, std.mem.Allocator, ast.CreateTable, DefinitionCopyLimits) anyerror!CreateTableDefinition,
    } = null,
    named_type_resolver: ?@import("scalar.zig").NamedTypeResolver = null,
    routine_resolver: ?@import("routine_bindings.zig").Resolver = null,
    procedure_resolver: ?@import("procedure.zig").Resolver = null,
    notice_sink: ?notices.Sink = null,
    sequence_resolver: ?@import("sequence_effects.zig").Resolver = null,
    sequence_provider: ?@import("sequence_effects.zig").Provider = null,
    advisory_provider: ?@import("advisory_effects.zig").Provider = null,
    locking_provider: ?*const @import("locking.zig").Provider = null,
    notification_provider: ?struct {
        ptr: *anyopaque,
        stage: *const fn (*anyopaque, std.mem.Allocator, ast.notifications.Command) anyerror!void,
    } = null,
    decision_provider: ?@import("../functions/decisions.zig").DecisionProvider = null,
    ptr: *anyopaque,
    vtable: *const VTable,
    /// Runtime captures a fresh owner-authorized view for each statement.
    /// Overlay entries carry durable setting identities, never raw names.
    setting_capture: ?struct {
        owner: @import("setting_catalog.zig").Owner,
        scope: @import("setting_catalog.zig").Scope,
        sql_user: ?[]const u8 = null,
        overlay: []const @import("setting_catalog.zig").OverlayEntry = &.{},
        namespace_usage: []const []const u8 = &.{},
        pg_columns: []const @import("setting_catalog.zig").PgColumnInfo = &.{},
        schema_search_path: ?[]const []const u8 = null,
        snapshot_lsn: ?u64 = null,
        transaction_xid: ?u64 = null,
    } = null,
    /// Authorized, immutable settings captured for this exact statement.
    /// Providers must never populate this from pgwire-local string settings.
    settings_view: ?*const @import("setting_catalog.zig").View = null,
    /// Request-owned transport types fill only unconstrained parameters after
    /// SQL inference. They never replace explicit or schema-derived types.
    parameter_fallback_types: []const ?ast.ColumnType = &.{},
    /// Authoritative Parse-time descriptors, including primitive widths and
    /// array element identity. Unlike fallbacks these constrain SQL binding.
    parameter_descriptor_hints: []const @import("scalar.zig").Type = &.{},
    /// Shared precise parameter constraints and execution frame for this
    /// statement, including its lowered/derived/mutation child plans.
    parameter_invocation: ?*@import("parameter_binding.zig").Invocation = null,
    /// Only set when every page belongs to the same retained statement read
    /// view. Catalog revisions and per-page read_index are not such a view.
    pinned_statement_snapshot: bool = false,
    /// Validate execution policy against the complete binding before choosing
    /// a cursor or fallback. Child plans inherit the already validated policy.
    execution_binding_validator: ?struct {
        ptr: *anyopaque,
        validate: *const fn (*anyopaque, std.mem.Allocator, @import("describe.zig").BoundStatement) anyerror!void,
    } = null,
    /// mutate retains predicate-only entries in the same atomic commit.
    predicate_only_mutations: bool = false,
    /// Statement capture range proofs are retained with the subsequent
    /// mutation in one durable transaction. MERGE absence decisions may not
    /// execute through a plain autocommit batch endpoint.
    atomic_statement_read_set: bool = false,
    /// Multiple bounded statement captures share one transaction read set;
    /// each point absence proof is validated with the eventual mutation.
    coordinated_point_reads: bool = false,
    /// Exact secondary-index probes also share that read set, and cannot be
    /// selected while a staged-session overlay requires primary ordering.
    coordinated_index_reads: bool = false,
    /// Every later scan can fork the same owner-issued cut and retain its
    /// route/range proof in the mutation's atomic commit read set.
    dynamic_statement_read_set: bool = false,

    /// Capture once at execution admission. Describe never calls this method.
    /// Ingress pins before selecting a cursor or materializing fallback.
    pub fn pinStatementClock(self: Backend) !Backend {
        var pinned = self;
        if (self.statement_clock) |view| {
            try view.validate();
            if (self.clock_values) |frame| if (!frame.matches(view)) return error.InvalidTransactionClock;
            if (self.transaction_start) |start| {
                if (start.micros != view.transaction.micros) return error.InvalidTransactionClock;
            }
            return pinned;
        }
        if (self.clock_values != null) return error.InvalidTransactionClock;
        const source = self.clock_source orelse if (self.execution_io) |io| Clock.Source{ .io = io } else {
            if (self.transaction_start != null) return error.SqlClockUnavailable;
            return pinned;
        };
        pinned.statement_clock = try Clock.View.capture(source, self.transaction_start);
        return pinned;
    }

    pub fn captureSettings(self: Backend, alloc: std.mem.Allocator) !?@import("setting_catalog.zig").View {
        const capture = self.setting_capture orelse return null;
        var view = try @import("setting_catalog.zig").View.capture(alloc, capture.owner, capture.scope, capture.overlay);
        errdefer view.deinit();
        try view.pinSqlUser(capture.sql_user);
        if (capture.schema_search_path) |names| try view.setSchemaSearchPath(names);
        try view.capturePgCatalog(capture.namespace_usage, capture.pg_columns);
        view.snapshot_lsn = capture.snapshot_lsn;
        view.transaction_xid = capture.transaction_xid;
        return view;
    }

    pub const VTable = struct {
        resolve_read: ?*const fn (*anyopaque, std.mem.Allocator, ast.Name) anyerror!ReadRelation = null,
        /// Native opaque identity, generated once before mutation admission.
        /// Providers without this capability require an explicit _id.
        generate_row_id: ?*const fn (*anyopaque, std.mem.Allocator) anyerror![]const u8 = null,
        resolve_conflict_owners: ?*const fn (*anyopaque, std.mem.Allocator, std.mem.Allocator, Table, ConflictTarget, []const Mutation) anyerror![]const ConflictOwner = null,
        // All returned data belongs to the supplied allocator. Scans receive
        // a short-lived page arena, not the retained statement result arena.
        resolve: *const fn (*anyopaque, std.mem.Allocator, ast.Name, Action) anyerror!Table,
        resolve_graph: ?*const fn (*anyopaque, std.mem.Allocator, ast.GraphTable) anyerror!Table = null,
        scan: *const fn (*anyopaque, std.mem.Allocator, Table, Scan) anyerror!Page,
        /// null means this provider cannot retain a statement snapshot. Never
        /// substitute a collection of independently refreshed shard pages.
        /// Allows order negotiation before rows are pulled. Ordinary backends
        /// need not open speculative scans merely to decline an ordering.
        supports_scan_order: bool = false,
        open_scan: ?*const fn (*anyopaque, std.mem.Allocator, Table, Scan) anyerror!?Cursor = null,
        /// Fresh authority/source/coverage proofs belong to the provider. The
        /// SQL engine binds a strict recipe and retains projection, HAVING,
        /// ordering, limits and exact native reducer semantics.
        aggregate_partials: ?*const fn (*anyopaque, std.mem.Allocator, Table, @import("aggregate_materialization.zig").Recipe) anyerror!?AggregatePartialCursor = null,
        open_statement: ?*const fn (*anyopaque, std.mem.Allocator, []const StatementScan) anyerror!StatementRead = null,
        /// Metadata-only planning port: never open/pull cursors, execute search,
        /// activate tracking, publish state or sample rows to obtain estimates.
        /// Return one entry per input; absent metadata stays null.
        estimate_scans: ?*const fn (*anyopaque, std.mem.Allocator, []const StatementScan) anyerror![]const ScanEstimate = null,
        // The mutation allocator is a call-scoped arena. Providers must copy
        // any data retained after return into their own durable/session owner.
        // Exactly one atomic commit, retaining all schema/row-version fences.
        // An ambiguous outcome is propagated, never replayed by SQL.
        /// First allocator owns commit-scoped wire buffers; the second is a
        /// reclaiming, budgeted backing allocator for nested temporary regions.
        /// Borrowed scratch must never escape the mutation call.
        mutate: *const fn (*anyopaque, std.mem.Allocator, std.mem.Allocator, Table, []const Mutation) anyerror!MutationOutcome,
        /// Commit the exact images returned by prepare_mutations without
        /// applying defaults/generated values a second time. Required when
        /// SQL exposes a prepared postimage through RETURNING.
        mutate_prepared: ?*const fn (*anyopaque, std.mem.Allocator, std.mem.Allocator, Table, []const Mutation) anyerror!MutationOutcome = null,
        /// Native deterministic defaults/generated/check preparation under the
        /// bound schema epoch. No writes occur. Mutation consumes these exact
        /// normalized values; SQL must never guess postimages or read them back
        /// after commit. Returned rows preserve key/version/order/deletion.
        open_mutation_preparation: ?*const fn (*anyopaque, std.mem.Allocator, Table, []const u8, bool) anyerror!MutationPreparation = null,
        prepare_mutations: ?*const fn (*anyopaque, std.mem.Allocator, Table, []const Mutation) anyerror![]const Mutation = null,
        /// Return only owner-assigned revisions in input order.
        assign_document_revisions: ?*const fn (*anyopaque, std.mem.Allocator, Table, []const Mutation, []?DocumentRevision) anyerror!void = null,
        checkpoint: *const fn (*anyopaque) anyerror!void,
        /// Native authority owns atomic existence checks and durable catalog
        /// publication. SQL must never emulate DDL with read-then-write.
        ddl: ?*const fn (*anyopaque, DdlAllocators, Ddl) anyerror!DdlOutcome = null,
    };

    pub fn resolveRead(self: Backend, a: std.mem.Allocator, name: ast.Name) !ReadRelation {
        if (self.prepared_read) |prepared| {
            if (std.mem.eql(u8, prepared.name.table, name.table) and
                std.mem.eql(u8, prepared.name.namespace orelse "", name.namespace orelse "") and
                std.mem.eql(u8, prepared.name.database orelse "", name.database orelse ""))
                return prepared.relation;
        }
        if (self.vtable.resolve_read) |resolve| return resolve(self.ptr, a, name);
        return .{ .table = try self.vtable.resolve(self.ptr, a, name, .read) };
    }
};

test "SQL row cells distinguish absent SQL NULL and JSON null and reject invalid flags" {
    const alloc = std.testing.allocator;
    var object: std.json.ObjectMap = .empty;
    defer object.deinit(alloc);
    try object.put(alloc, "j", .null);
    try object.put(alloc, "n", .null);
    try object.put(alloc, "i", .{ .integer = 7 });
    var row: Row = .{ .id = "identity", .version = 1, .value = .{ .object = object }, .sql_nulls = &.{ false, true, false } };
    try std.testing.expect(!(try row.cell("j")).sql_null);
    try std.testing.expect((try row.cell("n")).sql_null);
    try std.testing.expect((try row.cell("missing")).sql_null);
    try std.testing.expectEqualStrings("identity", (try row.cell("_id")).value.string);
    row.sql_nulls = &.{true};
    try std.testing.expectError(error.InvalidSqlBackendResponse, row.cell("j"));
    row.sql_nulls = &.{ false, true, true };
    try std.testing.expectError(error.InvalidSqlBackendResponse, row.cell("i"));
}

test "SQL typed rows own arrays without conflating JSON null or array null elements" {
    const scalar = @import("scalar.zig");
    const arrays = @import("array/value.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var dimensions = [_]arrays.Dimension{.{ .length = 2, .lower = -3 }};
    var elements = [_]scalar.Datum{ scalar.Datum.json(.{ .integer = 9007199254740993 }), .{} };
    var array = try arrays.Value.init(.int64, &dimensions, &elements, .{});
    const layout = try Row.TypedLayout.init(a, &.{ "array", "json", "null" });
    var row = try Row.fromDatums(a, "row", layout, &.{ scalar.Datum.typedArray(&array), scalar.Datum.json(.null), .{} });
    dimensions[0].lower = 1;
    elements[0].value = .{ .integer = 0 };
    const cell = try row.cell("array");
    try std.testing.expect(!cell.sql_null);
    try std.testing.expectEqual(@as(i32, -3), cell.array.?.dimensions[0].lower);
    try std.testing.expectEqual(@as(i64, 9007199254740993), cell.array.?.flatCell(0).value.integer);
    try std.testing.expect(cell.array.?.flatCell(1).sql_null);
    try std.testing.expect(!(try row.cell("json")).sql_null);
    try std.testing.expect((try row.cell("null")).sql_null);
    try std.testing.expect((try row.cell("missing")).sql_null);
    try std.testing.expectError(error.InvalidSqlBackendResponse, Row.TypedLayout.init(a, &.{ "x", "x" }));
    try std.testing.expectError(error.InvalidSqlBackendResponse, Row.fromDatums(a, "", layout, &.{}));
    row.sql_nulls = &.{ false, false, true };
    try std.testing.expectError(error.InvalidSqlBackendResponse, row.cell("array"));
    row.sql_nulls = null;
    row.typed_cells.?.values = &.{};
    try std.testing.expectError(error.InvalidSqlBackendResponse, row.cell("array"));
}

test "SQL native column pages preserve selection JSON null and validate schema width" {
    const Datum = @import("scalar.zig").Datum;
    const values = [_]Datum{ Datum.json(.{ .integer = 9007199254740993 }), .{}, Datum.json(.null) };
    const vectors = [_][]const Datum{&values};
    const batch: @import("execution_batch.zig").Batch = .{ .vectors = .{ .values = &vectors, .count = 3 } };
    var page: ColumnPage = .{ .native = .{ .values = &batch, .names = &.{"literal.name"} }, .selection = &.{ 2, 0, 1 } };
    try page.validate();
    const json_null = try page.cell(std.testing.allocator, 0, "literal.name");
    try std.testing.expect(!json_null.sql_null and json_null.value == .null);
    try std.testing.expectEqual(@as(i64, 9007199254740993), (try page.cell(std.testing.allocator, 1, "literal.name")).value.integer);
    try std.testing.expect((try page.cell(std.testing.allocator, 2, "literal.name")).sql_null);
    page.selection = &.{3};
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validate());
    page.selection = &.{0};
    page.native.?.names = &.{};
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validate());
}

test "SQL typed array column adapters preserve dimensions and owned index continuation" {
    const scalar = @import("scalar.zig");
    const arrays = @import("array/value.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const dimensions = [_]arrays.Dimension{.{ .length = 2, .lower = -3 }};
    const elements = [_]scalar.Datum{ scalar.Datum.json(.{ .integer = 9007199254740993 }), .{} };
    var array = try arrays.Value.init(.int64, &dimensions, &elements, .{});
    const cells = [_]scalar.Datum{scalar.Datum.typedArray(&array)};
    const rows = [_][]const scalar.Datum{&cells};
    const source: @import("execution_batch.zig").Batch = .{ .rows = &rows };
    const page: ColumnPage = .{ .native = .{ .values = &source, .names = &.{"a"} }, .selection = &.{0} };
    const definitions = [_]scalar.Column{.{ .name = "a", .type = .array, .element_type = .int64 }};
    const adapter: @import("execution_batch.zig").Batch = .{ .columns = .{ .page = page, .definitions = &definitions } };
    const cell = try adapter.cell(a, 0, 0);
    try std.testing.expectEqual(@as(i32, -3), cell.array.?.dimensions[0].lower);
    try std.testing.expectEqual(@as(i64, 9007199254740993), cell.array.?.flatCell(0).value.integer);
    try std.testing.expect(cell.array.?.flatCell(1).sql_null);
    var cursor = [_]u8{ 'n', 'e', 'x', 't' };
    var row = try Row.fromDatums(a, "row", try Row.TypedLayout.init(a, &.{"a"}), &cells);
    row.index_cursor = &cursor;
    const owned = try row.cloneOwned(a);
    @memset(&cursor, 'x');
    try std.testing.expectEqualStrings("next", owned.index_cursor.?);
    try std.testing.expectEqual(@as(i32, -3), (try owned.cell("a")).array.?.dimensions[0].lower);
}

test "lake SQL decimal columns distinguish declared NUMERIC from exact string reads" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const rowsource = @import("../storage/rowsource/types.zig");
    const page: ColumnPage = .{ .batch = .{ .snapshot = .{ .table_id = "t", .snapshot_id = "s" }, .row_refs = &.{.{ .relational_key = "a" }}, .columns = &.{rowsource.ColumnVector{ .name = "n", .values = .{ .decimal128 = .{ .values = &.{9007199254740993125}, .precision = 22, .scale = 3 } } }} }, .selection = &.{0} };
    const raw = try page.cell(a, 0, "n");
    try std.testing.expectEqualStrings("9007199254740993.125", raw.value.string);
    const native = try page.typedCell(a, 0, "n", true);
    try std.testing.expect(native.numeric != null);
    var context: @import("numeric/value.zig").Context = .{ .alloc = a };
    try std.testing.expectEqualStrings(raw.value.string, try @import("numeric/value.zig").format(&context, native.numeric.?.*));
}

test "SQL durable planner sketches merge duplicate keys nulls widths and bounded heavy frequencies" {
    const a = std.testing.allocator;
    var full: StatisticsSketch = .{};
    var left: StatisticsSketch = .{};
    var right: StatisticsSketch = .{};
    for (0..20000) |i| {
        const value = @import("scalar.zig").Datum.fromJson(if (i % 5 == 0) .null else .{ .integer = if (i < 10000) 7 else @intCast(i) });
        try full.add(value, 8);
        if (i < 10000) try left.add(value, 8) else try right.add(value, 8);
    }
    left.merge(right);
    try std.testing.expectEqualDeep(full.registers, left.registers);
    try std.testing.expectEqual(full.rows, left.rows);
    const roundtrip = try StatisticsSketch.decode(&left.encode());
    try std.testing.expectEqualDeep(left, roundtrip);
    const estimate = try left.estimate(a, "key");
    defer a.free(estimate.frequencies);
    try std.testing.expectEqual(@as(?u64, 20000), estimate.population_rows);
    try std.testing.expectEqual(@as(?u64, 16000), estimate.non_null_rows);
    try std.testing.expect(estimate.distinct_count.? > 5000 and estimate.distinct_count.? < 12000);
    try std.testing.expectEqual(@as(?u32, 7), estimate.average_bytes);
    try std.testing.expectEqual(@as(?i64, 7), estimate.min_integer);
    try std.testing.expectEqual(@as(?i64, 19999), estimate.max_integer);
    for (estimate.frequencies) |frequency| try std.testing.expect(frequency.rows <= 8000);
    var malformed = left.encode();
    malformed[48] = 60;
    try std.testing.expectError(error.InvalidSqlBackendResponse, StatisticsSketch.decode(&malformed));
}

test "SQL view temporal domain signatures distinguish every scalar kind and normalize timestamptz" {
    const a = std.testing.allocator;
    const old: Column = .{ .name = "v", .path = "v", .type = .datetime };
    var historical = std.crypto.hash.sha2.Sha256.init(.{});
    historical.update("antfly:sql-column-domain:v1\x00");
    historical.update("{\"kind\":\"datetime\",\"identity\":null,\"numeric_modifier\":null}");
    const frozen = historical.finalResult();
    try std.testing.expectEqualSlices(u8, &frozen, &try old.identitySignature(a));
    var explicit = old;
    explicit.temporal_kind = .timestamp_tz;
    try std.testing.expectEqualSlices(u8, &frozen, &try explicit.identitySignature(a));
    const kinds = [_]@import("temporal/value.zig").Kind{ .date, .time, .time_tz, .timestamp, .timestamp_tz, .interval };
    for (kinds) |left| for (kinds) |right| {
        var one = old;
        one.temporal_kind = left;
        var two = old;
        two.temporal_kind = right;
        try std.testing.expectEqual(left == right, std.mem.eql(u8, &try one.identitySignature(a), &try two.identitySignature(a)));
    };
    explicit.type = .string;
    try std.testing.expectError(error.InvalidSqlBackendResponse, explicit.identitySignature(a));
}

test "SQL system column updates enforce envelope ownership while insert identities remain readable" {
    const table: Table = .{ .id = 7, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = &.{.{ .name = "title", .path = "title", .type = .string }} };
    try std.testing.expectError(error.SqlSystemColumnWrite, table.updateTarget("_id"));
    try std.testing.expectError(error.SqlSystemColumnWrite, table.updateTarget("_version"));
    try std.testing.expectEqual(ast.ColumnType.string, (try table.updateTarget("title")).type);
    try std.testing.expectEqual(ast.ColumnType.json, (try table.updateTarget("_doc")).type);
    try std.testing.expectEqual(ast.ColumnType.string, (try table.column("_id")).type);
    const diagnostic = @import("errors.zig").describe(error.SqlSystemColumnWrite);
    try std.testing.expectEqualStrings("428C9", diagnostic.code);
}

test "SQL view domain signatures allocate no heap across wide dependency sets" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const columns = [_]Column{
        .{ .name = "i", .path = "i", .type = .integer },
        .{ .name = "n", .path = "n", .type = .number, .element_type = .numeric, .numeric_modifier = .{ .precision = 38, .scale = 12 } },
        .{ .name = "a", .path = "a", .type = .array, .element_type = .text },
        .{ .name = "d", .path = "d", .type = .datetime, .temporal_kind = .date },
    };
    for (0..512) |_| for (columns) |column| {
        _ = try column.identitySignature(failing.allocator());
    };
    try std.testing.expectEqual(@as(usize, 0), failing.alloc_index);
}

test "SQL certified aggregate arguments require aligned negotiated reducer slots" {
    const rows = [_]Row{.{ .id = "r", .version = 0, .value = .null }};
    const inputs = [_]?AggregateInput{.{ .slot = 0, .value = 7 }};
    var page: Page = .{ .rows = &rows, .multiplicities = &.{1}, .aggregate_slots = &.{0}, .aggregate_inputs = &inputs };
    try page.validateWeights();
    const cloned = (try page.cloneAggregateInputs(std.testing.allocator)).?;
    defer std.testing.allocator.free(cloned);
    try std.testing.expectEqualDeep(inputs[0], cloned[0]);
    page.aggregate_slots = null;
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    page.aggregate_slots = &.{ 0, 1 };
    try page.validateWeights();
    page.aggregate_slots = &.{1};
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    page.aggregate_slots = &.{0};
    page.aggregate_inputs = &.{};
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    page.aggregate_inputs = &inputs;
    page.multiplicities = null;
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
}

test "SQL bitmap aggregate pages own cloned words and reject invalid supports" {
    const a = std.testing.allocator;
    var words = [_]u64{0b10101};
    var inputs = [_]?AggregateInput{.{ .slot = 0, .support = .{ .value = .{ .low = -1, .words = &words }, .offset = 10000000000 } }};
    const rows = [_]Row{.{ .id = "r", .version = 0, .value = .null }};
    const page: Page = .{ .rows = &rows, .multiplicities = &.{1}, .aggregate_slots = &.{0}, .aggregate_inputs = &inputs };
    try page.validateWeights();
    const cloned = (try page.cloneAggregateInputs(a)).?;
    defer a.free(cloned);
    defer a.free(cloned[0].?.support.?.value.words);
    words[0] = 0;
    try std.testing.expectEqual(@as(u64, 0b10101), cloned[0].?.support.?.value.words[0]);
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    words[0] = 3;
    inputs[0].?.support.?.value.low = std.math.maxInt(i64);
    inputs[0].?.support.?.offset = 0;
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
}

fn cloneBitmapInputs(a: std.mem.Allocator) !void {
    const inputs = [_]?AggregateInput{
        .{ .slot = 0, .support = .{ .value = .{ .words = &.{ 1, 3 } } } },
        null,
        .{ .slot = 0, .support = .{ .value = .{ .words = &.{5} } } },
    };
    const page: Page = .{ .rows = &.{}, .aggregate_inputs = &inputs };
    const cloned = (try page.cloneAggregateInputs(a)).?;
    defer a.free(cloned);
    defer for (cloned) |input| if (input) |argument| a.free(argument.support.?.value.words);
    for (inputs, cloned) |input, copy| try std.testing.expectEqualDeep(input, copy);
}

test "SQL bitmap page clones release partially initialized arguments" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, cloneBitmapInputs, .{});
}

fn cloneStatisticBatch(a: std.mem.Allocator) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const big = try Count.parse(arena.allocator(), "1000000000000000000000000000000");
    var words = [_]u64{5};
    const Argument = @import("cypher").statistic.Argument;
    const arguments = [_]Argument{
        .{ .slot = 1, .value = 3, .weight = big, .extra = .{ .value = 4, .weight = big } },
        .{ .slot = 7, .support = .{ .value = .{ .words = &words } } },
    };
    const inputs = [_]?AggregateInput{.{ .batch = &arguments }};
    const rows = [_]Row{.{ .id = "r", .version = 0, .value = .null }};
    var page: Page = .{ .rows = &rows, .multiplicities = &.{1}, .aggregate_slots = &.{ 1, 7 }, .aggregate_inputs = &inputs };
    try page.validateWeights();
    const cloned = (try page.cloneAggregateInputs(a)).?;
    defer a.free(cloned);
    defer cloned[0].?.deinitOwned(a);
    words[0] = 0;
    try std.testing.expectEqual(@as(u64, 5), cloned[0].?.batch[1].support.?.value.words[0]);
    try std.testing.expectEqual(std.math.Order.eq, cloned[0].?.batch[0].weight.order(big));
    page.aggregate_slots = &.{1};
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
}

test "SQL statistic batches deeply own promoted weights and bitmap arguments" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, cloneStatisticBatch, .{});
}

test "SQL statistic batches reject duplicate slots and malformed bin/support payloads" {
    const Argument = @import("cypher").statistic.Argument;
    var arguments = [_]Argument{ .{ .slot = 0 }, .{ .slot = 0 } };
    const inputs = [_]?AggregateInput{.{ .batch = &arguments }};
    const rows = [_]Row{.{ .id = "r", .version = 0, .value = .null }};
    const page: Page = .{ .rows = &rows, .multiplicities = &.{1}, .aggregate_slots = &.{ 0, 1 }, .aggregate_inputs = &inputs };
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    arguments[1].slot = 1;
    try page.validateWeights();
    arguments[1].extra = .{ .value = 1, .weight = Count.init(0) };
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    arguments[1].extra = .{ .value = 1, .weight = Count.one };
    arguments[1].support = .{ .value = .{ .words = &.{1} } };
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    arguments[1].extra = null;
    arguments[1].support.?.value.words = &.{0};
    try std.testing.expectError(error.InvalidSqlBackendResponse, page.validateWeights());
    arguments[1].support.?.value.words = &.{1};
    try page.validateWeights();
}

pub const PartitionFamily = struct {
    parent_guard: @import("../system_catalog/domain.zig").RelationMutationGuard,
    descriptor: @import("../system_catalog/table_partitions.zig").Descriptor,
    leaves: []const Table,

    pub fn validate(self: PartitionFamily) !void {
        try self.descriptor.validate();
        try self.parent_guard.validate();
        if (self.parent_guard.hasDefinitionIntent() or self.parent_guard.owner.kind != .table or
            self.parent_guard.owner.table_id != self.descriptor.parent.table_id or
            self.parent_guard.owner.schema_version != self.descriptor.parent.schema_version or
            self.leaves.len != self.descriptor.members.len) return error.PartitionCatalogChanged;
        const descriptor_digest = try self.descriptor.digest();
        const policy_digest = try self.descriptor.policy.digest();
        for (self.leaves, self.descriptor.members) |member_table, member| {
            if (member_table.id != member.relation.table_id or member_table.schema_version != member.relation.schema_version or member_table.partition_family != null) return error.PartitionCatalogChanged;
            const parent = member_table.partition_parent orelse return error.PartitionCatalogChanged;
            if (parent.id != self.descriptor.parent.table_id or parent.schema_version != self.descriptor.parent.schema_version or parent.partition_family != null or parent.partition_parent != null or parent.partition_route != null) return error.PartitionCatalogChanged;
            const guard = member_table.partition_guard orelse return error.PartitionCatalogChanged;
            try guard.validate();
            if (guard.hasDefinitionIntent() or !guard.owner.eql(self.parent_guard.owner) or
                !std.mem.eql(u8, &guard.incarnation, &self.parent_guard.incarnation) or
                !std.mem.eql(u8, guard.target.database, self.parent_guard.target.database) or
                !std.mem.eql(u8, guard.target.namespace, self.parent_guard.target.namespace) or
                !std.mem.eql(u8, guard.target.name, self.parent_guard.target.name) or
                !std.mem.eql(u8, guard.logical_table, self.parent_guard.logical_table)) return error.PartitionCatalogChanged;
            const route = member_table.partition_route orelse return error.PartitionCatalogChanged;
            const expected: @import("../system_catalog/table_partitions.zig").Route = .{ .parent_id = self.descriptor.parent.table_id, .parent_revision = self.descriptor.revision, .parent_descriptor = descriptor_digest, .child_id = member.relation.table_id, .child_schema_version = member.relation.schema_version, .membership_generation = member.membership_generation, .policy = policy_digest, .inherited = try @import("../system_catalog/table_partitions.zig").inheritanceDigest(member.inherited) };
            if (!std.meta.eql(route, expected)) return error.PartitionCatalogChanged;
        }
    }
    pub fn leaf(self: PartitionFamily, id: u64) !Table {
        for (self.leaves) |value| if (value.id == id) return value;
        return error.PartitionCatalogChanged;
    }
};
