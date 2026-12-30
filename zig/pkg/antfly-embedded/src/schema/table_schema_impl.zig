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
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const schema_regex = @import("antfly_regex");
const geo_mod = @import("../search/geo.zig");
const storage_schema = @import("../storage/schema.zig");
const named_layouts = @import("../common/sql_named_type_layout.zig");

// The public vocabulary belongs to OpenAPI. storage/schema.zig separately
// owns the explicitly tagged durable representation.
pub const StorageMode = @import("antfly_schema_openapi").TableStorageMode;
const relational_wire = @import("antfly_schema_openapi");
const relational_native = @import("../storage/relational_index.zig");

fn validateIndexPredicate(condition: relational_wire.RelationalIndexPredicate) !void {
    if (condition.constant != null) {
        if (condition.column != null or condition.op != null or condition.value != .absent or condition.collation != null)
            return error.InvalidSchemaUpdateRequest;
    } else {
        const column = condition.column orelse return error.InvalidSchemaUpdateRequest;
        if (column.len == 0 or condition.op == null) return error.InvalidSchemaUpdateRequest;
        if (condition.collation) |collation| if (collation.len == 0) return error.InvalidSchemaUpdateRequest;
    }
}

fn indexPredicate(alloc: std.mem.Allocator, condition: relational_wire.RelationalIndexPredicate) !relational_native.UniquePredicate {
    try validateIndexPredicate(condition);
    return .{
        .constant = condition.constant,
        .field = condition.column orelse "",
        .op = TableSchema.nativeEnum(relational_native.RelationalCheckOp, condition.op orelse .eq),
        .value_json = if (condition.value.valueOrNull()) |value| try std.json.Stringify.valueAlloc(alloc, value, .{}) else null,
        .collation = condition.collation,
    };
}

pub const TableSchema = struct {
    document_sql_columns: ?std.json.Parsed([]const @import("document_sql_columns.zig").Column) = null,
    sql_view_requirements: ?std.json.Parsed([]const @import("sql_view_requirements.zig").Declaration) = null,
    sql_triggers: ?std.json.Parsed(@import("../system_catalog/triggers.zig").State) = null,
    sql_partition: ?std.json.Parsed(@import("../system_catalog/table_partitions.zig").State) = null,
    version: u32 = 0,
    column_lineage: u32 = 0,
    storage_mode: StorageMode = .document,
    replica_identity: ?enum { default, full } = null,
    external_base_source: ?@import("../serverless/external_source/schema_binding.zig").OwnedExternalTableBinding = null,
    default_type: []const u8 = "",
    ttl_duration_ns: u64 = 0,
    ttl_field: []const u8 = "_timestamp",
    enforce_types: bool = false,
    document_schemas: []DocumentSchema = &.{},
    dynamic_templates: []DynamicTemplate = &.{},
    index_sort: []IndexSortField = &.{},
    relational_indexes: ?std.json.Parsed([]const relational_wire.RelationalIndexDefinition) = null,
    checks: ?std.json.Parsed([]const relational_wire.RelationalCheckConstraint) = null,
    unique_constraints: ?std.json.Parsed([]const relational_wire.RelationalUniqueConstraint) = null,
    foreign_keys: ?std.json.Parsed([]const relational_wire.RelationalForeignKeyConstraint) = null,
    column_defaults: ?std.json.Parsed(std.json.Value) = null,
    generated_columns: ?std.json.Parsed(std.json.Value) = null,
    named_types: ?named_layouts.Registry = null,

    pub fn hasDocumentSqlDeclarations(self: TableSchema) bool {
        return (if (self.document_sql_columns) |columns| columns.value.len != 0 else false) or
            (if (self.sql_view_requirements) |requirements| requirements.value.len != 0 else false);
    }

    pub fn deinit(self: *TableSchema, alloc: std.mem.Allocator) void {
        if (self.document_sql_columns) |*columns| columns.deinit();
        if (self.sql_view_requirements) |*requirements| requirements.deinit();
        if (self.sql_triggers) |*state| state.deinit();
        if (self.sql_partition) |*state| state.deinit();
        if (self.external_base_source) |*source| source.deinit(alloc);
        if (self.relational_indexes) |*indexes| indexes.deinit();
        if (self.checks) |*checks| checks.deinit();
        if (self.unique_constraints) |*constraints| constraints.deinit();
        if (self.foreign_keys) |*constraints| constraints.deinit();
        if (self.column_defaults) |*expressions| expressions.deinit();
        if (self.generated_columns) |*expressions| expressions.deinit();
        if (self.named_types) |*registry| registry.deinit();
        alloc.free(self.default_type);
        alloc.free(self.ttl_field);
        for (self.document_schemas) |*document_schema| document_schema.deinit(alloc);
        if (self.document_schemas.len > 0) alloc.free(self.document_schemas);
        for (self.dynamic_templates) |*dynamic_template| dynamic_template.deinit(alloc);
        if (self.dynamic_templates.len > 0) alloc.free(self.dynamic_templates);
        for (self.index_sort) |*field| field.deinit(alloc);
        if (self.index_sort.len > 0) alloc.free(self.index_sort);
        self.* = undefined;
    }

    /// Borrow definition strings from this schema and allocate only the
    /// binding arrays in a caller-owned preparation arena. Wire enum ordinals
    /// are deliberately not used as native/durable tags.
    pub fn relationalUniqueDefinitions(self: TableSchema, alloc: std.mem.Allocator) ![]const relational_native.UniqueConstraint {
        const declarations = self.unique_constraints orelse return &.{};
        const definitions = try alloc.alloc(relational_native.UniqueConstraint, declarations.value.len);
        for (declarations.value, definitions) |declaration, *definition| {
            const wire_keys: []const relational_wire.RelationalIndexKey = declaration.keys orelse &.{};
            const keys = try alloc.alloc(relational_native.RelationalIndexKey, wire_keys.len);
            for (wire_keys, keys) |wire, *key| key.* = .{
                .column = wire.column orelse "",
                .expression_json = if (wire.expression) |expression| try std.json.Stringify.valueAlloc(alloc, expression, .{ .emit_null_optional_fields = false }) else null,
                .result_type = if (wire.result_type) |kind| nativeEnum(storage_schema.RelationalColumnType, kind) else null,
                .collation = wire.collation,
            };
            const conditions: []const relational_wire.RelationalIndexPredicate = declaration.where orelse &.{};
            const where = try alloc.alloc(relational_native.UniquePredicate, conditions.len);
            for (conditions, where) |condition, *target| target.* = try indexPredicate(alloc, condition);
            definition.* = .{
                .name = declaration.name,
                .columns = declaration.columns orelse &.{},
                .keys = keys,
                .where = where,
                .include_columns = declaration.include_columns orelse &.{},
                .without_overlaps_column = declaration.without_overlaps_column,
                .nulls_not_distinct = declaration.nulls_not_distinct orelse false,
                .deferrable = declaration.deferrable orelse false,
                .timing = nativeEnum(relational_native.ForeignKeyTiming, declaration.timing orelse .immediate),
                .validation_state = .unvalidated,
            };
        }
        return definitions;
    }

    pub fn relationalForeignKeyDefinitions(self: TableSchema, alloc: std.mem.Allocator) ![]const relational_native.ForeignKey {
        const declarations = self.foreign_keys orelse return &.{};
        const definitions = try alloc.alloc(relational_native.ForeignKey, declarations.value.len);
        for (declarations.value, definitions) |declaration, *definition| definition.* = .{
            .not_valid = declaration.not_valid orelse false,
            .name = declaration.name,
            .child_columns = declaration.child_columns,
            .parent_table = declaration.parent_table,
            .parent_columns = declaration.parent_columns,
            .on_delete = nativeEnum(relational_native.ForeignKeyAction, declaration.on_delete orelse .restrict),
            .on_update = nativeEnum(relational_native.ForeignKeyAction, declaration.on_update orelse .restrict),
            .timing = nativeEnum(relational_native.ForeignKeyTiming, declaration.timing orelse .immediate),
            .match = nativeEnum(relational_native.ForeignKeyMatch, declaration.match orelse .simple),
            .deferrable = declaration.deferrable orelse false,
            .validation_state = .unvalidated,
        };
        return definitions;
    }

    fn nativeEnum(comptime T: type, wire: anytype) T {
        inline for (@typeInfo(T).@"enum".field_names) |reflected_name| if (std.mem.eql(u8, @tagName(wire), reflected_name)) return @field(T, reflected_name);
        unreachable;
    }

    pub fn coveringConstraintCount(self: TableSchema) usize {
        var count: usize = 0;
        if (self.unique_constraints) |constraints| for (constraints.value) |constraint| {
            const includes: []const []const u8 = constraint.include_columns orelse &.{};
            if (includes.len != 0) count += 1;
        };
        return count;
    }

    pub fn relationalIndexDefinitions(self: TableSchema, alloc: std.mem.Allocator) !?[]const relational_native.RelationalIndexDefinition {
        const declarations = if (self.relational_indexes) |indexes| indexes.value else &.{};
        const covering = self.coveringConstraintCount();
        if (self.relational_indexes == null and covering == 0) return null;
        const definitions = try alloc.alloc(relational_native.RelationalIndexDefinition, declarations.len + covering);
        for (declarations, definitions[0..declarations.len]) |declaration, *definition| {
            const keys = try alloc.alloc(relational_native.RelationalIndexKey, declaration.keys.len);
            for (declaration.keys, keys) |wire, *key| key.* = .{
                .column = wire.column orelse "",
                .expression_json = if (wire.expression) |expression| try std.json.Stringify.valueAlloc(alloc, expression, .{ .emit_null_optional_fields = false }) else null,
                .result_type = if (wire.result_type) |kind| nativeEnum(storage_schema.RelationalColumnType, kind) else null,
                .collation = wire.collation,
                .direction = switch (wire.direction orelse .asc) {
                    .asc => .asc,
                    .desc => .desc,
                },
                .nulls = switch (wire.nulls orelse .default) {
                    .default => .default,
                    .first => .first,
                    .last => .last,
                },
            };
            const conditions: []const relational_wire.RelationalIndexPredicate = declaration.where orelse &.{};
            const where = try alloc.alloc(relational_native.UniquePredicate, conditions.len);
            for (conditions, where) |condition, *target| target.* = try indexPredicate(alloc, condition);
            definition.* = .{ .name = declaration.name, .keys = keys, .include_columns = declaration.include_columns orelse &.{}, .where = where, .owner_kind = .table, .owner_name = relational_native.relational_table_index_owner_name, .access_method = .ordered_tuple };
        }
        // The constraint is the one catalog owner. Derive its physical access
        // path from the same immutable declaration instead of publishing an
        // independently mutable, same-named SQL index. Integrity generations
        // compare only keys; cover generations also bind payload semantics.
        var next = declarations.len;
        if (self.unique_constraints) |constraints| for (constraints.value) |constraint| {
            const declared_includes = constraint.include_columns orelse &.{};
            if (declared_includes.len == 0) continue;
            const columns = constraint.columns orelse return error.InvalidSchemaUpdateRequest;
            const keys = try alloc.alloc(relational_native.RelationalIndexKey, columns.len);
            for (columns, keys) |column, *key| key.* = .{ .column = column };
            // PostgreSQL permits repeated INCLUDE columns, including key
            // columns. The physical cover needs each source ordinal once.
            var includes: std.ArrayList([]const u8) = .empty;
            next_include: for (declared_includes) |column| {
                for (columns) |key| if (std.mem.eql(u8, key, column)) continue :next_include;
                for (includes.items) |prior| if (std.mem.eql(u8, prior, column)) continue :next_include;
                try includes.append(alloc, column);
            }
            const conditions: []const relational_wire.RelationalIndexPredicate = constraint.where orelse &.{};
            const where = try alloc.alloc(relational_native.UniquePredicate, conditions.len);
            for (conditions, where) |condition, *target| target.* = try indexPredicate(alloc, condition);
            definitions[next] = .{
                .name = constraint.name,
                .keys = keys,
                .include_columns = try includes.toOwnedSlice(alloc),
                .where = where,
                .owner_kind = .table,
                .owner_name = relational_native.relational_table_index_owner_name,
                .access_method = .ordered_tuple,
            };
            next += 1;
        };
        return definitions;
    }
};

pub const IndexSortField = struct {
    field: []const u8,
    desc: bool = false,

    pub fn deinit(self: *IndexSortField, alloc: std.mem.Allocator) void {
        alloc.free(self.field);
        self.* = undefined;
    }
};

pub const DocumentSchema = struct {
    name: []const u8,
    has_named_type_fields: bool = false,
    min_properties: ?u64 = null,
    max_properties: ?u64 = null,
    required_fields: [][]const u8 = &.{},
    include_in_all_fields: [][]const u8 = &.{},
    properties: []DocumentProperty = &.{},
    pattern_properties: []const PatternProperty = &.{},
    additional_properties_allowed: ?bool = null,
    additional_properties_schema: ?*DocumentProperty = null,
    dynamic_infer_types: bool = false,
    unevaluated_properties_allowed: ?bool = null,
    unevaluated_properties_schema: ?*DocumentProperty = null,
    property_names: ?*DocumentProperty = null,
    dependent_required: []const DependentRequired = &.{},
    dependent_schemas: []const DependentSchema = &.{},
    any_of: []DocumentProperty = &.{},
    one_of: []DocumentProperty = &.{},
    all_of: []DocumentProperty = &.{},
    not_schema: ?*DocumentProperty = null,
    if_schema: ?*DocumentProperty = null,
    then_schema: ?*DocumentProperty = null,
    else_schema: ?*DocumentProperty = null,

    pub fn deinit(self: *DocumentSchema, alloc: std.mem.Allocator) void {
        alloc.free(self.name);
        for (self.required_fields) |field_name| alloc.free(field_name);
        if (self.required_fields.len > 0) alloc.free(self.required_fields);
        for (self.include_in_all_fields) |field_name| alloc.free(field_name);
        if (self.include_in_all_fields.len > 0) alloc.free(self.include_in_all_fields);
        for (self.properties) |*property| property.deinit(alloc);
        if (self.properties.len > 0) alloc.free(self.properties);
        for (self.pattern_properties) |property| {
            var owned = property;
            owned.deinit(alloc);
        }
        if (self.pattern_properties.len > 0) alloc.free(self.pattern_properties);
        if (self.additional_properties_schema) |additional_properties_schema| {
            additional_properties_schema.deinit(alloc);
            alloc.destroy(additional_properties_schema);
        }
        if (self.unevaluated_properties_schema) |unevaluated_properties_schema| {
            unevaluated_properties_schema.deinit(alloc);
            alloc.destroy(unevaluated_properties_schema);
        }
        if (self.property_names) |property_names| {
            property_names.deinit(alloc);
            alloc.destroy(property_names);
        }
        for (self.dependent_required) |dependency| {
            var owned = dependency;
            owned.deinit(alloc);
        }
        if (self.dependent_required.len > 0) alloc.free(self.dependent_required);
        for (self.dependent_schemas) |dependency| {
            var owned = dependency;
            owned.deinit(alloc);
        }
        if (self.dependent_schemas.len > 0) alloc.free(self.dependent_schemas);
        for (self.any_of) |*property| property.deinit(alloc);
        if (self.any_of.len > 0) alloc.free(self.any_of);
        for (self.one_of) |*property| property.deinit(alloc);
        if (self.one_of.len > 0) alloc.free(self.one_of);
        for (self.all_of) |*property| property.deinit(alloc);
        if (self.all_of.len > 0) alloc.free(self.all_of);
        if (self.not_schema) |not_schema| {
            not_schema.deinit(alloc);
            alloc.destroy(not_schema);
        }
        if (self.if_schema) |if_schema| {
            if_schema.deinit(alloc);
            alloc.destroy(if_schema);
        }
        if (self.then_schema) |then_schema| {
            then_schema.deinit(alloc);
            alloc.destroy(then_schema);
        }
        if (self.else_schema) |else_schema| {
            else_schema.deinit(alloc);
            alloc.destroy(else_schema);
        }
        self.* = undefined;
    }
};

pub fn hasDocumentExpressions(schema: TableSchema) bool {
    if (schema.storage_mode != .document) return false;
    return if (schema.generated_columns) |generated| generated.value.array.items.len != 0 else false;
}

pub fn documentPropertiesHaveSqlAliases(properties: []const DocumentProperty) bool {
    for (properties) |property| {
        if (property.sql_column_name != null or documentPropertiesHaveSqlAliases(property.properties)) return true;
    }
    return false;
}

pub const DocumentProperty = struct {
    name: []const u8,
    root_ref: bool = false,
    field_type: ?[]const u8 = null,
    antfly_types: [][]const u8 = &.{},
    antfly_field: ?DynamicTemplate = null,
    analyzer: ?[]const u8 = null,
    antfly_index: ?bool = null,
    integer_only: bool = false,
    format: ?[]const u8 = null,
    sql_column_name: ?[]const u8 = null,
    named_type_id: ?u64 = null,
    enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
    domain_view: ?*const @import("domain_value.zig").View = null,
    sql_type: ?@import("../common/sql_builtin_type.zig").Type = null,
    numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null,
    allows_null: bool = false,
    const_value: ?[]const u8 = null,
    minimum: ?f64 = null,
    minimum_i64: ?i64 = null,
    maximum: ?f64 = null,
    maximum_i64: ?i64 = null,
    exclusive_minimum: ?f64 = null,
    exclusive_minimum_i64: ?i64 = null,
    exclusive_maximum: ?f64 = null,
    exclusive_maximum_i64: ?i64 = null,
    multiple_of: ?f64 = null,
    multiple_of_i64: ?i64 = null,
    numeric_constraints_are_lossless_f64: bool = true,
    numeric_constraints: ?*@import("numeric_constraints.zig").Plan = null,
    min_length: ?u64 = null,
    max_length: ?u64 = null,
    min_properties: ?u64 = null,
    max_properties: ?u64 = null,
    pattern: ?[]const u8 = null,
    min_items: ?u64 = null,
    max_items: ?u64 = null,
    additional_items_allowed: ?bool = null,
    min_contains: ?u64 = null,
    max_contains: ?u64 = null,
    unique_items: bool = false,
    enum_values: [][]const u8 = &.{},
    required_fields: [][]const u8 = &.{},
    include_in_all_fields: [][]const u8 = &.{},
    prefix_items: []DocumentProperty = &.{},
    properties: []DocumentProperty = &.{},
    pattern_properties: []const PatternProperty = &.{},
    additional_properties_allowed: ?bool = null,
    additional_properties_schema: ?*DocumentProperty = null,
    dynamic_infer_types: bool = false,
    unevaluated_properties_allowed: ?bool = null,
    unevaluated_properties_schema: ?*DocumentProperty = null,
    property_names: ?*DocumentProperty = null,
    dependent_required: []const DependentRequired = &.{},
    dependent_schemas: []const DependentSchema = &.{},
    any_of: []DocumentProperty = &.{},
    one_of: []DocumentProperty = &.{},
    all_of: []DocumentProperty = &.{},
    not_schema: ?*DocumentProperty = null,
    if_schema: ?*DocumentProperty = null,
    then_schema: ?*DocumentProperty = null,
    else_schema: ?*DocumentProperty = null,
    contains_schema: ?*DocumentProperty = null,
    item: ?*DocumentProperty = null,
    unevaluated_items_allowed: ?bool = null,
    unevaluated_items_schema: ?*DocumentProperty = null,

    pub fn deinit(self: *DocumentProperty, alloc: std.mem.Allocator) void {
        alloc.free(self.name);
        if (self.field_type) |field_type| alloc.free(field_type);
        for (self.antfly_types) |antfly_type| alloc.free(antfly_type);
        if (self.antfly_types.len > 0) alloc.free(self.antfly_types);
        if (self.antfly_field) |*field| field.deinit(alloc);
        if (self.analyzer) |analyzer| alloc.free(analyzer);
        if (self.sql_column_name) |name| alloc.free(name);
        if (self.format) |format| alloc.free(format);
        if (self.const_value) |const_value| alloc.free(const_value);
        if (self.numeric_constraints) |plan| plan.deinit();
        if (self.pattern) |pattern| alloc.free(pattern);
        for (self.enum_values) |enum_value| alloc.free(enum_value);
        if (self.enum_values.len > 0) alloc.free(self.enum_values);
        for (self.required_fields) |field_name| alloc.free(field_name);
        if (self.required_fields.len > 0) alloc.free(self.required_fields);
        for (self.include_in_all_fields) |field_name| alloc.free(field_name);
        if (self.include_in_all_fields.len > 0) alloc.free(self.include_in_all_fields);
        for (self.prefix_items) |*property| property.deinit(alloc);
        if (self.prefix_items.len > 0) alloc.free(self.prefix_items);
        for (self.properties) |*property| property.deinit(alloc);
        if (self.properties.len > 0) alloc.free(self.properties);
        for (self.pattern_properties) |property| {
            var owned = property;
            owned.deinit(alloc);
        }
        if (self.pattern_properties.len > 0) alloc.free(self.pattern_properties);
        if (self.additional_properties_schema) |additional_properties_schema| {
            additional_properties_schema.deinit(alloc);
            alloc.destroy(additional_properties_schema);
        }
        if (self.unevaluated_properties_schema) |unevaluated_properties_schema| {
            unevaluated_properties_schema.deinit(alloc);
            alloc.destroy(unevaluated_properties_schema);
        }
        if (self.property_names) |property_names| {
            property_names.deinit(alloc);
            alloc.destroy(property_names);
        }
        for (self.dependent_required) |dependency| {
            var owned = dependency;
            owned.deinit(alloc);
        }
        if (self.dependent_required.len > 0) alloc.free(self.dependent_required);
        for (self.dependent_schemas) |dependency| {
            var owned = dependency;
            owned.deinit(alloc);
        }
        if (self.dependent_schemas.len > 0) alloc.free(self.dependent_schemas);
        for (self.any_of) |*property| property.deinit(alloc);
        if (self.any_of.len > 0) alloc.free(self.any_of);
        for (self.one_of) |*property| property.deinit(alloc);
        if (self.one_of.len > 0) alloc.free(self.one_of);
        for (self.all_of) |*property| property.deinit(alloc);
        if (self.all_of.len > 0) alloc.free(self.all_of);
        if (self.not_schema) |not_schema| {
            not_schema.deinit(alloc);
            alloc.destroy(not_schema);
        }
        if (self.if_schema) |if_schema| {
            if_schema.deinit(alloc);
            alloc.destroy(if_schema);
        }
        if (self.then_schema) |then_schema| {
            then_schema.deinit(alloc);
            alloc.destroy(then_schema);
        }
        if (self.else_schema) |else_schema| {
            else_schema.deinit(alloc);
            alloc.destroy(else_schema);
        }
        if (self.contains_schema) |contains_schema| {
            contains_schema.deinit(alloc);
            alloc.destroy(contains_schema);
        }
        if (self.item) |item| {
            item.deinit(alloc);
            alloc.destroy(item);
        }
        if (self.unevaluated_items_schema) |unevaluated_items_schema| {
            unevaluated_items_schema.deinit(alloc);
            alloc.destroy(unevaluated_items_schema);
        }
        self.* = undefined;
    }
};

pub const DependentRequired = struct {
    name: []const u8,
    required_fields: [][]const u8 = &.{},

    pub fn deinit(self: *DependentRequired, alloc: std.mem.Allocator) void {
        alloc.free(self.name);
        for (self.required_fields) |field_name| alloc.free(field_name);
        if (self.required_fields.len > 0) alloc.free(self.required_fields);
        self.* = undefined;
    }
};

pub const DependentSchema = struct {
    name: []const u8,
    schema: *DocumentProperty,

    pub fn deinit(self: *DependentSchema, alloc: std.mem.Allocator) void {
        alloc.free(self.name);
        self.schema.deinit(alloc);
        alloc.destroy(self.schema);
        self.* = undefined;
    }
};

pub const PatternProperty = struct {
    pattern: []const u8,
    property: *DocumentProperty,

    pub fn deinit(self: *PatternProperty, alloc: std.mem.Allocator) void {
        alloc.free(self.pattern);
        self.property.deinit(alloc);
        alloc.destroy(self.property);
        self.* = undefined;
    }
};

pub const DynamicTemplate = struct {
    name: []const u8,
    match_pattern: ?[]const u8 = null,
    unmatch_pattern: ?[]const u8 = null,
    path_match: ?[]const u8 = null,
    path_unmatch: ?[]const u8 = null,
    match_mapping_type: ?[]const u8 = null,
    field_type: ?[]const u8 = null,
    analyzer: ?[]const u8 = null,
    do_index: ?bool = null,
    store: ?bool = null,
    sortable: ?bool = null,
    missing_null_policy: ?[]const u8 = null,
    include_in_all: ?bool = null,
    fields: []DynamicTemplate = &.{},

    pub fn deinit(self: *DynamicTemplate, alloc: std.mem.Allocator) void {
        alloc.free(self.name);
        if (self.match_pattern) |match_pattern| alloc.free(match_pattern);
        if (self.unmatch_pattern) |unmatch_pattern| alloc.free(unmatch_pattern);
        if (self.path_match) |path_match| alloc.free(path_match);
        if (self.path_unmatch) |path_unmatch| alloc.free(path_unmatch);
        if (self.match_mapping_type) |match_mapping_type| alloc.free(match_mapping_type);
        if (self.field_type) |field_type| alloc.free(field_type);
        if (self.analyzer) |analyzer| alloc.free(analyzer);
        if (self.missing_null_policy) |missing_null_policy| alloc.free(missing_null_policy);
        for (self.fields) |*field| field.deinit(alloc);
        if (self.fields.len > 0) alloc.free(self.fields);
        self.* = undefined;
    }
};

const ParsedTypeSpec = struct {
    field_type: ?[]const u8 = null,
    integer_only: bool = false,
    allows_null: bool = false,
};

const SchemaContext = struct {
    document_root: std.json.ObjectMap,
    named_type_seen: ?*bool = null,
    scope_schema: std.json.ObjectMap,
    numeric_domain: bool = false,
    strict_native_keywords: bool = false,

    fn child(self: SchemaContext, object: std.json.ObjectMap) SchemaContext {
        return .{
            .document_root = self.document_root,
            .named_type_seen = self.named_type_seen,
            .scope_schema = if (object.get("$defs") != null) object else self.scope_schema,
            .strict_native_keywords = self.strict_native_keywords,
            .numeric_domain = self.numeric_domain or blk: {
                const kind = object.get("x-antfly-sql-type") orelse break :blk false;
                const physical = object.get("type") orelse break :blk false;
                break :blk kind == .string and std.mem.eql(u8, kind.string, "numeric") and
                    !(physical == .string and std.mem.eql(u8, physical.string, "sql_array"));
            },
        };
    }
};

/// Execution data owned by the same immutable epoch as the parsed schema.
/// Slice identities remain stable when schema/property structs are copied.
pub const CompiledValidationPlan = struct {
    const PropertyMap = std.StringHashMapUnmanaged(usize);
    const SqlColumn = struct { name: []const u8, kind: @import("../common/sql_builtin_type.zig").Type, generated: bool, defaulted: bool, is_array: bool, numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null };
    const Normalization = enum { base, defaults, derived, all };
    /// Borrowed immutable epoch identity, stable across owner struct moves.
    schema_documents: []const DocumentSchema = &.{},
    schema_version: u32 = 0,
    schema_mode: StorageMode = .document,
    /// Names borrow the immutable schema. No schema traversal on row admission.
    sql_columns: []const SqlColumn = &.{},
    properties: std.AutoHashMapUnmanaged(usize, PropertyMap) = .empty,
    patterns: std.StringHashMapUnmanaged(schema_regex.PreparedPattern) = .empty,
    checks: ?*@import("relational_checks.zig").Set = null,
    historical_checks: bool = false,
    expressions: ?*@import("relational_expression.zig").Set = null,
    domains: ?@import("domain_row.zig").Plan = null,
    /// Prepared once per epoch; no per-row schema-width allocation.
    domain_derived: []const bool = &.{},
    domain_candidate_generated: []const bool = &.{},
    domain_admission: ?@import("domain_row.zig").Admission = null,

    pub fn init(alloc: std.mem.Allocator, schema: TableSchema) !CompiledValidationPlan {
        var plan: CompiledValidationPlan = .{ .schema_documents = schema.document_schemas, .schema_version = schema.version, .schema_mode = schema.storage_mode };
        errdefer plan.deinit(alloc);
        var sql_columns: std.ArrayList(SqlColumn) = .empty;
        defer sql_columns.deinit(alloc);
        if (schema.storage_mode == .relational or hasDocumentExpressions(schema)) for (schema.document_schemas) |document| {
            for (document.properties) |property| if (property.sql_type) |kind| {
                const generated = generated: {
                    if (schema.generated_columns) |columns| for (columns.value.array.items) |entry| {
                        const name = entry.object.get("column").?.string;
                        if (std.mem.eql(u8, name, property.name)) break :generated true;
                    };
                    break :generated false;
                };
                const defaulted = defaulted: {
                    if (schema.column_defaults) |columns| for (columns.value.array.items) |entry| {
                        if (std.mem.eql(u8, entry.object.get("column").?.string, property.name)) break :defaulted true;
                    };
                    break :defaulted false;
                };
                try sql_columns.append(alloc, .{ .name = property.name, .kind = @import("../common/sql_builtin_type.zig").Type.fromWire(kind), .generated = generated, .defaulted = defaulted, .is_array = propertyIsSqlArray(property), .numeric_modifier = property.numeric_modifier });
            };
        };
        plan.sql_columns = try sql_columns.toOwnedSlice(alloc);
        const has_domains = blk: {
            for (schema.document_schemas) |document| for (document.properties) |property| {
                if (property.domain_view != null) break :blk true;
            };
            break :blk false;
        };
        if (has_domains) {
            plan.domains = try @import("mod.zig").prepareDomainRows(alloc, schema);
            const derived = try alloc.alloc(bool, plan.domains.?.column_count);
            plan.domain_derived = derived;
            @memset(derived, false);
            if (schema.column_defaults) |declarations| for (declarations.value.array.items) |entry|
                plan.domains.?.excludeDomainDefaults(&.{entry.object.get("column").?.string});
            if (schema.generated_columns) |declarations| for (declarations.value.array.items) |entry|
                try plan.domains.?.markGenerated(entry.object.get("column").?.string, derived);
        }
        for (schema.document_schemas) |document| try plan.addProperty(alloc, makeRootDocumentProperty(document));
        if ((schema.storage_mode == .relational or hasDocumentExpressions(schema)) and (schema.column_defaults != null or schema.generated_columns != null)) {
            const runtime = try @import("mod.zig").deriveRelationalCheckLayout(alloc, schema);
            errdefer storage_schema.freeSchema(alloc, runtime);
            plan.expressions = try @import("relational_expression.zig").Set.createOwned(alloc, runtime, if (schema.column_defaults) |expressions| expressions.value else .null, if (schema.generated_columns) |expressions| expressions.value else .null);
        }
        if (plan.domains != null) if (plan.expressions) |expressions| {
            plan.domain_candidate_generated = try expressions.generatedClosure(alloc, plan.domain_derived);
        };
        if (schema.checks) |checks| if (checks.value.len != 0) {
            const runtime = try @import("mod.zig").deriveRelationalCheckLayout(alloc, schema);
            errdefer storage_schema.freeSchema(alloc, runtime);
            plan.checks = try @import("relational_checks.zig").Set.createOwned(alloc, runtime, checks.value);
        };
        return plan;
    }

    pub fn deinit(self: *CompiledValidationPlan, alloc: std.mem.Allocator) void {
        alloc.free(self.sql_columns);
        if (self.domains) |*domains| domains.deinit();
        alloc.free(self.domain_derived);
        alloc.free(self.domain_candidate_generated);
        if (self.checks) |checks| checks.deinit();
        if (self.expressions) |expressions| expressions.deinit();
        var maps = self.properties.valueIterator();
        while (maps.next()) |map| map.deinit(alloc);
        self.properties.deinit(alloc);
        var patterns = self.patterns.valueIterator();
        while (patterns.next()) |pattern| pattern.deinit();
        self.patterns.deinit(alloc);
        self.* = undefined;
    }

    fn requireSchema(self: *const CompiledValidationPlan, schema: TableSchema) !void {
        if (self.schema_documents.ptr != schema.document_schemas.ptr or
            self.schema_documents.len != schema.document_schemas.len or
            self.schema_version != schema.version or self.schema_mode != schema.storage_mode)
            return error.InvalidBatchRequest;
    }

    fn normalizeSql(self: *const CompiledValidationPlan, execution: *@import("relational_expression.zig").Execution, root: *std.json.Value, preserve: bool, selection: Normalization) !void {
        if (root.* != .object) return;
        const alloc = execution.alloc;
        const casts = @import("../sql/builtin_cast.zig");
        for (self.sql_columns) |column| {
            if (selection == .base and column.generated) continue;
            if (selection == .defaults and (!column.defaulted or column.generated)) continue;
            if (selection == .derived and !column.generated and !column.defaulted) continue;
            try execution.charge(1);
            const cell = root.object.getPtr(column.name) orelse continue;
            if (cell.* == .null) continue;
            if (column.is_array) {
                if (column.kind == .numeric) {
                    // Unconstrained API values are validated, not rewritten.
                    @import("relational_expression.zig").normalizeNumericArrayJson(execution, cell, column.numeric_modifier, preserve or column.numeric_modifier == null) catch |err| switch (err) {
                        error.OutOfMemory, error.Canceled, error.RelationalExpressionBudgetExceeded, error.RelationalExpressionOverflow => return err,
                        else => return error.InvalidBatchRequest,
                    };
                } else {
                    _ = @import("../sql/array/wire.zig").normalize(column.kind, cell, preserve, .{ .context = &execution.numeric, .values = .{
                        .work = @intCast(@min(execution.numeric.remaining, std.math.maxInt(usize))),
                    } }) catch |err| {
                        if (err == error.SqlProgramLimitExceeded) return execution.limit();
                        if (err == error.Canceled) return err;
                        return error.InvalidBatchRequest;
                    };
                }
                continue;
            }
            switch (column.kind) {
                .int16, .int32, .int64 => {
                    const integer = exactI64JsonNumber(cell.*) orelse return error.InvalidBatchRequest;
                    _ = casts.checkedInteger(integer, column.kind) catch return error.InvalidBatchRequest;
                    if (!preserve) cell.* = .{ .integer = integer };
                },
                .float32, .float64 => {
                    if (cell.* != .integer and cell.* != .float and cell.* != .number_string) return error.InvalidBatchRequest;
                    const original = casts.floatValue(f64, cell.*) catch return error.InvalidBatchRequest;
                    const canonical = if (column.kind == .float32) casts.floatValue(f32, cell.*) catch return error.InvalidBatchRequest else original;
                    if (!std.math.isFinite(canonical) or (preserve and canonical != original)) return error.InvalidBatchRequest;
                    if (!preserve) cell.* = .{ .float = canonical };
                },
                .text, .uuid => {
                    if (cell.* != .string or !std.unicode.utf8ValidateSlice(cell.string) or std.mem.indexOfScalar(u8, cell.string, 0) != null) return error.InvalidBatchRequest;
                    if (column.kind == .uuid) {
                        const uuid = @import("../common/uuid.zig");
                        const canonical = uuid.format(uuid.parse(cell.string) catch return error.InvalidBatchRequest);
                        if (!std.mem.eql(u8, cell.string, &canonical)) {
                            if (preserve) return error.InvalidBatchRequest;
                            if (canonical.len > execution.bytes.*) return execution.limit();
                            cell.string = try alloc.dupe(u8, &canonical);
                            execution.bytes.* -= canonical.len;
                        }
                    }
                },
                .boolean => if (cell.* != .bool) return error.InvalidBatchRequest,
                .jsonb => {},
                .numeric => if (column.numeric_modifier) |modifier| {
                    cell.* = @import("relational_expression.zig").normalizeNumericJson(execution, cell.*, modifier, preserve) catch |err| switch (err) {
                        error.OutOfMemory, error.Canceled, error.RelationalExpressionBudgetExceeded, error.RelationalExpressionOverflow => return err,
                        else => return error.InvalidBatchRequest,
                    };
                },
            }
        }
    }

    fn addPattern(self: *CompiledValidationPlan, alloc: std.mem.Allocator, pattern: []const u8) !void {
        if (self.patterns.contains(pattern)) return;
        var prepared = schema_regex.PreparedPattern.init(alloc, pattern) catch |err| switch (err) {
            error.InvalidRegex => return error.InvalidSchemaUpdateRequest,
            else => return err,
        };
        errdefer prepared.deinit();
        try self.patterns.put(alloc, pattern, prepared);
    }

    fn addProperty(self: *CompiledValidationPlan, alloc: std.mem.Allocator, property: DocumentProperty) anyerror!void {
        // Tiny objects are cheaper to search directly; wide objects get O(1)
        // dispatch without duplicating property names or schema nodes.
        if (property.properties.len > 4) {
            const identity = @intFromPtr(property.properties.ptr);
            if (!self.properties.contains(identity)) {
                var map: PropertyMap = .empty;
                errdefer map.deinit(alloc);
                for (property.properties, 0..) |child, index| {
                    const entry = try map.getOrPut(alloc, child.name);
                    if (!entry.found_existing) entry.value_ptr.* = index;
                }
                try self.properties.put(alloc, identity, map);
            }
        }
        if (property.pattern) |pattern| try self.addPattern(alloc, pattern);
        for (property.pattern_properties) |pattern| {
            try self.addPattern(alloc, pattern.pattern);
            try self.addProperty(alloc, pattern.property.*);
        }
        inline for (.{ "properties", "prefix_items", "all_of", "any_of", "one_of" }) |field| {
            for (@field(property, field)) |child| try self.addProperty(alloc, child);
        }
        inline for (.{ "additional_properties_schema", "unevaluated_properties_schema", "property_names", "not_schema", "if_schema", "then_schema", "else_schema", "contains_schema", "item", "unevaluated_items_schema" }) |field| {
            if (@field(property, field)) |child| try self.addProperty(alloc, child.*);
        }
        for (property.dependent_schemas) |dependency| try self.addProperty(alloc, dependency.schema.*);
    }

    /// Reuse the immutable field-name index at typed query boundaries. This
    /// avoids walking every declared column for each sparse mutation row.
    pub fn relationalFieldType(self: *const CompiledValidationPlan, name: []const u8) ?[]const u8 {
        if (self.schema_mode != .relational) return null;
        for (self.schema_documents) |document| {
            if (self.findProperty(document.properties, name)) |property| return property.field_type;
        }
        return null;
    }

    fn findProperty(self: *const CompiledValidationPlan, properties: []const DocumentProperty, name: []const u8) ?DocumentProperty {
        if (self.properties.get(@intFromPtr(properties.ptr))) |map| {
            return if (map.get(name)) |index| properties[index] else null;
        }
        return findDocumentProperty(properties, name);
    }
};

const RuntimeValidationContext = struct {
    alloc: std.mem.Allocator,
    json_null_values: []const *const std.json.Value = &.{},
    compiled: ?*const CompiledValidationPlan = null,
    /// The table boundary validates declared root members once. The recursive
    /// root call defers their value checks but preserves unknown-member rules
    /// (including document-mode TTL/dynamic-field compatibility). Nested and
    /// composed calls still validate their own declared members normally.
    defer_next_root_members: bool = false,
    root_property: ?*const DocumentProperty = null,
    require_physical_encoding: bool = false,
    /// Only the compiled root-column normalization pass can discharge the
    /// array domain walk. Field-local restore validation never asserts this.
    validated_sql_arrays: bool = false,
    physical_numeric_kind: ?RelationalNumericKind = null,
    numeric_execution: ?*@import("numeric_constraints.zig").Execution = null,
    preparation_execution: ?*@import("relational_expression.zig").Execution = null,
    numeric_domain_value: ?*const std.json.Value = null,
    numeric_parsed: ?@import("../sql/numeric/value.zig").Value = null,
    active_root_ref_values: std.ArrayListUnmanaged(usize) = .{ .items = &.{}, .capacity = 0, .pointer_stability = .{} },

    fn findProperty(self: *const RuntimeValidationContext, properties: []const DocumentProperty, name: []const u8) ?DocumentProperty {
        if (self.compiled) |compiled| return compiled.findProperty(properties, name);
        return findDocumentProperty(properties, name);
    }

    fn matchPattern(self: *const RuntimeValidationContext, pattern: []const u8, value: []const u8) !bool {
        if (self.compiled) |compiled| {
            if (compiled.patterns.getPtr(pattern)) |prepared| return prepared.matches(self.alloc, value);
        }
        return schema_regex.matches(self.alloc, pattern, value) catch |err| switch (err) {
            error.InvalidRegex => error.InvalidSchemaUpdateRequest,
            else => err,
        };
    }

    pub fn deinit(self: *RuntimeValidationContext) void {
        self.finishNumeric();
        self.active_root_ref_values.deinit(self.alloc);
        self.* = undefined;
    }

    fn finishNumeric(self: *RuntimeValidationContext) void {
        if (self.numeric_execution) |execution| {
            execution.deinit();
            self.alloc.destroy(execution);
        }
        self.numeric_execution = null;
        self.numeric_parsed = null;
        self.numeric_domain_value = null;
    }

    fn rootRefGuard(self: *RuntimeValidationContext, value: *const std.json.Value) !?RootRefGuard {
        const root_property = self.root_property orelse return error.InvalidBatchRequest;
        _ = root_property;
        const value_addr = @intFromPtr(value);
        for (self.active_root_ref_values.items) |active| {
            if (active == value_addr) return null;
        }
        try self.active_root_ref_values.append(self.alloc, value_addr);
        return .{ .ctx = self };
    }
};

const RootRefGuard = struct {
    ctx: *RuntimeValidationContext,

    fn release(self: RootRefGuard) void {
        _ = self.ctx.active_root_ref_values.pop();
    }
};

/// Collect physical column type identities before catalog resolution. Readonly
/// layout assertions are intentionally ignored here; the authority replaces
/// them from one pinned catalog cut before compiling the complete schema.
/// Constants, defaults, and JSON payload objects are never searched for refs.
pub fn namedTypeReferencesAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]u64 {
    try validateSchemaValue(value, true);
    var schema = try parseTableSchemaValueMode(alloc, value, true);
    defer schema.deinit(alloc);
    try validateParsedStorageModeSchema(schema);
    var ids = std.ArrayList(u64).empty;
    defer ids.deinit(alloc);
    for (schema.document_schemas) |document| {
        for (document.properties) |property| if (property.named_type_id) |id| {
            if (ids.items.len >= named_layouts.max_types) return error.InvalidSchemaUpdateRequest;
            try ids.append(alloc, id);
        };
    }
    stable_sort.sort(u64, ids.items, {}, std.sort.asc(u64));
    var count: usize = 0;
    for (ids.items) |id| {
        if (count == 0 or ids.items[count - 1] != id) {
            ids.items[count] = id;
            count += 1;
        }
    }
    ids.items.len = count;
    return ids.toOwnedSlice(alloc);
}

pub fn hasFlatTtlFields(value: std.json.Value) bool {
    return value == .object and (value.object.contains("ttl_field") or value.object.contains("ttl_duration") or value.object.contains("ttl_duration_ns"));
}

/// Project a stored v0.3 TTL into its public shape for schema reads and patches.
pub fn normalizeStoredTtl(arena: std.mem.Allocator, current: *std.json.Value) !void {
    if (!hasFlatTtlFields(current.*)) return;
    var schema = try parseTableSchemaValue(arena, current.*);
    defer schema.deinit(arena);
    if (schema.ttl_duration_ns != 0) {
        var ttl: std.json.Value = .{ .object = .empty };
        try ttl.object.put(arena, "field", .{ .string = try arena.dupe(u8, schema.ttl_field) });
        try ttl.object.put(arena, "duration", .{ .string = try std.fmt.allocPrint(arena, "{d}ns", .{schema.ttl_duration_ns}) });
        try current.object.put(arena, "ttl", ttl);
    }
    inline for (.{ "ttl_field", "ttl_duration", "ttl_duration_ns" }) |key| _ = current.object.orderedRemove(key);
}

pub fn parseSchemaUpdateRequest(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    return parseSchemaRequest(alloc, body, false, true);
}

/// Creation can carry an unpublished external schema-inference draft. Updates
/// and stored schemas always require fully bound relational columns.
pub fn parseCreateSchemaRequest(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    return parseSchemaRequest(alloc, body, true, true);
}
/// Trusted stored requests retain inert historical annotations. This is decode,
/// not permission to admit unknown native options on a new public request.
pub fn parseStoredCreateSchemaRequest(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    return parseSchemaRequest(alloc, body, true, false);
}
fn parseSchemaRequest(alloc: std.mem.Allocator, body: []const u8, allow_inference: bool, strict_native_keywords: bool) ![]u8 {
    if (body.len == 0) return error.InvalidSchemaUpdateRequest;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{ .parse_numbers = false });
    defer parsed.deinit();
    try validateSchemaValue(parsed.value, strict_native_keywords);
    var schema = try parseTableSchemaValue(alloc, parsed.value);
    defer schema.deinit(alloc);
    try validateParsedStorageModeSchema(schema);
    try validateDocumentSqlAliases(alloc, schema);
    try validateParsedTtlSchema(schema);
    const pending = allow_inference and schema.external_base_source != null and schema.document_schemas.len == 0;
    if (pending) {
        if (schema.dynamic_templates.len != 0 or schema.index_sort.len != 0) return error.InvalidSchemaUpdateRequest;
    } else {
        try validateParsedRelationalSchema(schema);
        try validateRelationalExpressions(alloc, schema);
    }
    if (schema.sql_triggers) |state| try @import("table_triggers.zig").canonicalize(parsed.arena.allocator(), &parsed.value, state.value);
    if (schema.sql_partition) |state| try @import("table_partitions.zig").canonicalize(parsed.arena.allocator(), &parsed.value, state.value);
    if (schema.named_types) |registry| try named_layouts.canonicalizeSchemaLeaky(parsed.arena.allocator(), &parsed.value, registry.records);
    return try stringifyJsonValue(alloc, parsed.value);
}

// A stamp copied by an older writer only proves continuity at its own version.
pub fn columnLineage(root: std.json.ObjectMap, version: u32) u32 {
    const stamp = root.get("x-antfly-column-lineage") orelse return version;
    if (stamp != .object) return version;
    if ((exactU64JsonNumber(stamp.object.get("version") orelse return version) orelse return version) != version) return version;
    const start = exactU64JsonNumber(stamp.object.get("start") orelse return version) orelse return version;
    return if (start <= version) @intCast(start) else version;
}

pub fn parseSchema(alloc: std.mem.Allocator, schema_json: []const u8) !TableSchema {
    if (schema_json.len == 0) {
        return .{
            .default_type = try alloc.dupe(u8, ""),
            .ttl_field = try alloc.dupe(u8, "_timestamp"),
        };
    }

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, schema_json, .{ .parse_numbers = false });
    defer parsed.deinit();
    try validateSchemaValue(parsed.value, false);
    const schema = try parseTableSchemaValue(alloc, parsed.value);
    errdefer {
        var owned = schema;
        owned.deinit(alloc);
    }
    try validateParsedStorageModeSchema(schema);
    try validateDocumentSqlAliases(alloc, schema);
    try validateParsedTtlSchema(schema);
    try validateParsedRelationalSchema(schema);
    try validateRelationalExpressions(alloc, schema);
    return schema;
}

fn validateDocumentSqlAliasPaths(property: *const DocumentProperty, fixed_path: bool) !void {
    if (property.sql_column_name != null and !fixed_path) return error.InvalidSchemaUpdateRequest;
    for (property.properties) |*child| try validateDocumentSqlAliasPaths(child, fixed_path);
    // An array item, pattern match or conditional schema does not name one
    // immutable object-key path. Never silently discard its alias annotation.
    const info = @typeInfo(DocumentProperty).@"struct";
    inline for (info.field_names, info.field_types) |name, Field| {
        if (comptime !std.mem.eql(u8, name, "properties")) {
            const child = @field(property, name);
            if (Field == []DocumentProperty) {
                for (child) |*entry| try validateDocumentSqlAliasPaths(entry, false);
            } else if (Field == ?*DocumentProperty) {
                if (child) |entry| try validateDocumentSqlAliasPaths(entry, false);
            } else if (Field == []const PatternProperty) {
                for (child) |entry| try validateDocumentSqlAliasPaths(entry.property, false);
            } else if (Field == []const DependentSchema) {
                for (child) |entry| try validateDocumentSqlAliasPaths(entry.schema, false);
            }
        }
    }
}

fn validateDocumentSqlAliases(alloc: std.mem.Allocator, schema: TableSchema) !void {
    if (schema.hasDocumentSqlDeclarations() and schema.storage_mode != .document) return error.InvalidSchemaUpdateRequest;
    var has_aliases = if (schema.document_sql_columns) |columns| columns.value.len != 0 else false;
    for (schema.document_schemas) |document| {
        const root = makeRootDocumentProperty(document);
        try validateDocumentSqlAliasPaths(&root, schema.storage_mode == .document);
        has_aliases = has_aliases or documentPropertiesHaveSqlAliases(document.properties);
    }
    if (schema.storage_mode == .document and has_aliases) {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        _ = @import("../sql/document_row.zig").deriveColumns(arena.allocator(), schema) catch |err| return if (err == error.OutOfMemory) err else error.InvalidSchemaUpdateRequest;
    }
}

fn validateRelationalExpressions(alloc: std.mem.Allocator, schema: TableSchema) !void {
    if (schema.storage_mode == .document and !hasDocumentExpressions(schema)) return;
    if (schema.column_defaults == null and schema.generated_columns == null and schema.checks == null) return;
    const runtime = try @import("mod.zig").deriveRelationalCheckLayout(alloc, schema);
    var runtime_owned = true;
    errdefer if (runtime_owned) storage_schema.freeSchema(alloc, runtime);
    if (schema.checks) |definitions| @import("relational_checks.zig").validateDefinitions(alloc, runtime, definitions.value) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidSchemaUpdateRequest,
    };
    if (schema.column_defaults == null and schema.generated_columns == null) {
        storage_schema.freeSchema(alloc, runtime);
        return;
    }
    const expressions = @import("relational_expression.zig").Set.createOwned(alloc, runtime, if (schema.column_defaults) |value| value.value else .null, if (schema.generated_columns) |value| value.value else .null) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidSchemaUpdateRequest,
    };
    runtime_owned = false;
    defer expressions.deinit();
    if (hasDocumentExpressions(schema)) {
        // Dependencies must survive transport extraction so restored values can
        // be verified from the stored row. Use compiled dependencies, not an
        // AST walk that would mistake literal JSON payloads for column reads.
        for (expressions.table.relational_columns, expressions.read_columns) |column, read| {
            if (!read) continue;
            for ([_][]const u8{ "_id", "_doc", "_version", "_edges", "_embeddings", "_summaries", "_artifacts", "_chunks" }) |name| {
                if (std.mem.eql(u8, column.name, name)) return error.InvalidSchemaUpdateRequest;
            }
        }
    }
}

pub fn validateJsonSchemaJson(
    alloc: std.mem.Allocator,
    schema_json: []const u8,
    value_json: []const u8,
) !void {
    var schema_parsed = try std.json.parseFromSlice(std.json.Value, alloc, schema_json, .{ .parse_numbers = false });
    defer schema_parsed.deinit();
    var value_parsed = try std.json.parseFromSlice(std.json.Value, alloc, value_json, .{ .parse_numbers = false });
    defer value_parsed.deinit();
    try validateJsonSchemaValue(alloc, schema_parsed.value, value_parsed.value);
}

pub fn validateJsonSchemaValue(
    alloc: std.mem.Allocator,
    schema: std.json.Value,
    value: std.json.Value,
) !void {
    const schema_object = switch (schema) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    const context: SchemaContext = .{
        .document_root = schema_object,
        .scope_schema = schema_object,
    };
    try validatePropertySchemaDefinitionWithContext(context, schema);
    const root_property = try parseAnonymousProperty(alloc, context, schema_object);
    defer {
        root_property.deinit(alloc);
        alloc.destroy(root_property);
    }
    if (propertyContainsRelationalOnlySchemaType(root_property)) return error.InvalidSchemaUpdateRequest;

    var validation_context = RuntimeValidationContext{
        .alloc = alloc,
        .root_property = root_property,
    };
    defer validation_context.deinit();

    try validateDocumentFieldValueWithContext(&validation_context, root_property.*, &value, false);
}

pub fn documentTtlTimestampNs(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    value_json: []const u8,
) !?i128 {
    if (schema.ttl_duration_ns == 0) return null;

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, value_json, .{ .parse_numbers = false });
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidBatchRequest,
    };

    const ttl_value = root.get(schema.ttl_field) orelse return null;
    if (ttl_value == .null) return null;
    return try parseTtlTimestampNs(ttl_value);
}

pub fn validateWritesAgainstSchema(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    writes: anytype,
) !void {
    try validateWritesAgainstSchemaWithPhysicalFields(alloc, schema, writes, &.{});
}

pub const PhysicalFieldValidation = struct {
    source_field: []const u8,
    field_type: storage_schema.AntflyType,
};

pub fn validateWritesAgainstSchemaWithPhysicalFields(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    writes: anytype,
    physical_fields: []const PhysicalFieldValidation,
) !void {
    return validateWritesWithPlan(alloc, schema, writes, physical_fields, null);
}

pub fn validateWritesWithPlan(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    writes: anytype,
    physical_fields: []const PhysicalFieldValidation,
    compiled: ?*const CompiledValidationPlan,
) !void {
    const Writes = @TypeOf(writes);
    switch (@typeInfo(Writes)) {
        .pointer => |pointer| {
            if (pointer.size == .slice) {
                for (writes) |write| try validateDocumentJsonWithPlan(alloc, schema, write.value, physical_fields, compiled);
                return;
            }
            if (pointer.size == .one) {
                const child = @typeInfo(pointer.child);
                if (child == .array) {
                    for (writes.*) |write| try validateDocumentJsonWithPlan(alloc, schema, write.value, physical_fields, compiled);
                    return;
                }
                if (child == .@"struct" and child.@"struct".is_tuple) {
                    inline for (writes.*) |write| try validateDocumentJsonWithPlan(alloc, schema, write.value, physical_fields, compiled);
                    return;
                }
            }
        },
        .array => {
            for (writes) |write| try validateDocumentJsonWithPlan(alloc, schema, write.value, physical_fields, compiled);
            return;
        },
        .@"struct" => |struct_info| {
            if (struct_info.is_tuple) {
                inline for (writes) |write| try validateDocumentJsonWithPlan(alloc, schema, write.value, physical_fields, compiled);
                return;
            }
        },
        else => {},
    }
    @compileError("validateWritesAgainstSchema expects a slice, array, or tuple of writes");
}

pub fn validateDocumentJson(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    value_json: []const u8,
) !void {
    try validateDocumentJsonWithPlan(alloc, schema, value_json, &.{}, null);
}

fn validateDocumentJsonWithPlan(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    value_json: []const u8,
    physical_fields: []const PhysicalFieldValidation,
    compiled: ?*const CompiledValidationPlan,
) !void {
    if (schema.document_schemas.len == 0 and !schema.enforce_types and schema.ttl_duration_ns == 0 and schema.dynamic_templates.len == 0 and physical_fields.len == 0) return;

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, value_json, .{ .parse_numbers = false });
    defer parsed.deinit();
    if (compiled) |plan| {
        return prepareDocumentValueWithPlan(parsed.arena.allocator(), alloc, schema, &parsed.value, physical_fields, plan);
    } else if (schema.storage_mode == .relational or schema.column_defaults != null or schema.generated_columns != null) {
        var plan = try CompiledValidationPlan.init(alloc, schema);
        defer plan.deinit(alloc);
        return prepareDocumentValueWithPlan(parsed.arena.allocator(), alloc, schema, &parsed.value, physical_fields, &plan);
    }
    try validateDocumentValueWithPlan(alloc, schema, &parsed.value, physical_fields, compiled);
}

/// Validate an already parsed document. Relational storage preparation uses
/// this entry point so validation, extraction, hashing, and row encoding share
/// one exact-number parse tree.
pub fn validateDocumentValueWithPhysicalFields(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    value: *std.json.Value,
    physical_fields: []const PhysicalFieldValidation,
) !void {
    return validateDocumentValueWithPlan(alloc, schema, value, physical_fields, null);
}

/// Residual public-schema checks after strict canonical physical validation.
/// Root-sensitive schemas retain the general validator. Field-local schemas
/// need only their constrained columns materialized, one at a time.
pub const RelationalRestorePlan = struct {
    full_root: bool = true,
    properties: []usize = &.{},

    pub fn init(alloc: std.mem.Allocator, schema: TableSchema, physical_fields: []const PhysicalFieldValidation) !RelationalRestorePlan {
        if (schema.storage_mode != .relational or !schema.enforce_types or
            schema.document_schemas.len != 1 or schema.ttl_duration_ns != 0 or
            schema.dynamic_templates.len != 0 or physical_fields.len != 0) return .{};
        const document = schema.document_schemas[0];
        const defaults = DocumentSchema{ .name = "" };
        // Explicitly account for each root keyword we can discharge through
        // the closed physical layout. New keywords default to full validation.
        inline for (comptime std.meta.fieldNames(DocumentSchema)) |reflected_name| {
            if (comptime !std.mem.eql(u8, reflected_name, "name") and
                !std.mem.eql(u8, reflected_name, "properties") and
                !std.mem.eql(u8, reflected_name, "required_fields") and
                !std.mem.eql(u8, reflected_name, "include_in_all_fields") and
                !std.mem.eql(u8, reflected_name, "additional_properties_allowed"))
            {
                if (!restoreFieldIsDefault(@field(document, reflected_name), @field(defaults, reflected_name))) return .{};
            }
        }
        for (document.properties) |property| {
            if (std.mem.eql(u8, property.name, "_type") or relationalPropertyContainsRootRef(property)) return .{};
        }
        var residual = std.ArrayListUnmanaged(usize).empty;
        errdefer residual.deinit(alloc);
        for (document.properties, 0..) |property, index| {
            if (!physicalLayoutDischargesProperty(property)) try residual.append(alloc, index);
        }
        return .{ .full_root = false, .properties = try residual.toOwnedSlice(alloc) };
    }

    pub fn deinit(self: *RelationalRestorePlan, alloc: std.mem.Allocator) void {
        alloc.free(self.properties);
        self.* = undefined;
    }
};

fn restoreFieldIsDefault(value: anytype, default: @TypeOf(value)) bool {
    return switch (@typeInfo(@TypeOf(value))) {
        .pointer => |pointer| if (pointer.size == .slice) value.len == 0 else std.meta.eql(value, default),
        else => std.meta.eql(value, default),
    };
}

fn physicalLayoutDischargesProperty(property: DocumentProperty) bool {
    const kind = property.field_type orelse return false;
    const sql_array = std.mem.eql(u8, kind, "sql_array");
    if (sql_array and property.sql_type == null) return false;
    const physical_scalar = std.mem.eql(u8, kind, "string") or std.mem.eql(u8, kind, "keyword") or
        std.mem.eql(u8, kind, "text") or std.mem.eql(u8, kind, "link") or
        std.mem.eql(u8, kind, "html") or std.mem.eql(u8, kind, "search_as_you_type") or
        std.mem.eql(u8, kind, "substring") or
        std.mem.eql(u8, kind, "boolean") or std.mem.eql(u8, kind, "integer") or
        std.mem.eql(u8, kind, "number") or std.mem.eql(u8, kind, "numeric") or std.mem.eql(u8, kind, "sql_enum") or sql_array;
    if (!physical_scalar) return false;
    if (property.integer_only and !std.mem.eql(u8, kind, "integer")) return false;
    const defaults = DocumentProperty{ .name = "" };
    inline for (comptime std.meta.fieldNames(DocumentProperty)) |reflected_name| {
        if (comptime !std.mem.eql(u8, reflected_name, "name") and
            !std.mem.eql(u8, reflected_name, "field_type") and
            // Strict physical validation already checks the pinned scalar or
            // array SQL domain. It must precede this residual validation plan.
            !std.mem.eql(u8, reflected_name, "sql_column_name") and
            !std.mem.eql(u8, reflected_name, "sql_type") and
            !std.mem.eql(u8, reflected_name, "numeric_modifier") and
            !std.mem.eql(u8, reflected_name, "named_type_id") and
            !std.mem.eql(u8, reflected_name, "enum_view") and
            !std.mem.eql(u8, reflected_name, "domain_view") and
            !std.mem.eql(u8, reflected_name, "integer_only") and
            !std.mem.eql(u8, reflected_name, "allows_null"))
        {
            if (!restoreFieldIsDefault(@field(property, reflected_name), @field(defaults, reflected_name))) return false;
        }
    }
    return true;
}

pub fn validateRelationalRestoreProperty(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    property_index: usize,
    value: *const std.json.Value,
    compiled: *const CompiledValidationPlan,
    json_literal_null: bool,
) !void {
    const expressions = @import("relational_expression.zig");
    var budget: usize = expressions.max_allocated_bytes;
    var execution = expressions.Execution.init(alloc, &budget);
    return validateRelationalRestorePropertyWithExecution(&execution, schema, property_index, value, compiled, json_literal_null);
}

pub fn validateRelationalRestorePropertyWithExecution(
    execution: *@import("relational_expression.zig").Execution,
    schema: TableSchema,
    property_index: usize,
    value: *const std.json.Value,
    compiled: *const CompiledValidationPlan,
    json_literal_null: bool,
) !void {
    try execution.charge(1);
    var scratch: @import("relational_expression.zig").ExecutionScratch = undefined;
    scratch.init(execution);
    defer scratch.deinit();
    const pointers = [_]*const std.json.Value{value};
    var context = RuntimeValidationContext{ .alloc = execution.alloc, .compiled = compiled, .preparation_execution = execution, .require_physical_encoding = true, .json_null_values = if (json_literal_null) &pointers else &.{} };
    defer context.deinit();
    validateDocumentFieldValueWithContext(&context, schema.document_schemas[0].properties[property_index], value, schema.enforce_types) catch |err| return scratch.failure(err);
}

pub fn validateDocumentValueWithPlan(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    value: *std.json.Value,
    physical_fields: []const PhysicalFieldValidation,
    compiled: ?*const CompiledValidationPlan,
) !void {
    if (compiled == null and (schema.storage_mode == .relational or schema.generated_columns != null)) {
        var plan = try CompiledValidationPlan.init(alloc, schema);
        defer plan.deinit(alloc);
        return validateDocumentValueWithPlan(alloc, schema, value, physical_fields, &plan);
    }
    if (hasDocumentExpressions(schema)) {
        const prepared = try prepareTypedDocumentWithRuntime(alloc, alloc, schema, value, physical_fields, compiled.?, &.{}, true, null);
        defer prepared.deinit(alloc);
        return;
    }
    return validateDocumentValueInternal(alloc, schema, value, physical_fields, compiled, true, &.{}, false, null, null);
}

/// The only boundary that skips verification owns both expression evaluation
/// and subsequent validation. Restore callers cannot assert a trusted flag.
pub fn prepareDocumentValueWithPlan(
    owned_alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    schema: TableSchema,
    value: *std.json.Value,
    physical_fields: []const PhysicalFieldValidation,
    compiled: *const CompiledValidationPlan,
) !void {
    return prepareDocumentValueWithRuntime(owned_alloc, scratch, schema, value, physical_fields, compiled, null);
}

pub fn prepareDocumentValueWithRuntime(
    owned_alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    schema: TableSchema,
    value: *std.json.Value,
    physical_fields: []const PhysicalFieldValidation,
    compiled: *const CompiledValidationPlan,
    runtime: ?@import("relational_expression.zig").PreparationRuntime,
) !void {
    try compiled.requireSchema(schema);
    if (hasDocumentExpressions(schema)) {
        const prepared = try prepareTypedDocumentWithRuntime(owned_alloc, scratch, schema, value, physical_fields, compiled, &.{}, false, runtime);
        defer prepared.deinit(owned_alloc);
        return;
    }
    const expressions_module = @import("relational_expression.zig");
    var budget: usize = expressions_module.max_allocated_bytes;
    var execution = expressions_module.Execution.init(owned_alloc, &budget);
    execution.preparation_runtime = runtime;
    try compiled.normalizeSql(&execution, value, false, .base);
    if (compiled.expressions) |expressions| {
        try expressions.applyJsonWithExecution(&execution, value);
        try compiled.normalizeSql(&execution, value, false, .derived);
    }
    return validateDocumentValueInternal(scratch, schema, value, physical_fields, compiled, false, &.{}, true, &execution, null);
}

/// Compatibility boundary for callers that cannot consume changed metadata.
/// New row preparers retain the owned result from the typed boundary below.
pub fn prepareTypedDocumentValueWithPlan(owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, schema: TableSchema, value: *std.json.Value, physical_fields: []const PhysicalFieldValidation, compiled: *const CompiledValidationPlan, json_null_fields: []const []const u8, preserve: bool) !void {
    return prepareTypedDocumentValueWithRuntime(owned_alloc, scratch, schema, value, physical_fields, compiled, json_null_fields, preserve, null);
}

pub fn prepareTypedDocumentValueWithRuntime(owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, schema: TableSchema, value: *std.json.Value, physical_fields: []const PhysicalFieldValidation, compiled: *const CompiledValidationPlan, json_null_fields: []const []const u8, preserve: bool, runtime: ?@import("relational_expression.zig").PreparationRuntime) !void {
    const prepared = try prepareTypedDocumentWithRuntime(owned_alloc, scratch, schema, value, physical_fields, compiled, json_null_fields, preserve, runtime);
    defer prepared.deinit(owned_alloc);
    // Legacy representation-only callers cannot silently drop changed datum
    // semantics. Row preparation consumes the returned authority instead.
    if (prepared.fields.len != json_null_fields.len) return error.InvalidBatchRequest;
    for (prepared.fields) |name| {
        const found = for (json_null_fields) |input| {
            if (std.mem.eql(u8, name, input)) break true;
        } else false;
        if (!found) return error.InvalidBatchRequest;
    }
}

/// Owned semantic metadata, never a borrowed snapshot of a retired row owner.
pub const PreparedJsonNulls = struct {
    fields: []const []const u8,

    pub fn deinit(self: PreparedJsonNulls, alloc: std.mem.Allocator) void {
        for (self.fields) |name| alloc.free(name);
        alloc.free(self.fields);
    }
};

pub fn prepareTypedDocumentWithNulls(owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, schema: TableSchema, value: *std.json.Value, physical_fields: []const PhysicalFieldValidation, compiled: *const CompiledValidationPlan, json_null_fields: []const []const u8, preserve: bool) !PreparedJsonNulls {
    return prepareTypedDocumentWithRuntime(owned_alloc, scratch, schema, value, physical_fields, compiled, json_null_fields, preserve, null);
}

pub fn prepareTypedDocumentWithRuntime(owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, schema: TableSchema, value: *std.json.Value, physical_fields: []const PhysicalFieldValidation, compiled: *const CompiledValidationPlan, json_null_fields: []const []const u8, preserve: bool, runtime: ?@import("relational_expression.zig").PreparationRuntime) !PreparedJsonNulls {
    return prepareTypedDocumentPhase(owned_alloc, scratch, schema, value, physical_fields, compiled, json_null_fields, preserve, runtime, .complete);
}

pub fn prepareTypedDocumentPhase(owned_alloc: std.mem.Allocator, scratch: std.mem.Allocator, schema: TableSchema, value: *std.json.Value, physical_fields: []const PhysicalFieldValidation, compiled: *const CompiledValidationPlan, json_null_fields: []const []const u8, preserve: bool, runtime: ?@import("relational_expression.zig").PreparationRuntime, phase: @import("relational_expression.zig").PreparationPhase) !PreparedJsonNulls {
    if (preserve and phase != .complete) return error.InvalidBatchRequest;
    try compiled.requireSchema(schema);
    if (value.* != .object) return error.InvalidBatchRequest;
    const expressions_module = @import("relational_expression.zig");
    const operands = @import("../sql/row_value.zig");
    var budget: usize = expressions_module.max_allocated_bytes;
    var execution = expressions_module.Execution.init(owned_alloc, &budget);
    execution.preparation_runtime = runtime;
    execution.domain_admission = compiled.domain_admission orelse if (runtime) |resources| resources.domain_admission else null;
    var roots: operands.JsonRow = undefined;
    roots.init(owned_alloc, budget, &execution.numeric);
    defer roots.deinit();
    try roots.bindAdmission(&budget);
    var nulls: operands.JsonNulls = undefined;
    nulls.init(owned_alloc, budget, &execution.numeric);
    defer nulls.deinit();
    try nulls.bindAdmission(&budget);
    const document_schema = try resolveDocumentSchema(schema, value.object);
    // Authenticate at this shared boundary, including document-table callers.
    // Property dispatch reuses the immutable compiled map for wide schemas.
    for (json_null_fields) |name| {
        try execution.charge(1 +| name.len);
        const resolved = document_schema orelse return error.InvalidBatchRequest;
        const property = compiled.findProperty(resolved.properties, name) orelse return error.InvalidBatchRequest;
        const json_column = if (schema.storage_mode == .document)
            @import("../sql/document_row.zig").propertyType(property) == .json
        else if (property.field_type) |kind|
            std.mem.eql(u8, kind, "json")
        else
            false;
        if (!json_column) return error.InvalidBatchRequest;
        const datum = value.object.get(name) orelse return error.InvalidBatchRequest;
        if (datum != .null) return error.InvalidBatchRequest;
    }
    nulls.import(json_null_fields) catch |err| return switch (err) {
        error.InvalidSqlProgram => error.InvalidBatchRequest,
        error.SqlProgramLimitExceeded => error.RelationalExpressionBudgetExceeded,
        else => err,
    };
    // A present document JSON null is already a complete datum. Unlike an
    // AROW cell it needs no transport-side SQL-null marker to authenticate it.
    if (phase == .complete and hasDocumentExpressions(schema)) {
        if (compiled.expressions) |program| for (program.table.relational_columns) |column| {
            if (!column.is_json) continue;
            if (value.object.get(column.name)) |datum| if (datum == .null and !try nulls.contains(column.name)) try nulls.import(&.{column.name});
        };
    }
    if (!preserve) {
        if (compiled.domains) |*domains| {
            const admission = execution.domain_admission orelse @import("domain_row.zig").Admission{ .schema_version = schema.version };
            // Authenticate before defaults or generated expressions can mutate
            // the candidate. Sparse witnesses never become public input data.
            try domains.requireAdmission(admission);
            if (phase != .selected) {
                if (compiled.expressions) |expressions| try expressions.requireDefaultInputs(value.*, admission);
                try domains.prepareJsonDefaultsForAdmission(&execution, value, &nulls, admission);
            }
            try compiled.normalizeSql(&execution, value, false, .base);
            if (phase != .selected) if (compiled.expressions) |expressions| {
                try expressions.applyTypedJsonPhase(&execution, value, &roots, &nulls, .candidate);
                try compiled.normalizeSql(&execution, value, false, .defaults);
            };
            if (try domains.validateJsonAdmission(&execution, value.*, &roots, &nulls, admission, compiled.domain_derived, .base)) |failure|
                return switch (failure.violation.kind) {
                    .not_null => error.SqlNotNullViolation,
                    .check => error.RelationalCheckViolation,
                };
            if (phase == .candidate and compiled.domain_candidate_generated.len != 0) {
                if (compiled.expressions) |expressions| try expressions.applyTypedJsonGeneratedSelection(&execution, value, &roots, &nulls, compiled.domain_candidate_generated);
                try compiled.normalizeSql(&execution, value, false, .derived);
                if (try domains.validateJsonAdmission(&execution, value.*, &roots, &nulls, admission, compiled.domain_derived, .derived)) |failure|
                    return switch (failure.violation.kind) {
                        .not_null => error.SqlNotNullViolation,
                        .check => error.RelationalCheckViolation,
                    };
            }
            if (phase != .candidate) {
                if (compiled.expressions) |expressions| {
                    try expressions.applyTypedJsonPhase(&execution, value, &roots, &nulls, .selected);
                    try compiled.normalizeSql(&execution, value, false, .derived);
                }
                if (try domains.validateJsonAdmission(&execution, value.*, &roots, &nulls, admission, compiled.domain_derived, .derived)) |failure|
                    return switch (failure.violation.kind) {
                        .not_null => error.SqlNotNullViolation,
                        .check => error.RelationalCheckViolation,
                    };
            }
        } else {
            try compiled.normalizeSql(&execution, value, false, .base);
            if (compiled.expressions) |expressions| {
                try expressions.applyTypedJsonPhase(&execution, value, &roots, &nulls, phase);
                if (phase != .candidate) try compiled.normalizeSql(&execution, value, false, .derived);
            }
        }
    }
    const names = nulls.snapshot() catch |err| return switch (err) {
        error.SqlProgramLimitExceeded => error.RelationalExpressionBudgetExceeded,
        else => err,
    };
    const pointer_bytes = std.math.mul(usize, names.len, @sizeOf(*const std.json.Value)) catch return execution.limit();
    if (pointer_bytes > budget) return execution.limit();
    budget -= pointer_bytes;
    const pointers = try scratch.alloc(*const std.json.Value, names.len);
    defer scratch.free(pointers);
    for (names, pointers) |name, *pointer| {
        pointer.* = value.object.getPtr(name) orelse return error.InvalidBatchRequest;
        if (pointer.*.* != .null) return error.InvalidBatchRequest;
    }
    // Typed restore checks the actual null provenance, never repairs it.
    if (preserve) {
        // Domain/canonical admission precedes evaluation, just as on ordinary
        // restore. Verification must not run on unadmitted typed input.
        try compiled.normalizeSql(&execution, value, true, .all);
        if (compiled.expressions) |expressions|
            try expressions.verifyTypedJsonWithExecution(&execution, value.*, names);
    }
    if (phase == .selected) if (document_schema) |document| for (document.required_fields) |name| {
        const property = compiled.findProperty(document.properties, name) orelse return error.InvalidBatchRequest;
        if (property.allows_null) continue;
        const cell = value.object.get(name);
        if (cell == null or (cell.? == .null and !try nulls.contains(name))) return error.SqlNotNullViolation;
    };
    if (phase != .candidate) try validateDocumentValueInternal(scratch, schema, value, physical_fields, compiled, false, pointers, true, &execution, &nulls);
    var output_bytes = std.math.mul(usize, names.len, @sizeOf([]const u8)) catch return execution.limit();
    for (names) |name| output_bytes = std.math.add(usize, output_bytes, name.len) catch return execution.limit();
    if (output_bytes > budget) return execution.limit();
    budget -= output_bytes;
    const fields = try owned_alloc.alloc([]const u8, names.len);
    errdefer owned_alloc.free(fields);
    var copied: usize = 0;
    errdefer for (fields[0..copied]) |name| owned_alloc.free(name);
    for (names, fields) |name, *field| {
        try execution.charge(1 +| name.len);
        field.* = try owned_alloc.dupe(u8, name);
        copied += 1;
    }
    return .{ .fields = fields };
}

fn validateDocumentValueInternal(
    alloc: std.mem.Allocator,
    schema: TableSchema,
    value: *std.json.Value,
    physical_fields: []const PhysicalFieldValidation,
    compiled: ?*const CompiledValidationPlan,
    verify_generated: bool,
    json_null_values: []const *const std.json.Value,
    // Private proof owned by the preparation boundary above, never a caller
    // assertion on restore or public validation. Expressions have already run.
    sql_admitted: bool,
    shared_execution: ?*@import("relational_expression.zig").Execution,
    // Only typed preparation supplies this schema-authenticated owner. Keep
    // its identity and allowance through CHECKs; pointers alone only authorize
    // recursive property validation and cannot recreate SQL null provenance.
    json_null_owner: ?*@import("../sql/row_value.zig").JsonNulls,
) !void {
    if (compiled) |plan| try plan.requireSchema(schema);
    if (schema.document_schemas.len == 0 and !schema.enforce_types and schema.ttl_duration_ns == 0 and schema.dynamic_templates.len == 0 and physical_fields.len == 0) return;

    const root = switch (value.*) {
        .object => |object| object,
        else => return error.InvalidBatchRequest,
    };

    const document_schema = try resolveDocumentSchema(schema, root);
    const expressions_module = @import("relational_expression.zig");
    var budget: usize = expressions_module.max_allocated_bytes;
    var local_execution = expressions_module.Execution.init(alloc, &budget);
    const execution = shared_execution orelse &local_execution;
    try execution.charge(0);
    if (!sql_admitted) if (compiled) |plan| try plan.normalizeSql(execution, value, true, .all);
    if (schema.sql_partition) |state| try @import("table_partitions.zig").validateJson(state.value, value.*);
    if (verify_generated) if (compiled) |plan| {
        if (plan.expressions) |expressions| try expressions.verifyJsonWithExecution(execution, value.*);
    } else if (schema.generated_columns != null) {
        var plan = try CompiledValidationPlan.init(alloc, schema);
        defer plan.deinit(alloc);
        if (plan.expressions) |expressions| try expressions.verifyJsonWithExecution(execution, value.*);
    };
    var validation_context = RuntimeValidationContext{
        .alloc = alloc,
        .json_null_values = json_null_values,
        .compiled = compiled,
        .require_physical_encoding = schema.storage_mode == .relational,
        .validated_sql_arrays = compiled != null,
        .preparation_execution = execution,
    };
    defer validation_context.deinit();
    var root_property: ?DocumentProperty = null;
    var root_composition_evaluated_fields = std.StringHashMapUnmanaged(void).empty;
    defer root_composition_evaluated_fields.deinit(alloc);
    if (document_schema) |resolved_document_schema| {
        root_property = makeRootDocumentProperty(resolved_document_schema);
        validation_context.root_property = &root_property.?;
        validation_context.defer_next_root_members = true;
        try validateDocumentFieldValueWithContext(&validation_context, root_property.?, value, false);
        // Direct properties, patterns and additionalProperties are dispatched
        // below. Only composition can contribute otherwise-unrecognized keys.
        if (hasComposedObjectCoverage(root_property.?))
            try collectComposedObjectFieldCoverage(&validation_context, root_property.?, root, schema.enforce_types, &root_composition_evaluated_fields, false);
    }
    var it = root.iterator();
    while (it.next()) |entry| {
        const field_name = entry.key_ptr.*;
        const is_ttl_field = schema.ttl_duration_ns > 0 and std.mem.eql(u8, field_name, schema.ttl_field);
        if (is_ttl_field) {
            try validateTtlFieldValue(entry.value_ptr.*);
            // Relational TTL's coordinated observation protocol uses an unsigned
            // row version as its timestamp; document metadata has a signed source.
            if (schema.storage_mode == .relational and entry.value_ptr.* != .null)
                _ = std.math.cast(u64, try parseTtlTimestampNs(entry.value_ptr.*)) orelse return error.InvalidBatchRequest;
        }

        if (document_schema) |resolved_document_schema| {
            if (validation_context.findProperty(resolved_document_schema.properties, field_name)) |property| {
                try validateDocumentFieldValueWithContext(&validation_context, property, entry.value_ptr, schema.enforce_types);
                continue;
            }
        }
        if (is_ttl_field) continue;
        // Document mode preserves the historical convention that underscore
        // fields are out-of-band metadata. A relational row has no generic
        // metadata payload, so accepting an undeclared underscore field would
        // make projection silently discard part of the authoritative value.
        if (schema.storage_mode != .relational and shouldIgnoreSchemaValidationField(field_name)) continue;

        if (document_schema) |resolved_document_schema| {
            if (try validatePatternProperties(&validation_context, field_name, entry.value_ptr, resolved_document_schema.pattern_properties, schema.enforce_types)) {
                continue;
            }
        }
        if (fieldMatchesDynamicTemplates(schema.dynamic_templates, field_name, entry.value_ptr.*)) continue;
        if (document_schema) |resolved_document_schema| {
            if (resolved_document_schema.additional_properties_schema) |additional_properties_schema| {
                try validateDocumentFieldValueWithContext(&validation_context, additional_properties_schema.*, entry.value_ptr, schema.enforce_types);
                continue;
            }
            if (resolved_document_schema.additional_properties_allowed) |allowed| {
                if (!allowed) return error.InvalidBatchRequest;
                continue;
            }
        }
        if (root_composition_evaluated_fields.contains(field_name)) continue;
        if (root_property) |resolved_root_property| {
            if (resolved_root_property.unevaluated_properties_schema) |unevaluated_properties_schema| {
                try validateDocumentFieldValueWithContext(&validation_context, unevaluated_properties_schema.*, entry.value_ptr, schema.enforce_types);
                continue;
            }
            if (resolved_root_property.unevaluated_properties_allowed) |allowed| {
                if (!allowed) return error.InvalidBatchRequest;
                continue;
            }
        }
        if (schema.enforce_types) return error.InvalidBatchRequest;
    }

    // No recursive predicate retains a parsed scalar beyond this point. Free
    // and charge its scratch before CHECK borrows the remaining row allowance.
    validation_context.finishNumeric();
    if (physical_fields.len > 0) {
        var path = std.ArrayListUnmanaged(u8).empty;
        defer path.deinit(alloc);
        try validatePhysicalDocumentValue(alloc, physical_fields, &path, value.*, false);
    }
    if (schema.checks) |checks| if (checks.value.len != 0) {
        if (compiled) |plan| {
            if (plan.historical_checks) {
                const failure = if (json_null_owner) |owner|
                    try plan.checks.?.firstFailureTypedJsonWithExecution(execution, value.*, owner)
                else
                    try plan.checks.?.firstFailureJsonWithExecution(execution, value.*);
                if (failure) |rejection| return rejection.reason;
                return;
            }
            const violation = if (json_null_owner) |owner|
                try plan.checks.?.firstViolationTypedJsonWithExecution(execution, value.*, owner)
            else
                try plan.checks.?.firstViolationJsonWithExecution(execution, value.*);
            if (violation != null) return error.RelationalCheckViolation;
        } else {
            var plan = try CompiledValidationPlan.init(alloc, schema);
            defer plan.deinit(alloc);
            const violation = if (json_null_owner) |owner|
                try plan.checks.?.firstViolationTypedJsonWithExecution(execution, value.*, owner)
            else
                try plan.checks.?.firstViolationJsonWithExecution(execution, value.*);
            if (violation != null) return error.RelationalCheckViolation;
        }
    };
}

fn validatePhysicalDocumentValue(
    alloc: std.mem.Allocator,
    physical_fields: []const PhysicalFieldValidation,
    path: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
    validate_current_path: bool,
) !void {
    if (validate_current_path and value != .null) {
        const start = physicalFieldLowerBound(physical_fields, path.items);
        for (physical_fields[start..]) |field| {
            if (!std.mem.eql(u8, field.source_field, path.items)) break;
            try validatePhysicalFieldValue(field.field_type, value);
        }
    }

    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                if (entry.key_ptr.*.len > 0 and entry.key_ptr.*[0] == '_') continue;
                const previous_len = path.items.len;
                defer path.shrinkRetainingCapacity(previous_len);
                if (previous_len > 0) try path.append(alloc, '.');
                try path.appendSlice(alloc, entry.key_ptr.*);
                try validatePhysicalDocumentValue(alloc, physical_fields, path, entry.value_ptr.*, true);
            }
        },
        // A mapped scalar field may be multi-valued. Validate the mapping once
        // against the complete array, then preserve the same path while walking
        // object items for mappings declared below an array-of-objects field.
        .array => |array| {
            for (array.items) |item| {
                try validatePhysicalDocumentValue(alloc, physical_fields, path, item, false);
            }
        },
        else => {},
    }
}

fn physicalFieldLowerBound(fields: []const PhysicalFieldValidation, path: []const u8) usize {
    var low: usize = 0;
    var high: usize = fields.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        if (std.mem.order(u8, fields[mid].source_field, path) == .lt) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    return low;
}

fn validatePhysicalFieldValue(field_type: storage_schema.AntflyType, value: std.json.Value) !void {
    if (value == .array and field_type != .embedding) {
        for (value.array.items) |item| {
            if (!storage_schema.fieldTypeAcceptsRuntimeValue(field_type, item)) return error.InvalidBatchRequest;
        }
    } else if (!storage_schema.fieldTypeAcceptsRuntimeValue(field_type, value)) {
        return error.InvalidBatchRequest;
    }
}

pub fn globMatch(pattern: []const u8, text: []const u8) bool {
    var pi: usize = 0;
    var ti: usize = 0;
    var star_pi: ?usize = null;
    var star_ti: usize = 0;

    while (ti < text.len) {
        if (pi < pattern.len and (pattern[pi] == text[ti] or pattern[pi] == '?')) {
            pi += 1;
            ti += 1;
        } else if (pi < pattern.len and pattern[pi] == '*') {
            star_pi = pi;
            star_ti = ti;
            pi += 1;
        } else if (star_pi) |sp| {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while (pi < pattern.len and pattern[pi] == '*') pi += 1;
    return pi == pattern.len;
}

/// Match a field name against a JSON Schema `patternProperties` expression
/// using the same regex engine and error mapping as runtime validation.
pub fn patternPropertyMatches(pattern: []const u8, field_name: []const u8) !bool {
    return try regexMatch(pattern, field_name);
}

fn stringifyJsonValue(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
}

/// The embedded protected-table owner consumes these directives before it
/// supplies a physical schema. A generic owner cannot honor them.
pub fn requestsManagedEncryption(root: std.json.ObjectMap) bool {
    var object = root;
    while (true) {
        if (object.contains("managed_encryption")) return true;
        if (object.get("storage_mode")) |mode| {
            if (mode == .string and (std.mem.eql(u8, mode.string, "protected_document") or std.mem.eql(u8, mode.string, "protected_relational"))) return true;
        }
        // Some generic schema setters also accept a create-request wrapper.
        // Only descend through its schema member, never through user fields.
        const wrapped = object.get("schema") orelse return false;
        if (wrapped != .object) return false;
        object = wrapped.object;
    }
}

fn validateSchemaValue(value: std.json.Value, strict_native_keywords: bool) !void {
    const root = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    if (requestsManagedEncryption(root)) return error.InvalidSchemaUpdateRequest;
    if (strict_native_keywords and (root.contains("sql_triggers") or root.contains(@import("table_partitions.zig").field))) return error.InvalidSchemaUpdateRequest;
    if (root.get("version")) |version| if (version != .null) try validateNonNegativeInteger(version);
    if (root.get("storage_mode")) |storage_mode| if (storage_mode != .null) switch (storage_mode) {
        .string => |text| {
            if (std.meta.stringToEnum(StorageMode, text) == null) return error.InvalidSchemaUpdateRequest;
        },
        else => return error.InvalidSchemaUpdateRequest,
    };
    if (root.get("default_type")) |default_type| if (default_type != .null and default_type != .string) return error.InvalidSchemaUpdateRequest;
    const has_ttl = root.get("ttl") != null;
    const has_legacy_ttl = root.get("ttl_duration") != null or root.get("ttl_duration_ns") != null or root.get("ttl_field") != null;
    if (has_ttl and has_legacy_ttl) return error.InvalidSchemaUpdateRequest;
    if (root.get("ttl")) |ttl| try validateTtlConfig(ttl);
    if (root.get("ttl_duration") != null and root.get("ttl_duration_ns") != null) return error.InvalidSchemaUpdateRequest;
    if (root.get("ttl_duration")) |ttl_duration| if (ttl_duration != .null) switch (ttl_duration) {
        .string => |text| _ = try parseTtlDurationNs(text),
        else => return error.InvalidSchemaUpdateRequest,
    };
    if (root.get("ttl_duration_ns")) |ttl_duration_ns| if (ttl_duration_ns != .null) try validateNonNegativeInteger(ttl_duration_ns);
    if (root.get("ttl_field")) |ttl_field| if (ttl_field != .null) switch (ttl_field) {
        .string => |text| {
            if (text.len == 0) return error.InvalidSchemaUpdateRequest;
        },
        else => return error.InvalidSchemaUpdateRequest,
    };
    if (root.get("enforce_types")) |enforce_types| if (enforce_types != .null and enforce_types != .bool) return error.InvalidSchemaUpdateRequest;
    if (root.get("document_schemas")) |document_schemas| if (document_schemas != .null) try validateDocumentSchemas(document_schemas, strict_native_keywords);
    if (root.get("dynamic_templates")) |dynamic_templates| if (dynamic_templates != .null) try validateDynamicTemplates(dynamic_templates);
    if (root.get("index_sort")) |index_sort| if (index_sort != .null) try validateIndexSort(index_sort);
}

fn validateTtlConfig(value: std.json.Value) !void {
    if (value == .null) return;
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };
    var iterator = object.iterator();
    while (iterator.next()) |entry| {
        if (!std.mem.eql(u8, entry.key_ptr.*, "duration") and !std.mem.eql(u8, entry.key_ptr.*, "field")) {
            return error.InvalidSchemaUpdateRequest;
        }
    }
    const duration_value = object.get("duration") orelse return error.InvalidSchemaUpdateRequest;
    const duration = switch (duration_value) {
        .string => |text| try parseTtlDurationNs(text),
        else => return error.InvalidSchemaUpdateRequest,
    };
    if (duration == 0) return error.InvalidSchemaUpdateRequest;
    if (object.get("field")) |field| switch (field) {
        .string => |text| {
            if (text.len == 0) return error.InvalidSchemaUpdateRequest;
        },
        else => return error.InvalidSchemaUpdateRequest,
    };
}

fn validateDocumentSchemas(value: std.json.Value, strict_native_keywords: bool) !void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    var it = object.iterator();
    while (it.next()) |entry| {
        const doc_schema = switch (entry.value_ptr.*) {
            .object => |doc_schema| doc_schema,
            else => return error.InvalidSchemaUpdateRequest,
        };
        const schema_value = doc_schema.get("schema") orelse return error.InvalidSchemaUpdateRequest;
        try validateDocumentSchemaDefinition(schema_value, strict_native_keywords);
    }
}

fn validateDocumentSchemaDefinition(value: std.json.Value, strict_native_keywords: bool) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };
    return validateDocumentSchemaDefinitionWithContext(.{
        .document_root = object,
        .scope_schema = object,
        .strict_native_keywords = strict_native_keywords,
    }, value);
}

fn validateDocumentSchemaDefinitionWithContext(context: SchemaContext, value: std.json.Value) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };
    const current_context = context.child(object);
    if (object.get("$ref")) |ref_value| {
        const ref_path = try parseSchemaRefPath(ref_value);
        if (!isRootSchemaRef(ref_path)) {
            try validateDocumentSchemaDefinitionWithContext(current_context, .{
                .object = try resolveSchemaRef(current_context, ref_path),
            });
        }
    }
    try validateDocumentSchemaKeywords(current_context, object);
}

fn validateNativeSchemaKeywordPlacement(object: std.json.ObjectMap) !void {
    const native = comptime std.StaticStringMap(void).initComptime(.{
        .{ "x-antfly-analyzer", {} },    .{ "x-antfly-dynamic-indexing", {} },
        .{ "x-antfly-field", {} },       .{ "x-antfly-include-in-all", {} },
        .{ "x-antfly-index", {} },       .{ "x-antfly-sql-numeric-modifier", {} },
        .{ "x-antfly-sql-type", {} },    .{ "x-antfly-types", {} },
        .{ "x-antfly-column-name", {} }, .{ "x-antfly-sql-type-id", {} },
    });
    const table_only = comptime std.StaticStringMap(void).initComptime(.{
        .{ "storage_mode", {} },          .{ "default_type", {} },       .{ "enforce_types", {} },
        .{ "document_schemas", {} },      .{ "dynamic_templates", {} },  .{ "index_sort", {} },
        .{ "ttl", {} },                   .{ "ttl_field", {} },          .{ "ttl_duration", {} },
        .{ "ttl_duration_ns", {} },       .{ "relational_indexes", {} }, .{ "unique_constraints", {} },
        .{ "foreign_keys", {} },          .{ "checks", {} },             .{ "column_defaults", {} },
        .{ "generated_columns", {} },     .{ "named_types", {} },        .{ "document_sql_columns", {} },
        .{ "sql_view_requirements", {} },
    });
    for (object.keys()) |key| {
        if (table_only.has(key) or (std.mem.startsWith(u8, key, "x-antfly-") and !native.has(key)))
            return error.InvalidSchemaUpdateRequest;
    }
}

fn validateDocumentSchemaKeywords(context: SchemaContext, object: std.json.ObjectMap) anyerror!void {
    if (context.strict_native_keywords) try validateNativeSchemaKeywordPlacement(object);
    // SQL identities belong to root column properties, never the row object.
    if (object.contains("x-antfly-column-name") or object.contains("x-antfly-sql-type") or object.contains("x-antfly-sql-numeric-modifier") or object.contains("x-antfly-sql-type-id")) return error.InvalidSchemaUpdateRequest;
    if (object.get("type")) |schema_type| {
        if (schema_type != .null) _ = try validateTypeSpecDefinition(schema_type, true);
    }
    if (object.get("format")) |format| {
        if (format != .null and format != .string) return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("nullable")) |nullable| {
        if (nullable != .null and nullable != .bool) return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("x-antfly-include-in-all")) |include_in_all| {
        if (include_in_all != .null) try validateAntflyIncludeInAllDefinition(include_in_all);
    }
    if (object.get("$defs")) |definitions| {
        if (definitions != .null) try validateDefinitionsDefinition(context, definitions);
    }
    if (object.get("properties")) |properties| {
        if (properties != .null) {
            if (properties != .object) return error.InvalidSchemaUpdateRequest;
            var it = properties.object.iterator();
            while (it.next()) |entry| {
                if (isReservedDocumentFieldName(entry.key_ptr.*)) return error.InvalidSchemaUpdateRequest;
                try validatePropertySchemaDefinitionWithContext(context, entry.value_ptr.*);
            }
        }
    }
    if (object.get("required")) |required| {
        if (required != .null) {
            if (required != .array) return error.InvalidSchemaUpdateRequest;
            for (required.array.items) |entry| {
                if (entry != .string) return error.InvalidSchemaUpdateRequest;
            }
        }
    }
    if (object.get("propertyNames")) |property_names| {
        if (property_names != .null) try validatePropertySchemaDefinitionWithContext(context, property_names);
    }
    if (object.get("patternProperties")) |pattern_properties| {
        if (pattern_properties != .null) try validatePatternPropertiesDefinition(context, pattern_properties);
    }
    if (object.get("additionalProperties")) |additional_properties| {
        if (additional_properties != .null and additional_properties != .bool and additional_properties != .object) {
            return error.InvalidSchemaUpdateRequest;
        }
        if (additional_properties == .object) try validatePropertySchemaDefinitionWithContext(context, additional_properties);
    }
    if (object.get("unevaluatedProperties")) |unevaluated_properties| {
        if (unevaluated_properties != .null and unevaluated_properties != .bool and unevaluated_properties != .object) {
            return error.InvalidSchemaUpdateRequest;
        }
        if (unevaluated_properties == .object) try validatePropertySchemaDefinitionWithContext(context, unevaluated_properties);
    }
    if (object.get("dependentRequired")) |dependent_required| {
        if (dependent_required != .null) try validateDependentRequiredDefinition(dependent_required);
    }
    if (object.get("dependentSchemas")) |dependent_schemas| {
        if (dependent_schemas != .null) try validateDependentSchemasDefinition(context, dependent_schemas);
    }
    if (object.get("dependencies")) |dependencies| {
        if (dependencies != .null) try validateDependenciesDefinition(context, dependencies);
    }
    if (object.get("items")) |items| {
        if (items != .null) try validatePropertySchemaDefinitionWithContext(context, items);
    }
    if (object.get("prefixItems")) |prefix_items| {
        if (prefix_items != .null) try validatePrefixItemsDefinition(context, prefix_items);
    }
    try validateAdditionalItemsDefinition(context, object);
    if (object.get("unevaluatedItems")) |unevaluated_items| {
        if (unevaluated_items != .null and unevaluated_items != .bool and unevaluated_items != .object) {
            return error.InvalidSchemaUpdateRequest;
        }
        if (unevaluated_items == .object) try validatePropertySchemaDefinitionWithContext(context, unevaluated_items);
    }
    if (object.get("contains")) |contains| {
        if (contains != .null) try validatePropertySchemaDefinitionWithContext(context, contains);
    }
    if (object.get("const")) |_| {}
    if (object.get("enum")) |enum_values| {
        if (enum_values != .null) try validateEnumDefinition(enum_values);
    }
    if (object.get("minimum")) |minimum| {
        if (minimum != .null) _ = parseJsonNumber(minimum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("maximum")) |maximum| {
        if (maximum != .null) _ = parseJsonNumber(maximum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("exclusiveMinimum")) |exclusive_minimum| {
        if (exclusive_minimum != .null) _ = parseJsonNumber(exclusive_minimum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("exclusiveMaximum")) |exclusive_maximum| {
        if (exclusive_maximum != .null) _ = parseJsonNumber(exclusive_maximum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("multipleOf")) |multiple_of| {
        if (multiple_of != .null) try validatePositiveNumberForDomain(context, multiple_of);
    }
    if (object.get("anyOf")) |any_of| {
        if (any_of != .null) try validateAnyOfDefinition(context, any_of);
    }
    if (object.get("oneOf")) |one_of| {
        if (one_of != .null) try validateOneOfDefinition(context, one_of);
    }
    if (object.get("allOf")) |all_of| {
        if (all_of != .null) try validateAllOfDefinition(context, all_of);
    }
    if (object.get("not")) |not_schema| {
        if (not_schema != .null) try validatePropertySchemaDefinitionWithContext(context, not_schema);
    }
    if (object.get("if")) |if_schema| {
        if (if_schema != .null) try validatePropertySchemaDefinitionWithContext(context, if_schema);
    }
    if (object.get("then")) |then_schema| {
        if (then_schema != .null) try validatePropertySchemaDefinitionWithContext(context, then_schema);
    }
    if (object.get("else")) |else_schema| {
        if (else_schema != .null) try validatePropertySchemaDefinitionWithContext(context, else_schema);
    }
    if ((object.get("then") != null or object.get("else") != null) and object.get("if") == null) {
        return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("pattern")) |pattern| {
        if (pattern != .null) {
            if (pattern != .string) return error.InvalidSchemaUpdateRequest;
            try validateRegexPattern(pattern.string);
        }
    }
    if (object.get("minLength")) |min_length| {
        if (min_length != .null) try validateNonNegativeInteger(min_length);
    }
    if (object.get("maxLength")) |max_length| {
        if (max_length != .null) try validateNonNegativeInteger(max_length);
    }
    if (object.get("minProperties")) |min_properties| {
        if (min_properties != .null) try validateNonNegativeInteger(min_properties);
    }
    if (object.get("maxProperties")) |max_properties| {
        if (max_properties != .null) try validateNonNegativeInteger(max_properties);
    }
    if (object.get("minItems")) |min_items| {
        if (min_items != .null) try validateNonNegativeInteger(min_items);
    }
    if (object.get("maxItems")) |max_items| {
        if (max_items != .null) try validateNonNegativeInteger(max_items);
    }
    if (object.get("minContains")) |min_contains| {
        if (min_contains != .null) try validateNonNegativeInteger(min_contains);
    }
    if (object.get("maxContains")) |max_contains| {
        if (max_contains != .null) try validateNonNegativeInteger(max_contains);
    }
    if ((object.get("minContains") != null or object.get("maxContains") != null) and object.get("contains") == null) {
        return error.InvalidSchemaUpdateRequest;
    }
}

fn validatePropertySchemaDefinition(value: std.json.Value) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };
    return validatePropertySchemaDefinitionWithContext(.{
        .document_root = object,
        .scope_schema = object,
    }, value);
}

fn validatePropertySchemaDefinitionWithContext(context: SchemaContext, value: std.json.Value) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };
    const current_context = context.child(object);
    if (object.get("$ref")) |ref_value| {
        const ref_path = try parseSchemaRefPath(ref_value);
        if (!isRootSchemaRef(ref_path)) {
            try validatePropertySchemaDefinitionWithContext(current_context, .{
                .object = try resolveSchemaRef(current_context, ref_path),
            });
        }
    }
    try validatePropertyScalarKeywords(current_context, object);
    var children: PropertySchemaChildren = .{ .object = object };
    while (try children.next()) |child| try validatePropertySchemaDefinitionWithContext(current_context, child);
}

// Scalar validation and child discovery return before descending. Keeping the
// keyword dispatch frame alive across every child exhausts small LLVM Debug
// worker stacks even when the JSON/schema depth itself is bounded.
noinline fn validatePropertyScalarKeywords(context: SchemaContext, object: std.json.ObjectMap) anyerror!void {
    if (context.strict_native_keywords) try validateNativeSchemaKeywordPlacement(object);
    if (object.get("type")) |schema_type| {
        if (schema_type != .null) _ = try validateTypeSpecDefinition(schema_type, false);
    }
    if (object.get("format")) |format| {
        if (format != .null and format != .string) return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("nullable")) |nullable| {
        if (nullable != .null and nullable != .bool) return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("x-antfly-types")) |antfly_types| {
        if (antfly_types != .null) try validateAntflyTypesDefinition(antfly_types);
    }
    if (object.get("x-antfly-field")) |antfly_field| {
        if (antfly_field != .null) try validateFieldMappingObject(antfly_field, true);
    }
    if (object.get("x-antfly-analyzer")) |analyzer| {
        if (analyzer != .null and analyzer != .string) return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("x-antfly-index")) |antfly_index| {
        if (antfly_index != .null and antfly_index != .bool) return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("x-antfly-include-in-all")) |include_in_all| {
        if (include_in_all != .null) try validateAntflyIncludeInAllDefinition(include_in_all);
    }
    if (object.get("required")) |required| {
        if (required != .null) {
            if (required != .array) return error.InvalidSchemaUpdateRequest;
            for (required.array.items) |entry| {
                if (entry != .string) return error.InvalidSchemaUpdateRequest;
            }
        }
    }
    if (object.get("dependentRequired")) |dependent_required| {
        if (dependent_required != .null) try validateDependentRequiredDefinition(dependent_required);
    }
    if (object.get("const")) |_| {}
    if (object.get("enum")) |enum_values| {
        if (enum_values != .null) try validateEnumDefinition(enum_values);
    }
    if (object.get("minimum")) |minimum| {
        if (minimum != .null) _ = parseJsonNumber(minimum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("maximum")) |maximum| {
        if (maximum != .null) _ = parseJsonNumber(maximum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("exclusiveMinimum")) |exclusive_minimum| {
        if (exclusive_minimum != .null) _ = parseJsonNumber(exclusive_minimum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("exclusiveMaximum")) |exclusive_maximum| {
        if (exclusive_maximum != .null) _ = parseJsonNumber(exclusive_maximum) catch return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("multipleOf")) |multiple_of| {
        if (multiple_of != .null) try validatePositiveNumberForDomain(context, multiple_of);
    }
    if ((object.get("then") != null or object.get("else") != null) and object.get("if") == null) {
        return error.InvalidSchemaUpdateRequest;
    }
    if (object.get("pattern")) |pattern| {
        if (pattern != .null) {
            if (pattern != .string) return error.InvalidSchemaUpdateRequest;
            try validateRegexPattern(pattern.string);
        }
    }
    if (object.get("minLength")) |min_length| {
        if (min_length != .null) try validateNonNegativeInteger(min_length);
    }
    if (object.get("maxLength")) |max_length| {
        if (max_length != .null) try validateNonNegativeInteger(max_length);
    }
    if (object.get("minProperties")) |min_properties| {
        if (min_properties != .null) try validateNonNegativeInteger(min_properties);
    }
    if (object.get("maxProperties")) |max_properties| {
        if (max_properties != .null) try validateNonNegativeInteger(max_properties);
    }
    if (object.get("minItems")) |min_items| {
        if (min_items != .null) try validateNonNegativeInteger(min_items);
    }
    if (object.get("maxItems")) |max_items| {
        if (max_items != .null) try validateNonNegativeInteger(max_items);
    }
    if (object.get("minContains")) |min_contains| {
        if (min_contains != .null) try validateNonNegativeInteger(min_contains);
    }
    if (object.get("maxContains")) |max_contains| {
        if (max_contains != .null) try validateNonNegativeInteger(max_contains);
    }
    if (object.get("uniqueItems")) |unique_items| {
        if (unique_items != .null and unique_items != .bool) return error.InvalidSchemaUpdateRequest;
    }
    if ((object.get("minContains") != null or object.get("maxContains") != null) and object.get("contains") == null) {
        return error.InvalidSchemaUpdateRequest;
    }
}

// The iterator owns only a position in the immutable JSON tree. Its keyword
// validation scratch is reclaimed before recursion, with no heap work list or
// allocation proportional to the width of a schema.
const PropertySchemaChildren = struct {
    object: std.json.ObjectMap,
    keyword_index: usize = 0,
    child_index: usize = 0,

    const Child = enum { object, schema, pattern, boolean_schema, dependencies, array, additional_items };
    const keywords = std.StaticStringMap(Child).initComptime(.{
        .{ "$defs", .object },
        .{ "properties", .object },
        .{ "propertyNames", .schema },
        .{ "patternProperties", .pattern },
        .{ "additionalProperties", .boolean_schema },
        .{ "unevaluatedProperties", .boolean_schema },
        .{ "dependentSchemas", .object },
        .{ "dependencies", .dependencies },
        .{ "items", .schema },
        .{ "prefixItems", .array },
        .{ "additionalItems", .additional_items },
        .{ "unevaluatedItems", .boolean_schema },
        .{ "contains", .schema },
        .{ "anyOf", .array },
        .{ "oneOf", .array },
        .{ "allOf", .array },
        .{ "not", .schema },
        .{ "if", .schema },
        .{ "then", .schema },
        .{ "else", .schema },
    });

    noinline fn next(self: *@This()) !?std.json.Value {
        while (self.keyword_index < self.object.count()) {
            const key = self.object.keys()[self.keyword_index];
            const value = self.object.values()[self.keyword_index];
            const kind = keywords.get(key);
            if (value != .null and kind != null) switch (kind.?) {
                .object, .pattern, .dependencies => {
                    if (value != .object) return error.InvalidSchemaUpdateRequest;
                    while (self.child_index < value.object.count()) {
                        const index = self.child_index;
                        self.child_index += 1;
                        const child = value.object.values()[index];
                        if (kind.? == .dependencies and child == .array) {
                            for (child.array.items) |required| if (required != .string) return error.InvalidSchemaUpdateRequest;
                            continue;
                        }
                        if (kind.? == .pattern and try regexMatch(value.object.keys()[index], "_id")) {
                            if (documentPropertySchemaValueContainsSortableMapping(child)) return error.InvalidSchemaUpdateRequest;
                        }
                        return child;
                    }
                },
                .array => {
                    if (value != .array) return error.InvalidSchemaUpdateRequest;
                    if (self.child_index < value.array.items.len) {
                        const index = self.child_index;
                        self.child_index += 1;
                        return value.array.items[index];
                    }
                },
                .schema, .boolean_schema, .additional_items => {
                    if (kind.? == .additional_items) {
                        if (self.object.get("prefixItems") == null or self.object.get("items") != null) return error.InvalidSchemaUpdateRequest;
                    }
                    self.keyword_index += 1;
                    self.child_index = 0;
                    if (kind.? != .schema and value == .bool) continue;
                    return value;
                },
            };
            self.keyword_index += 1;
            self.child_index = 0;
        }
        return null;
    }
};

fn validateEnumDefinition(value: std.json.Value) !void {
    if (value != .array) return error.InvalidSchemaUpdateRequest;
}

fn validateAntflyTypesDefinition(value: std.json.Value) !void {
    if (value != .array) return error.InvalidSchemaUpdateRequest;
    for (value.array.items) |entry| {
        const type_name = switch (entry) {
            .string => |name| name,
            else => return error.InvalidSchemaUpdateRequest,
        };
        _ = try validateTypeName(type_name, false);
    }
}

fn validateAntflyIncludeInAllDefinition(value: std.json.Value) !void {
    switch (value) {
        .bool => {},
        .array => |arr| {
            for (arr.items) |entry| {
                if (entry != .string) return error.InvalidSchemaUpdateRequest;
            }
        },
        else => return error.InvalidSchemaUpdateRequest,
    }
}

fn validatePositiveNumberForDomain(context: SchemaContext, value: std.json.Value) !void {
    if (!context.numeric_domain) return validatePositiveNumber(value);
    switch (value) {
        .integer => |number| if (number <= 0) return error.InvalidSchemaUpdateRequest,
        .float => |number| if (!std.math.isFinite(number) or number <= 0) return error.InvalidSchemaUpdateRequest,
        .number_string => |text| {
            const number = normalizeJsonDecimal(text) orelse return error.InvalidSchemaUpdateRequest;
            if (number.zero or number.negative) return error.InvalidSchemaUpdateRequest;
        },
        else => return error.InvalidSchemaUpdateRequest,
    }
}

fn validatePositiveNumber(value: std.json.Value) !void {
    const parsed = parseJsonNumber(value) catch return error.InvalidSchemaUpdateRequest;
    if (parsed <= 0) return error.InvalidSchemaUpdateRequest;
}

fn parseSchemaRefPath(value: std.json.Value) ![]const u8 {
    return switch (value) {
        .string => |ref_path| ref_path,
        else => error.InvalidSchemaUpdateRequest,
    };
}

fn isRootSchemaRef(ref_path: []const u8) bool {
    return std.mem.eql(u8, ref_path, "#");
}

fn hasRefSiblings(object: std.json.ObjectMap) bool {
    var it = object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "$ref")) continue;
        if (std.mem.eql(u8, entry.key_ptr.*, "$defs")) continue;
        return true;
    }
    return false;
}

fn resolveSchemaObject(context: SchemaContext, object: std.json.ObjectMap) !std.json.ObjectMap {
    if (object.get("$ref")) |ref_value| {
        const ref_path = try parseSchemaRefPath(ref_value);
        return try resolveSchemaRef(context, ref_path);
    }
    return object;
}

fn resolveSchemaRef(context: SchemaContext, ref_path: []const u8) !std.json.ObjectMap {
    if (isRootSchemaRef(ref_path)) return context.document_root;
    if (!std.mem.startsWith(u8, ref_path, "#/")) return error.InvalidSchemaUpdateRequest;

    return resolveSchemaRefWithin(context.scope_schema, ref_path) catch |scope_err| blk: {
        if (resolveSchemaRefWithin(context.document_root, ref_path)) |resolved| break :blk resolved else |root_err| {
            if (scope_err == error.InvalidSchemaUpdateRequest and root_err == error.InvalidSchemaUpdateRequest) {
                return error.InvalidSchemaUpdateRequest;
            }
            return root_err;
        }
    };
}

fn resolveSchemaRefWithin(root_schema: std.json.ObjectMap, ref_path: []const u8) !std.json.ObjectMap {
    var current: std.json.Value = .{ .object = root_schema };
    var tokens = std.mem.tokenizeScalar(u8, ref_path[2..], '/');
    while (tokens.next()) |token| {
        current = switch (current) {
            .object => |object| try resolveSchemaRefToken(object, token),
            else => return error.InvalidSchemaUpdateRequest,
        };
    }

    return switch (current) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };
}

fn resolveSchemaRefToken(object: std.json.ObjectMap, token: []const u8) !std.json.Value {
    if (std.mem.indexOfScalar(u8, token, '~') == null) {
        return object.get(token) orelse return error.InvalidSchemaUpdateRequest;
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        if (try jsonPointerTokenMatches(token, entry.key_ptr.*)) return entry.value_ptr.*;
    }
    return error.InvalidSchemaUpdateRequest;
}

fn jsonPointerTokenMatches(encoded_token: []const u8, key: []const u8) !bool {
    var token_index: usize = 0;
    var key_index: usize = 0;
    while (token_index < encoded_token.len and key_index < key.len) {
        const decoded: u8 = blk: {
            switch (encoded_token[token_index]) {
                '~' => {
                    token_index += 1;
                    if (token_index >= encoded_token.len) return error.InvalidSchemaUpdateRequest;
                    break :blk switch (encoded_token[token_index]) {
                        '0' => @as(u8, '~'),
                        '1' => @as(u8, '/'),
                        else => return error.InvalidSchemaUpdateRequest,
                    };
                },
                else => break :blk encoded_token[token_index],
            }
        };
        if (decoded != key[key_index]) return false;
        token_index += 1;
        key_index += 1;
    }
    return token_index == encoded_token.len and key_index == key.len;
}

fn validateTypeSpecDefinition(value: std.json.Value, require_object_only: bool) !ParsedTypeSpec {
    return switch (value) {
        .string => |schema_type_name| blk: {
            const validated_type = try validateTypeName(schema_type_name, require_object_only);
            break :blk .{
                .field_type = validated_type,
                .integer_only = std.mem.eql(u8, validated_type, "integer"),
            };
        },
        .array => |schema_types| try validateTypeArrayDefinition(schema_types, require_object_only),
        else => return error.InvalidSchemaUpdateRequest,
    };
}

fn validateTypeArrayDefinition(value: std.json.Array, require_object_only: bool) !ParsedTypeSpec {
    var parsed = ParsedTypeSpec{};
    if (value.items.len == 0) return error.InvalidSchemaUpdateRequest;

    for (value.items) |entry| {
        const schema_type_name = switch (entry) {
            .string => |schema_type_name| schema_type_name,
            else => return error.InvalidSchemaUpdateRequest,
        };
        if (std.mem.eql(u8, schema_type_name, "null")) {
            if (parsed.allows_null) return error.InvalidSchemaUpdateRequest;
            parsed.allows_null = true;
            continue;
        }
        if (parsed.field_type != null) return error.InvalidSchemaUpdateRequest;
        parsed.field_type = try validateTypeName(schema_type_name, require_object_only);
        parsed.integer_only = std.mem.eql(u8, parsed.field_type.?, "integer");
    }

    if (parsed.field_type == null and !parsed.allows_null) return error.InvalidSchemaUpdateRequest;
    return parsed;
}

fn validateTypeName(schema_type_name: []const u8, require_object_only: bool) ![]const u8 {
    if (!require_object_only and std.meta.stringToEnum(@import("../sql/range/value.zig").Kind, schema_type_name) != null) return schema_type_name;
    if (require_object_only) {
        if (!std.mem.eql(u8, schema_type_name, "object")) return error.InvalidSchemaUpdateRequest;
        return schema_type_name;
    }
    if (std.mem.eql(u8, schema_type_name, "text") or
        std.mem.eql(u8, schema_type_name, "keyword") or
        std.mem.eql(u8, schema_type_name, "link") or
        std.mem.eql(u8, schema_type_name, "blob") or
        std.mem.eql(u8, schema_type_name, "html") or
        std.mem.eql(u8, schema_type_name, "search_as_you_type") or
        std.mem.eql(u8, schema_type_name, "substring") or
        std.mem.eql(u8, schema_type_name, "string") or
        std.mem.eql(u8, schema_type_name, "number") or
        std.mem.eql(u8, schema_type_name, "integer") or
        std.mem.eql(u8, schema_type_name, "null") or
        std.mem.eql(u8, schema_type_name, "numeric") or
        std.mem.eql(u8, schema_type_name, "boolean") or
        std.mem.eql(u8, schema_type_name, "datetime") or
        std.mem.eql(u8, schema_type_name, "geopoint") or
        std.mem.eql(u8, schema_type_name, "geoshape") or
        std.mem.eql(u8, schema_type_name, "embedding") or
        std.mem.eql(u8, schema_type_name, "json") or
        std.mem.eql(u8, schema_type_name, "sql_array") or
        std.mem.eql(u8, schema_type_name, "sql_enum") or
        std.mem.eql(u8, schema_type_name, "object") or
        std.mem.eql(u8, schema_type_name, "array"))
    {
        return schema_type_name;
    }
    return error.InvalidSchemaUpdateRequest;
}

fn validateDependentRequiredDefinition(value: std.json.Value) !void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    var it = object.iterator();
    while (it.next()) |entry| {
        const required = switch (entry.value_ptr.*) {
            .array => |required| required,
            else => return error.InvalidSchemaUpdateRequest,
        };
        for (required.items) |required_value| {
            if (required_value != .string) return error.InvalidSchemaUpdateRequest;
        }
    }
}

fn validateDefinitionsDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    var it = object.iterator();
    while (it.next()) |entry| {
        try validatePropertySchemaDefinitionWithContext(context, entry.value_ptr.*);
    }
}

fn validateDependentSchemasDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    var it = object.iterator();
    while (it.next()) |entry| {
        try validatePropertySchemaDefinitionWithContext(context, entry.value_ptr.*);
    }
}

fn validateDependenciesDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    var it = object.iterator();
    while (it.next()) |entry| {
        switch (entry.value_ptr.*) {
            .array => {
                for (entry.value_ptr.array.items) |required_value| {
                    if (required_value != .string) return error.InvalidSchemaUpdateRequest;
                }
            },
            .object => try validatePropertySchemaDefinitionWithContext(context, entry.value_ptr.*),
            else => return error.InvalidSchemaUpdateRequest,
        }
    }
}

fn validatePatternPropertiesDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    var it = object.iterator();
    while (it.next()) |entry| {
        try validatePropertySchemaDefinitionWithContext(context, entry.value_ptr.*);
        if (try regexMatch(entry.key_ptr.*, "_id")) {
            if (documentPropertySchemaValueContainsSortableMapping(entry.value_ptr.*)) return error.InvalidSchemaUpdateRequest;
        }
    }
}

fn validatePrefixItemsDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    if (value != .array) return error.InvalidSchemaUpdateRequest;
    for (value.array.items) |item| try validatePropertySchemaDefinitionWithContext(context, item);
}

fn validateAnyOfDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    if (value != .array) return error.InvalidSchemaUpdateRequest;
    for (value.array.items) |variant| try validatePropertySchemaDefinitionWithContext(context, variant);
}

fn validateOneOfDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    if (value != .array) return error.InvalidSchemaUpdateRequest;
    for (value.array.items) |variant| try validatePropertySchemaDefinitionWithContext(context, variant);
}

fn validateAllOfDefinition(context: SchemaContext, value: std.json.Value) anyerror!void {
    if (value != .array) return error.InvalidSchemaUpdateRequest;
    for (value.array.items) |variant| try validatePropertySchemaDefinitionWithContext(context, variant);
}

fn validateAdditionalItemsDefinition(context: SchemaContext, object: std.json.ObjectMap) anyerror!void {
    const additional_items = object.get("additionalItems") orelse return;
    if (additional_items == .null) return;
    if (object.get("prefixItems") == null) return error.InvalidSchemaUpdateRequest;
    if (object.get("items") != null) return error.InvalidSchemaUpdateRequest;
    if (additional_items != .bool and additional_items != .object) return error.InvalidSchemaUpdateRequest;
    if (additional_items == .object) try validatePropertySchemaDefinitionWithContext(context, additional_items);
}

fn validateDynamicTemplates(value: std.json.Value) !void {
    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| try validateDynamicTemplate(entry.value_ptr.*);
        },
        .array => |array| {
            for (array.items) |entry| try validateDynamicTemplate(entry);
        },
        else => return error.InvalidSchemaUpdateRequest,
    }
}

fn validateDynamicTemplate(value: std.json.Value) !void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidSchemaUpdateRequest,
    };

    var keys = object.iterator();
    while (keys.next()) |entry| {
        if (!isKnownDynamicTemplateKey(entry.key_ptr.*)) return error.InvalidSchemaUpdateRequest;
    }

    if (object.get("name")) |name| if (name != .null and name != .string) return error.InvalidSchemaUpdateRequest;
    if (object.get("match")) |match| if (match != .null and match != .string) return error.InvalidSchemaUpdateRequest;
    if (object.get("unmatch")) |unmatch| if (unmatch != .null and unmatch != .string) return error.InvalidSchemaUpdateRequest;
    if (object.get("path_match")) |path_match| if (path_match != .null and path_match != .string) return error.InvalidSchemaUpdateRequest;
    if (object.get("path_unmatch")) |path_unmatch| if (path_unmatch != .null and path_unmatch != .string) return error.InvalidSchemaUpdateRequest;
    if (object.get("match_mapping_type")) |match_mapping_type| {
        if (match_mapping_type != .null and match_mapping_type != .string) return error.InvalidSchemaUpdateRequest;
        if (match_mapping_type == .string and
            !std.mem.eql(u8, match_mapping_type.string, "string") and
            !std.mem.eql(u8, match_mapping_type.string, "number") and
            !std.mem.eql(u8, match_mapping_type.string, "boolean") and
            !std.mem.eql(u8, match_mapping_type.string, "date") and
            !std.mem.eql(u8, match_mapping_type.string, "object"))
        {
            return error.InvalidSchemaUpdateRequest;
        }
    }

    const mapping = object.get("mapping") orelse return error.InvalidSchemaUpdateRequest;
    try validateFieldMappingObject(mapping, false);
    if (dynamicTemplateTargetsReservedId(object, mapping)) return error.InvalidSchemaUpdateRequest;
}

fn isKnownDynamicTemplateKey(key: []const u8) bool {
    return std.mem.eql(u8, key, "name") or
        std.mem.eql(u8, key, "match") or
        std.mem.eql(u8, key, "unmatch") or
        std.mem.eql(u8, key, "path_match") or
        std.mem.eql(u8, key, "path_unmatch") or
        std.mem.eql(u8, key, "match_mapping_type") or
        std.mem.eql(u8, key, "mapping");
}

fn isReservedDocumentFieldName(name: []const u8) bool {
    return std.mem.eql(u8, name, "_id");
}

fn dynamicTemplateTargetsReservedId(object: std.json.ObjectMap, mapping: std.json.Value) bool {
    const exact_target =
        optionalStringEquals(object.get("path_match"), "_id") or
        optionalStringEquals(object.get("match"), "_id");
    if (exact_target) return true;
    if (!fieldMappingValueContainsSortable(mapping)) return false;
    if (!dynamicTemplateMayMatchReservedId(object)) return false;
    return true;
}

fn optionalStringEquals(value: ?std.json.Value, expected: []const u8) bool {
    const resolved = value orelse return false;
    return resolved == .string and std.mem.eql(u8, resolved.string, expected);
}

fn dynamicTemplateMayMatchReservedId(object: std.json.ObjectMap) bool {
    const reserved = "_id";
    if (object.get("match")) |match| {
        if (match == .string and !globMatch(match.string, reserved)) return false;
    }
    if (object.get("unmatch")) |unmatch| {
        if (unmatch == .string and globMatch(unmatch.string, reserved)) return false;
    }
    if (object.get("path_match")) |path_match| {
        if (path_match == .string and !pathGlobMayMatchReservedId(path_match.string)) return false;
    }
    if (object.get("path_unmatch")) |path_unmatch| {
        if (path_unmatch == .string and globMatch(path_unmatch.string, reserved)) return false;
    }
    return true;
}

fn pathGlobMayMatchReservedId(pattern: []const u8) bool {
    if (globMatch(pattern, "_id")) return true;

    var rest = pattern;
    while (true) {
        const dot = std.mem.indexOfScalar(u8, rest, '.');
        const segment = if (dot) |idx| rest[0..idx] else rest;
        if (globMatch(segment, "_id")) return true;
        if (dot) |idx| {
            rest = rest[idx + 1 ..];
        } else {
            return false;
        }
    }
}

fn fieldMappingValueContainsSortable(mapping: std.json.Value) bool {
    if (mapping != .object) return false;
    if (mapping.object.get("sortable")) |sortable| {
        if (sortable == .bool and sortable.bool) return true;
    }
    if (mapping.object.get("fields")) |fields| {
        if (fields == .object) {
            var it = fields.object.iterator();
            while (it.next()) |entry| {
                if (fieldMappingValueContainsSortable(entry.value_ptr.*)) return true;
            }
        }
    }
    return false;
}

fn documentPropertySchemaValueContainsSortableMapping(value: std.json.Value) bool {
    switch (value) {
        .object => |object| {
            if (object.get("x-antfly-field")) |mapping| {
                if (fieldMappingValueContainsSortable(mapping)) return true;
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "x-antfly-field")) continue;
                if (documentPropertySchemaValueContainsSortableMapping(entry.value_ptr.*)) return true;
            }
            return false;
        },
        .array => |array| {
            for (array.items) |item| {
                if (documentPropertySchemaValueContainsSortableMapping(item)) return true;
            }
            return false;
        },
        else => return false,
    }
}

fn validateFieldMappingObject(mapping: std.json.Value, allow_fields: bool) !void {
    if (mapping == .null) return error.InvalidSchemaUpdateRequest;
    if (mapping != .object) return error.InvalidSchemaUpdateRequest;
    var keys = mapping.object.iterator();
    while (keys.next()) |entry| {
        if (!isKnownFieldMappingKey(entry.key_ptr.*, allow_fields)) return error.InvalidSchemaUpdateRequest;
    }
    if (mapping.object.get("type")) |mapping_type| {
        if (mapping_type != .null and
            (mapping_type != .string or !mappingTypeIsKnown(mapping_type.string)))
        {
            return error.InvalidSchemaUpdateRequest;
        }
    }
    if (mapping.object.get("analyzer")) |analyzer| if (analyzer != .null and analyzer != .string) return error.InvalidSchemaUpdateRequest;
    if (mapping.object.get("index")) |index| if (index != .null and index != .bool) return error.InvalidSchemaUpdateRequest;
    if (mapping.object.get("store")) |store| if (store != .null and store != .bool) return error.InvalidSchemaUpdateRequest;
    if (mapping.object.get("doc_values") != null) return error.InvalidSchemaUpdateRequest;
    if (mapping.object.get("sortable")) |sortable| if (sortable != .null and sortable != .bool) return error.InvalidSchemaUpdateRequest;
    if (mapping.object.get("missing_null_policy")) |policy| {
        if (policy != .null and policy != .string) return error.InvalidSchemaUpdateRequest;
        if (policy == .string and storage_schema.parseMissingNullPolicy(policy.string) == null) return error.InvalidSchemaUpdateRequest;
    }
    if (mapping.object.get("include_in_all")) |include_in_all| if (include_in_all != .null and include_in_all != .bool) return error.InvalidSchemaUpdateRequest;
    if (mapping.object.get("fields")) |fields| {
        if (!allow_fields) return error.InvalidSchemaUpdateRequest;
        if (fields != .object) return error.InvalidSchemaUpdateRequest;
        var it = fields.object.iterator();
        while (it.next()) |entry| {
            if (!isValidMappingSubfieldName(entry.key_ptr.*)) return error.InvalidSchemaUpdateRequest;
            try validateFieldMappingObject(entry.value_ptr.*, false);
        }
    }
    if (mapping.object.get("sortable")) |sortable| {
        if (sortable == .bool and sortable.bool) {
            const mapping_type = mapping.object.get("type") orelse return error.InvalidSchemaUpdateRequest;
            if (mapping_type != .string or !mappingTypeCanSort(mapping_type.string)) return error.InvalidSchemaUpdateRequest;
        }
    }
}

fn validateFieldMappingSchemaCompatibility(
    schema_type: ?[]const u8,
    mapping: ?DynamicTemplate,
) !void {
    const resolved_schema_type = schema_type orelse return;
    const resolved_mapping = mapping orelse return;
    if (!fieldMappingAcceptsSchemaType(resolved_mapping.field_type orelse "text", resolved_schema_type)) {
        return error.InvalidSchemaUpdateRequest;
    }
    for (resolved_mapping.fields) |subfield| {
        try validateFieldMappingSchemaCompatibility(resolved_schema_type, subfield);
    }
}

fn fieldMappingAcceptsSchemaType(mapping_type: []const u8, schema_type: []const u8) bool {
    if (std.mem.eql(u8, mapping_type, "text") or
        std.mem.eql(u8, mapping_type, "keyword") or
        std.mem.eql(u8, mapping_type, "link") or
        std.mem.eql(u8, mapping_type, "blob") or
        std.mem.eql(u8, mapping_type, "html") or
        std.mem.eql(u8, mapping_type, "search_as_you_type") or
        std.mem.eql(u8, mapping_type, "substring"))
    {
        return schemaTypeIsString(schema_type);
    }
    if (std.mem.eql(u8, mapping_type, "numeric") or
        std.mem.eql(u8, mapping_type, "number") or
        std.mem.eql(u8, mapping_type, "integer"))
    {
        return schemaTypeIsNumeric(schema_type);
    }
    if (std.mem.eql(u8, mapping_type, "boolean") or std.mem.eql(u8, mapping_type, "bool")) {
        return std.mem.eql(u8, schema_type, "boolean");
    }
    if (std.mem.eql(u8, mapping_type, "datetime") or
        std.mem.eql(u8, mapping_type, "date") or
        std.mem.eql(u8, mapping_type, "timestamp"))
    {
        return std.mem.eql(u8, schema_type, "datetime") or
            std.mem.eql(u8, schema_type, "integer") or
            schemaTypeIsString(schema_type);
    }
    if (std.mem.eql(u8, mapping_type, "geopoint") or
        std.mem.eql(u8, mapping_type, "geo_point") or
        std.mem.eql(u8, mapping_type, "geoshape") or
        std.mem.eql(u8, mapping_type, "geo_shape"))
    {
        return std.mem.eql(u8, schema_type, "object");
    }
    if (std.mem.eql(u8, mapping_type, "embedding")) {
        return std.mem.eql(u8, schema_type, "array");
    }
    return false;
}

fn schemaTypeIsString(schema_type: []const u8) bool {
    return std.mem.eql(u8, schema_type, "string") or
        std.mem.eql(u8, schema_type, "text") or
        std.mem.eql(u8, schema_type, "keyword") or
        std.mem.eql(u8, schema_type, "link") or
        std.mem.eql(u8, schema_type, "blob") or
        std.mem.eql(u8, schema_type, "html") or
        std.mem.eql(u8, schema_type, "search_as_you_type") or
        std.mem.eql(u8, schema_type, "substring");
}

fn schemaTypeIsNumeric(schema_type: []const u8) bool {
    return std.mem.eql(u8, schema_type, "number") or
        std.mem.eql(u8, schema_type, "integer") or
        std.mem.eql(u8, schema_type, "numeric");
}

fn isKnownFieldMappingKey(key: []const u8, allow_fields: bool) bool {
    return std.mem.eql(u8, key, "type") or
        std.mem.eql(u8, key, "analyzer") or
        std.mem.eql(u8, key, "index") or
        std.mem.eql(u8, key, "store") or
        std.mem.eql(u8, key, "sortable") or
        std.mem.eql(u8, key, "missing_null_policy") or
        std.mem.eql(u8, key, "include_in_all") or
        (allow_fields and std.mem.eql(u8, key, "fields")) or
        std.mem.eql(u8, key, "doc_values");
}

fn isValidMappingSubfieldName(name: []const u8) bool {
    if (name.len == 0) return false;
    return std.mem.indexOfScalar(u8, name, '.') == null;
}

fn validateIndexSort(value: std.json.Value) !void {
    const array = switch (value) {
        .array => |array| array,
        else => return error.InvalidSchemaUpdateRequest,
    };
    if (array.items.len == 0) return error.InvalidSchemaUpdateRequest;
    for (array.items) |entry| {
        const object = switch (entry) {
            .object => |object| object,
            else => return error.InvalidSchemaUpdateRequest,
        };
        const field = object.get("field") orelse return error.InvalidSchemaUpdateRequest;
        if (field != .string or field.string.len == 0) return error.InvalidSchemaUpdateRequest;
        if (object.get("order")) |order| {
            if (order != .string) return error.InvalidSchemaUpdateRequest;
            if (!std.mem.eql(u8, order.string, "asc") and !std.mem.eql(u8, order.string, "desc")) {
                return error.InvalidSchemaUpdateRequest;
            }
        }
        if (object.get("desc")) |desc| {
            if (desc != .bool) return error.InvalidSchemaUpdateRequest;
            if (object.get("order") != null) return error.InvalidSchemaUpdateRequest;
        }
    }
}

fn mappingTypeCanSort(mapping_type: []const u8) bool {
    return std.mem.eql(u8, mapping_type, "keyword") or
        std.mem.eql(u8, mapping_type, "numeric") or
        std.mem.eql(u8, mapping_type, "number") or
        std.mem.eql(u8, mapping_type, "integer") or
        std.mem.eql(u8, mapping_type, "boolean") or
        std.mem.eql(u8, mapping_type, "bool") or
        std.mem.eql(u8, mapping_type, "datetime") or
        std.mem.eql(u8, mapping_type, "date") or
        std.mem.eql(u8, mapping_type, "timestamp") or
        std.mem.eql(u8, mapping_type, "link");
}

pub fn runtimeFieldTypeFromName(field_type: []const u8) ?storage_schema.AntflyType {
    if (std.mem.eql(u8, field_type, "text")) return .text;
    if (std.mem.eql(u8, field_type, "keyword")) return .keyword;
    if (std.mem.eql(u8, field_type, "numeric") or
        std.mem.eql(u8, field_type, "number") or
        std.mem.eql(u8, field_type, "integer")) return .numeric;
    if (std.mem.eql(u8, field_type, "embedding")) return .embedding;
    if (std.mem.eql(u8, field_type, "link")) return .link;
    if (std.mem.eql(u8, field_type, "boolean") or std.mem.eql(u8, field_type, "bool")) return .boolean;
    if (std.mem.eql(u8, field_type, "datetime") or
        std.mem.eql(u8, field_type, "date") or
        std.mem.eql(u8, field_type, "timestamp")) return .datetime;
    if (std.mem.eql(u8, field_type, "geopoint") or std.mem.eql(u8, field_type, "geo_point")) return .geopoint;
    if (std.mem.eql(u8, field_type, "geoshape") or std.mem.eql(u8, field_type, "geo_shape")) return .geoshape;
    if (std.mem.eql(u8, field_type, "blob")) return .blob;
    if (std.mem.eql(u8, field_type, "html")) return .html;
    if (std.mem.eql(u8, field_type, "search_as_you_type")) return .search_as_you_type;
    if (std.mem.eql(u8, field_type, "substring")) return .substring;
    return null;
}

fn mappingTypeIsKnown(mapping_type: []const u8) bool {
    return mappingTypeCanSort(mapping_type) or
        std.mem.eql(u8, mapping_type, "text") or
        std.mem.eql(u8, mapping_type, "html") or
        std.mem.eql(u8, mapping_type, "embedding") or
        std.mem.eql(u8, mapping_type, "geopoint") or
        std.mem.eql(u8, mapping_type, "geo_point") or
        std.mem.eql(u8, mapping_type, "geoshape") or
        std.mem.eql(u8, mapping_type, "geo_shape") or
        std.mem.eql(u8, mapping_type, "blob") or
        std.mem.eql(u8, mapping_type, "search_as_you_type") or
        std.mem.eql(u8, mapping_type, "substring");
}

fn validateNonNegativeInteger(value: std.json.Value) !void {
    _ = exactU64JsonNumber(value) orelse return error.InvalidSchemaUpdateRequest;
}

pub fn parseTtlDurationNs(raw: []const u8) !u64 {
    const text = std.mem.trim(u8, raw, " \t\r\n");
    if (text.len == 0) return error.InvalidSchemaUpdateRequest;
    var total: u64 = 0;
    var offset: usize = 0;
    while (offset < text.len) {
        const number_start = offset;
        while (offset < text.len and std.ascii.isDigit(text[offset])) : (offset += 1) {}
        if (offset == number_start) return error.InvalidSchemaUpdateRequest;
        const amount = std.fmt.parseUnsigned(u64, text[number_start..offset], 10) catch return error.InvalidSchemaUpdateRequest;
        const remaining = text[offset..];
        const unit_ns: u64 = if (std.mem.startsWith(u8, remaining, "ns")) blk: {
            offset += 2;
            break :blk 1;
        } else if (std.mem.startsWith(u8, remaining, "us")) blk: {
            offset += 2;
            break :blk std.time.ns_per_us;
        } else if (std.mem.startsWith(u8, remaining, "ms")) blk: {
            offset += 2;
            break :blk std.time.ns_per_ms;
        } else if (std.mem.startsWith(u8, remaining, "s")) blk: {
            offset += 1;
            break :blk std.time.ns_per_s;
        } else if (std.mem.startsWith(u8, remaining, "m")) blk: {
            offset += 1;
            break :blk 60 * std.time.ns_per_s;
        } else if (std.mem.startsWith(u8, remaining, "h")) blk: {
            offset += 1;
            break :blk 60 * 60 * std.time.ns_per_s;
        } else if (std.mem.startsWith(u8, remaining, "d")) blk: {
            offset += 1;
            break :blk 24 * 60 * 60 * std.time.ns_per_s;
        } else return error.InvalidSchemaUpdateRequest;
        const component = std.math.mul(u64, amount, unit_ns) catch return error.InvalidSchemaUpdateRequest;
        total = std.math.add(u64, total, component) catch return error.InvalidSchemaUpdateRequest;
    }
    return total;
}

fn parseTableSchemaValue(alloc: std.mem.Allocator, value: std.json.Value) !TableSchema {
    return parseTableSchemaValueMode(alloc, value, false);
}

fn parseTableSchemaValueMode(alloc: std.mem.Allocator, value: std.json.Value, unresolved: bool) !TableSchema {
    const root = value.object;

    var parsed: TableSchema = .{
        .default_type = try alloc.dupe(u8, ""),
        .ttl_field = try alloc.dupe(u8, "_timestamp"),
    };
    errdefer parsed.deinit(alloc);

    if (root.get("document_sql_columns")) |columns| {
        if (columns != .null) parsed.document_sql_columns = try @import("document_sql_columns.zig").parseValue(alloc, columns);
    }
    if (root.get("sql_view_requirements")) |requirements| {
        if (requirements != .null) parsed.sql_view_requirements = try @import("sql_view_requirements.zig").parseValue(alloc, requirements);
    }
    if (root.get("sql_triggers")) |state| parsed.sql_triggers = try @import("table_triggers.zig").parseValue(alloc, state);
    if (root.get(@import("table_partitions.zig").field)) |raw| {
        const partitions = @import("table_partitions.zig");
        parsed.sql_partition = try partitions.parseValue(alloc, raw);
        const relation = switch (parsed.sql_partition.?.value) {
            .parent => |parent| parent.parent,
            .member => |member| member.child,
        };
        const digest = try partitions.digestDefinitionObject(root);
        if (!std.mem.eql(u8, &digest, &relation.definition)) return error.InvalidPartitionDescriptor;
    }
    if (root.get("version")) |version| {
        if (version != .null) parsed.version = std.math.cast(u32, exactU64JsonNumber(version) orelse return error.InvalidSchemaUpdateRequest) orelse return error.InvalidSchemaUpdateRequest;
    }
    parsed.column_lineage = columnLineage(root, parsed.version);
    if (root.get("storage_mode")) |storage_mode| {
        if (storage_mode != .null) {
            if (storage_mode != .string) return error.InvalidSchemaUpdateRequest;
            parsed.storage_mode = std.meta.stringToEnum(StorageMode, storage_mode.string) orelse return error.InvalidSchemaUpdateRequest;
        }
    }
    if (root.get("base_source")) |base_source| {
        if (base_source != .null) {
            if (base_source != .object) return error.InvalidSchemaUpdateRequest;
            const kind = base_source.object.get("kind") orelse return error.InvalidSchemaUpdateRequest;
            if (kind != .string or !std.mem.eql(u8, kind.string, "external")) return error.InvalidSchemaUpdateRequest;
        }
        const bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
        defer alloc.free(bytes);
        parsed.external_base_source = try @import("../serverless/external_source/schema_binding.zig").externalBindingFromSchemaJsonAlloc(alloc, bytes);
        if (parsed.external_base_source != null and parsed.storage_mode != .relational) return error.InvalidSchemaUpdateRequest;
    }
    if (root.get("replica_identity")) |identity| {
        if (identity != .null) {
            if (parsed.storage_mode != .relational or parsed.external_base_source != null or identity != .string) return error.InvalidSchemaUpdateRequest;
            parsed.replica_identity = std.meta.stringToEnum(@typeInfo(@FieldType(TableSchema, "replica_identity")).optional.child, identity.string) orelse return error.InvalidSchemaUpdateRequest;
        }
    }
    if (root.get("default_type")) |default_type| {
        if (default_type != .null) {
            alloc.free(parsed.default_type);
            parsed.default_type = try alloc.dupe(u8, default_type.string);
        }
    }
    if (root.get("ttl")) |ttl| {
        switch (ttl) {
            .null => {},
            .object => |ttl_object| {
                const duration = ttl_object.get("duration") orelse return error.InvalidSchemaUpdateRequest;
                if (duration != .string) return error.InvalidSchemaUpdateRequest;
                parsed.ttl_duration_ns = try parseTtlDurationNs(duration.string);
                if (ttl_object.get("field")) |ttl_field| {
                    if (ttl_field != .string or ttl_field.string.len == 0) return error.InvalidSchemaUpdateRequest;
                    alloc.free(parsed.ttl_field);
                    parsed.ttl_field = try alloc.dupe(u8, ttl_field.string);
                }
            },
            else => return error.InvalidSchemaUpdateRequest,
        }
    } else {
        if (root.get("ttl_duration_ns")) |ttl_duration_ns| {
            if (ttl_duration_ns != .null) parsed.ttl_duration_ns = exactU64JsonNumber(ttl_duration_ns) orelse return error.InvalidSchemaUpdateRequest;
        } else if (root.get("ttl_duration")) |ttl_duration| {
            if (ttl_duration != .null) {
                if (ttl_duration != .string) return error.InvalidSchemaUpdateRequest;
                parsed.ttl_duration_ns = try parseTtlDurationNs(ttl_duration.string);
            }
        }
        if (root.get("ttl_field")) |ttl_field| {
            if (ttl_field != .null) {
                if (ttl_field != .string or ttl_field.string.len == 0) return error.InvalidSchemaUpdateRequest;
                alloc.free(parsed.ttl_field);
                parsed.ttl_field = try alloc.dupe(u8, ttl_field.string);
            }
        }
    }
    if (root.get("enforce_types")) |enforce_types| {
        if (enforce_types != .null) parsed.enforce_types = enforce_types.bool;
    }
    if (!unresolved) if (root.get("named_types")) |layouts| {
        parsed.named_types = try named_layouts.Registry.parseValue(alloc, layouts);
    };
    if (root.get("document_schemas")) |document_schemas| {
        if (document_schemas != .null) parsed.document_schemas = try parseDocumentSchemas(alloc, document_schemas);
    }
    if (root.get("dynamic_templates")) |dynamic_templates| {
        if (dynamic_templates != .null) parsed.dynamic_templates = try parseDynamicTemplates(alloc, dynamic_templates);
    }
    if (root.get("index_sort")) |index_sort| {
        if (index_sort != .null) parsed.index_sort = try parseIndexSort(alloc, index_sort);
    }
    if (root.get("relational_indexes")) |indexes| {
        // Null is not a drop command; explicit [] makes destructive intent
        // distinguishable from a omitted field in a schema update.
        if (indexes != .array or indexes.array.items.len > 4096) return error.InvalidSchemaUpdateRequest;
        const index_json = try std.json.Stringify.valueAlloc(alloc, indexes, .{});
        defer alloc.free(index_json);
        parsed.relational_indexes = record_reader.parseFromSlice([]const relational_wire.RelationalIndexDefinition, alloc, index_json, .{
            .allocate = .alloc_always,
            .parse_numbers = false,
        }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidSchemaUpdateRequest,
        };
        var names = std.StringHashMapUnmanaged(void).empty;
        defer names.deinit(alloc);
        for (parsed.relational_indexes.?.value) |index| {
            if (index.name.len == 0 or index.name.len > 256 or !std.unicode.utf8ValidateSlice(index.name) or
                index.keys.len == 0 or index.keys.len > 32 or (try names.getOrPut(alloc, index.name)).found_existing)
                return error.InvalidSchemaUpdateRequest;
            var columns = std.StringHashMapUnmanaged(void).empty;
            defer columns.deinit(alloc);
            for (index.keys) |key| {
                if ((key.column != null) == (key.expression != null)) return error.InvalidSchemaUpdateRequest;
                if (key.column) |column| {
                    if (column.len == 0 or key.result_type != null or (try columns.getOrPut(alloc, column)).found_existing)
                        return error.InvalidSchemaUpdateRequest;
                } else if (key.result_type == null) return error.InvalidSchemaUpdateRequest;
                if (key.collation) |collation| if (collation.len == 0) return error.InvalidSchemaUpdateRequest;
            }
            const includes = index.include_columns orelse &.{};
            if (includes.len > 256) return error.InvalidSchemaUpdateRequest;
            for (includes) |column| if (column.len == 0 or (try columns.getOrPut(alloc, column)).found_existing) return error.InvalidSchemaUpdateRequest;
            const conditions: []const relational_wire.RelationalIndexPredicate = index.where orelse &.{};
            if (conditions.len > 256) return error.InvalidSchemaUpdateRequest;
            for (conditions) |condition| try validateIndexPredicate(condition);
        }
    }
    if (root.get("checks")) |checks| {
        if (checks != .array or checks.array.items.len > 256) return error.InvalidSchemaUpdateRequest;
        // std.json.Value.jsonParseFromValue borrows its input, even when the
        // outer typed parser uses alloc_always. Parse scalar operands through
        // an owned token stream so strings/blobs outlive the request DOM.
        const checks_json = try std.json.Stringify.valueAlloc(alloc, checks, .{});
        defer alloc.free(checks_json);
        parsed.checks = record_reader.parseFromSlice([]const relational_wire.RelationalCheckConstraint, alloc, checks_json, .{
            .allocate = .alloc_always,
            .parse_numbers = false,
        }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidSchemaUpdateRequest,
        };
        var names = std.StringHashMapUnmanaged(void).empty;
        defer names.deinit(alloc);
        for (parsed.checks.?.value) |check| {
            if (check.name.len == 0 or check.name.len > 256 or !std.unicode.utf8ValidateSlice(check.name) or
                (try names.getOrPut(alloc, check.name)).found_existing)
                return error.InvalidSchemaUpdateRequest;
            if (check.expression != null) {
                if (check.column != null or check.op != null or check.value.isPresent() or check.collation != null) return error.InvalidSchemaUpdateRequest;
            } else {
                const column_name: []const u8 = check.column orelse "";
                if (check.op == null or column_name.len == 0) return error.InvalidSchemaUpdateRequest;
            }
        }
    }
    if (root.get("unique_constraints")) |declarations| {
        parsed.unique_constraints = try parseRelationalDeclarations(relational_wire.RelationalUniqueConstraint, alloc, declarations);
    }
    if (root.get("foreign_keys")) |declarations| {
        parsed.foreign_keys = try parseRelationalDeclarations(relational_wire.RelationalForeignKeyConstraint, alloc, declarations);
    }
    inline for (.{ "column_defaults", "generated_columns" }) |field| {
        if (root.get(field)) |expressions| {
            if (expressions != .array or expressions.array.items.len > 256) return error.InvalidSchemaUpdateRequest;
            const bytes = try std.json.Stringify.valueAlloc(alloc, expressions, .{});
            defer alloc.free(bytes);
            @field(parsed, field) = try std.json.parseFromSlice(std.json.Value, alloc, bytes, .{ .allocate = .alloc_always, .parse_numbers = false });
        }
    }
    if (parsed.storage_mode == .relational) {
        if (root.get("enforce_types")) |enforce_types| {
            if (enforce_types != .null and !enforce_types.bool) return error.InvalidSchemaUpdateRequest;
        }
        parsed.enforce_types = true;
    }
    if (parsed.external_base_source) |source| {
        if (source.binding.format == .lance or parsed.ttl_duration_ns != 0 or parsed.checks != null or parsed.unique_constraints != null or parsed.foreign_keys != null or parsed.column_defaults != null or parsed.generated_columns != null) return error.InvalidSchemaUpdateRequest;
    }
    try bindNamedTypesMode(&parsed, unresolved);
    return parsed;
}

fn parseRelationalDeclarations(comptime T: type, alloc: std.mem.Allocator, value: std.json.Value) !std.json.Parsed([]const T) {
    if (value != .array or value.array.items.len > 256) return error.InvalidSchemaUpdateRequest;
    // Dynamic expression/predicate operands borrow through parseFromValue,
    // even with alloc_always. The schema epoch must own every nested value
    // after the request DOM retires, just as index and CHECK declarations do.
    const bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
    defer alloc.free(bytes);
    var parsed = record_reader.parseFromSlice([]const T, alloc, bytes, .{ .allocate = .alloc_always, .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidSchemaUpdateRequest,
    };
    errdefer parsed.deinit();
    for (parsed.value, 0..) |item, i| {
        if (item.name.len == 0 or item.name.len > 256 or !std.unicode.utf8ValidateSlice(item.name)) return error.InvalidSchemaUpdateRequest;
        for (parsed.value[0..i]) |prior| if (std.mem.eql(u8, prior.name, item.name)) return error.InvalidSchemaUpdateRequest;
        const columns = if (T == relational_wire.RelationalUniqueConstraint) item.columns orelse &.{} else item.child_columns;
        if (T == relational_wire.RelationalUniqueConstraint) {
            const includes = item.include_columns orelse &.{};
            const conditions = item.where orelse &.{};
            if (includes.len > 256) return error.InvalidSchemaUpdateRequest;
            if (includes.len != 0 and (item.columns == null or
                (item.origin orelse .constraint) != .constraint)) return error.InvalidSchemaUpdateRequest;
            for (includes) |column| {
                if (column.len == 0) return error.InvalidSchemaUpdateRequest;
            }
            if (conditions.len > 256) return error.InvalidSchemaUpdateRequest;
            for (conditions) |condition| try validateIndexPredicate(condition);
            if (item.timing == .deferred and !(item.deferrable orelse false)) return error.InvalidSchemaUpdateRequest;
            if ((item.columns != null) == (item.keys != null)) return error.InvalidSchemaUpdateRequest;
            if (item.keys) |keys| {
                if (keys.len == 0 or keys.len > 32) return error.InvalidSchemaUpdateRequest;
            } else try validateConstraintColumns(columns);
        } else try validateConstraintColumns(columns);
        if (T == relational_wire.RelationalForeignKeyConstraint) {
            if ((item.not_valid orelse false) and item.match == .partial) return error.InvalidSchemaUpdateRequest;
            if (item.parent_table.len == 0 or !std.unicode.utf8ValidateSlice(item.parent_table) or item.parent_columns.len != columns.len)
                return error.InvalidSchemaUpdateRequest;
            try validateConstraintColumns(item.parent_columns);
        }
    }
    return parsed;
}

test "relational declarations own nested unique predicates and expressions after source DOM retirement" {
    const Probe = struct {
        fn run(a: std.mem.Allocator) !void {
            var declarations = blk: {
                var input = try std.json.parseFromSlice(std.json.Value, a,
                    \\[{"name":"partial","columns":["email"],"where":[{"column":"status","op":"eq","value":"act\u0069ve"},{"column":"amount","op":"eq","value":1e-1000}]},{"name":"expression","keys":[{"expression":{"op":"literal","type":"string","value":"NEEDLE"},"result_type":"string"}]}]
                , .{ .allocate = .alloc_always, .parse_numbers = false });
                defer input.deinit();
                break :blk try parseRelationalDeclarations(relational_wire.RelationalUniqueConstraint, a, input.value);
            };
            defer declarations.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const schema: TableSchema = .{ .unique_constraints = declarations };
            const native = try schema.relationalUniqueDefinitions(arena.allocator());
            try std.testing.expectEqualStrings("\"active\"", native[0].where[0].value_json.?);
            try std.testing.expectEqualStrings("1e-1000", native[0].where[1].value_json.?);
            var expression = try std.json.parseFromSlice(std.json.Value, a, native[1].keys[0].expression_json.?, .{});
            defer expression.deinit();
            try std.testing.expectEqualStrings("NEEDLE", expression.value.object.get("value").?.string);
        }
    };
    try Probe.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
}

fn validateConstraintColumns(columns: []const []const u8) !void {
    if (columns.len == 0 or columns.len > 32) return error.InvalidSchemaUpdateRequest;
    for (columns, 0..) |column, i| {
        if (column.len == 0 or !std.unicode.utf8ValidateSlice(column)) return error.InvalidSchemaUpdateRequest;
        for (columns[0..i]) |prior| if (std.mem.eql(u8, prior, column)) return error.InvalidSchemaUpdateRequest;
    }
}

fn parseIndexSort(alloc: std.mem.Allocator, value: std.json.Value) ![]IndexSortField {
    const array = switch (value) {
        .array => |array| array,
        else => return error.InvalidSchemaUpdateRequest,
    };
    const fields = try alloc.alloc(IndexSortField, array.items.len);
    var initialized: usize = 0;
    errdefer {
        for (fields[0..initialized]) |*field| field.deinit(alloc);
        alloc.free(fields);
    }

    for (array.items) |entry| {
        const object = entry.object;
        const field = object.get("field").?.string;
        const desc = if (object.get("order")) |order|
            std.mem.eql(u8, order.string, "desc")
        else if (object.get("desc")) |desc_value|
            desc_value.bool
        else
            false;
        fields[initialized] = .{
            .field = try alloc.dupe(u8, field),
            .desc = desc,
        };
        initialized += 1;
    }
    return fields;
}

fn validateParsedTtlSchema(schema: TableSchema) !void {
    if (schema.ttl_duration_ns == 0) return;
    if (schema.ttl_field.len == 0) return error.InvalidSchemaUpdateRequest;

    for (schema.document_schemas) |document_schema| {
        if (findDocumentProperty(document_schema.properties, schema.ttl_field)) |property| {
            const field_type = property.field_type orelse return error.InvalidSchemaUpdateRequest;
            const valid_type = if (schema.storage_mode == .relational)
                std.mem.eql(u8, field_type, "datetime")
            else
                std.mem.eql(u8, field_type, "datetime") or std.mem.eql(u8, field_type, "numeric") or
                    (std.mem.eql(u8, field_type, "string") and property.format != null and std.mem.eql(u8, property.format.?, "date-time"));
            if (!valid_type) {
                return error.InvalidSchemaUpdateRequest;
            }
        }
    }
}

fn bindNamedProperty(property: *DocumentProperty, registry: ?named_layouts.Registry, root: bool, unresolved: bool) anyerror!void {
    if (property.named_type_id) |id| {
        if (!root) return error.InvalidSchemaUpdateRequest;
        if (!unresolved) {
            const types = registry orelse return error.InvalidSchemaUpdateRequest;
            if (types.domainById(id)) |domain| {
                property.domain_view = domain;
                property.enum_view = domain.enumeration;
                const base = domain.column;
                if (property.sql_type) |declared| {
                    if (base.sql_element_type == null or declared != base.sql_element_type.?) return error.InvalidSchemaUpdateRequest;
                } else property.sql_type = base.sql_element_type;
                if (property.numeric_modifier != null and !@import("../common/sql_builtin_type.zig").NumericModifier.eql(property.numeric_modifier, base.numeric_modifier)) return error.InvalidSchemaUpdateRequest;
                property.numeric_modifier = base.numeric_modifier;
                if (@import("mod.zig").runtimeRelationalColumnType(property.*) != base.column_type) return error.InvalidSchemaUpdateRequest;
            } else {
                if (property.field_type == null or !std.mem.eql(u8, property.field_type.?, "sql_enum") or property.sql_type != null or property.numeric_modifier != null) return error.InvalidSchemaUpdateRequest;
                property.enum_view = types.byId(id) orelse return error.InvalidSchemaUpdateRequest;
            }
        }
    }
    const info = @typeInfo(DocumentProperty).@"struct";
    inline for (info.field_names, info.field_types) |name, Field| {
        const child = @field(property, name);
        if (Field == []DocumentProperty) {
            for (child) |*entry| try bindNamedProperty(entry, registry, false, unresolved);
        } else if (Field == ?*DocumentProperty) {
            if (child) |entry| try bindNamedProperty(entry, registry, false, unresolved);
        } else if (Field == []const PatternProperty) {
            for (child) |entry| try bindNamedProperty(entry.property, registry, false, unresolved);
        } else if (Field == []const DependentSchema) {
            for (child) |entry| try bindNamedProperty(entry.schema, registry, false, unresolved);
        }
    }
}
fn bindNamedTypesMode(schema: *TableSchema, unresolved: bool) !void {
    if (schema.storage_mode != .relational and schema.named_types != null and schema.named_types.?.records.len != 0) return error.InvalidSchemaUpdateRequest;
    for (schema.document_schemas) |document| {
        if (!document.has_named_type_fields) continue;
        var root = makeRootDocumentProperty(document);
        // Only this root's named properties are physical columns. All other
        // root predicates and nested shapes remain ordinary JSON contracts.
        root.properties = &.{};
        try bindNamedProperty(&root, schema.named_types, false, unresolved);
        for (document.properties) |*property| try bindNamedProperty(property, schema.named_types, schema.storage_mode == .relational, unresolved);
    }
}

fn validateParsedStorageModeSchema(schema: TableSchema) !void {
    if (schema.sql_partition) |state| {
        const version = switch (state.value) {
            .parent => |parent| parent.parent.schema_version,
            .member => |member| member.child.schema_version,
        };
        if (schema.storage_mode != .relational or schema.external_base_source != null or schema.version != version) return error.InvalidPartitionDescriptor;
    }
    if (schema.storage_mode == .relational) return;
    for (schema.document_schemas) |document_schema| {
        const root_property = makeRootDocumentProperty(document_schema);
        if (propertyContainsRelationalOnlySchemaType(&root_property)) return error.InvalidSchemaUpdateRequest;
    }
}

fn propertyContainsRelationalOnlySchemaType(property: *const DocumentProperty) bool {
    if (property.named_type_id != null) return true;
    if (property.field_type) |kind| if (std.meta.stringToEnum(@import("../sql/range/value.zig").Kind, kind) != null) return true;
    if (property.sql_type != null) return true;
    if (property.field_type) |field_type| {
        if (std.mem.eql(u8, field_type, "geopoint") or
            std.mem.eql(u8, field_type, "geoshape") or
            std.mem.eql(u8, field_type, "json")) return true;
    }

    for (property.prefix_items) |*child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    for (property.properties) |*child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    for (property.pattern_properties) |child| if (propertyContainsRelationalOnlySchemaType(child.property)) return true;
    for (property.dependent_schemas) |child| if (propertyContainsRelationalOnlySchemaType(child.schema)) return true;
    for (property.any_of) |*child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    for (property.one_of) |*child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    for (property.all_of) |*child| if (propertyContainsRelationalOnlySchemaType(child)) return true;

    if (property.additional_properties_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.unevaluated_properties_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.property_names) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.not_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.if_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.then_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.else_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.contains_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.item) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    if (property.unevaluated_items_schema) |child| if (propertyContainsRelationalOnlySchemaType(child)) return true;
    return false;
}

fn propertyContainsSqlType(property: *const DocumentProperty) bool {
    if (property.sql_type != null) return true;
    const info = @typeInfo(DocumentProperty).@"struct";
    inline for (info.field_names, info.field_types) |name, Field| {
        const child = @field(property, name);
        if (Field == []DocumentProperty) {
            for (child) |*entry| if (propertyContainsSqlType(entry)) return true;
        } else if (Field == ?*DocumentProperty) {
            if (child) |entry| if (propertyContainsSqlType(entry)) return true;
        } else if (Field == []PatternProperty) {
            for (child) |entry| if (propertyContainsSqlType(entry.property)) return true;
        } else if (Field == []DependentSchema) {
            for (child) |entry| if (propertyContainsSqlType(entry.schema)) return true;
        }
    }
    return false;
}

fn validateParsedRelationalSchema(schema: TableSchema) !void {
    if (schema.storage_mode != .relational) {
        if (schema.relational_indexes != null or schema.checks != null or schema.unique_constraints != null or schema.foreign_keys != null or schema.column_defaults != null) return error.InvalidSchemaUpdateRequest;
        if (schema.generated_columns) |generated| if (generated.value.array.items.len != 0) {
            // A document producer binds one declared root domain, never a
            // sampled/dynamic field or a per-type ambiguous definition.
            if (!schema.enforce_types or schema.document_schemas.len != 1) return error.InvalidSchemaUpdateRequest;
            for (generated.value.array.items) |entry| {
                const target = if (entry == .object) entry.object.get("column") orelse return error.InvalidSchemaUpdateRequest else return error.InvalidSchemaUpdateRequest;
                if (target != .string) return error.InvalidSchemaUpdateRequest;
                inline for (.{ "_id", "_doc", "_version", "_type", "_edges", "_embeddings", "_summaries", "_artifacts", "_chunks" }) |reserved| {
                    if (std.mem.eql(u8, target.string, reserved)) return error.InvalidSchemaUpdateRequest;
                }
            }
        };
        return;
    }
    if (!schema.enforce_types) return error.InvalidSchemaUpdateRequest;
    if (schema.dynamic_templates.len != 0) return error.InvalidSchemaUpdateRequest;
    if (schema.document_schemas.len != 1) return error.InvalidSchemaUpdateRequest;

    const document_schema = schema.document_schemas[0];
    var primary_count: usize = 0;
    if (schema.unique_constraints) |constraints| for (constraints.value) |constraint| {
        if ((constraint.origin orelse .constraint) == .index and
            ((constraint.primary orelse false) or (constraint.deferrable orelse false) or (constraint.timing orelse .immediate) != .immediate)) return error.InvalidSchemaUpdateRequest;
        if ((constraint.columns != null) == (constraint.keys != null)) return error.InvalidSchemaUpdateRequest;
        for (constraint.columns orelse &.{}) |column| if (findDocumentProperty(document_schema.properties, column) == null) return error.InvalidSchemaUpdateRequest;
        const includes: []const []const u8 = constraint.include_columns orelse &.{};
        for (includes) |column| if (findDocumentProperty(document_schema.properties, column) == null) return error.InvalidSchemaUpdateRequest;
        if (includes.len != 0) {
            if (schema.relational_indexes) |indexes| for (indexes.value) |index| {
                if (std.mem.eql(u8, index.name, constraint.name)) return error.InvalidSchemaUpdateRequest;
            };
        }
        if (constraint.without_overlaps_column) |period| {
            const columns = constraint.columns orelse return error.InvalidSchemaUpdateRequest;
            if (columns.len == 0 or !std.mem.eql(u8, columns[columns.len - 1], period) or constraint.keys != null or constraint.where != null or
                (constraint.origin orelse .constraint) == .index) return error.InvalidSchemaUpdateRequest;
            const property = findDocumentProperty(document_schema.properties, period) orelse return error.InvalidSchemaUpdateRequest;
            const kind = property.field_type orelse return error.InvalidSchemaUpdateRequest;
            if (std.meta.stringToEnum(@import("../sql/range/value.zig").Kind, kind) == null) return error.InvalidSchemaUpdateRequest;
        }
        if (constraint.primary orelse false) {
            primary_count += 1;
            if (primary_count > 1 or constraint.columns == null or constraint.columns.?.len == 0 or
                constraint.keys != null or constraint.where != null)
                return error.InvalidSchemaUpdateRequest;
            for (constraint.columns.?) |column| {
                const property = findDocumentProperty(document_schema.properties, column) orelse return error.InvalidSchemaUpdateRequest;
                if (property.allows_null) return error.InvalidSchemaUpdateRequest;
                var required = false;
                for (document_schema.required_fields) |name| if (std.mem.eql(u8, name, column)) {
                    required = true;
                    break;
                };
                if (!required) return error.InvalidSchemaUpdateRequest;
            }
        }
        if (schema.checks) |checks| for (checks.value) |check| if (std.mem.eql(u8, check.name, constraint.name)) return error.InvalidSchemaUpdateRequest;
    };
    if (schema.foreign_keys) |constraints| for (constraints.value) |constraint| {
        for (constraint.child_columns) |column| if (findDocumentProperty(document_schema.properties, column) == null) return error.InvalidSchemaUpdateRequest;
        if (constraint.on_update == .cascade or constraint.on_update == .set_null or constraint.on_delete == .set_null) {
            if (schema.generated_columns) |generated| for (generated.value.array.items) |entry| {
                if (entry != .object) return error.InvalidSchemaUpdateRequest;
                const target = entry.object.get("column") orelse return error.InvalidSchemaUpdateRequest;
                if (target != .string) return error.InvalidSchemaUpdateRequest;
                for (constraint.child_columns) |column| if (std.mem.eql(u8, target.string, column)) return error.InvalidSchemaUpdateRequest;
            };
        }
        if (schema.checks) |checks| for (checks.value) |check| if (std.mem.eql(u8, check.name, constraint.name)) return error.InvalidSchemaUpdateRequest;
        if (schema.unique_constraints) |uniques| for (uniques.value) |unique| if (std.mem.eql(u8, unique.name, constraint.name)) return error.InvalidSchemaUpdateRequest;
    };
    if (schema.checks) |checks| for (checks.value) |check| {
        if (check.column) |column| if (findDocumentProperty(document_schema.properties, column) == null) return error.InvalidSchemaUpdateRequest;
    };
    if (schema.relational_indexes) |indexes| {
        for (indexes.value) |index| {
            for (index.keys) |key| if (key.column) |column| if (findDocumentProperty(document_schema.properties, column) == null) return error.InvalidSchemaUpdateRequest;
            for (index.include_columns orelse &.{}) |column| if (findDocumentProperty(document_schema.properties, column) == null) return error.InvalidSchemaUpdateRequest;
            for (index.where orelse &.{}) |condition| if (condition.column) |column| if (findDocumentProperty(document_schema.properties, column) == null) return error.InvalidSchemaUpdateRequest;
        }
    }
    if (schema.default_type.len != 0 and !std.mem.eql(u8, schema.default_type, document_schema.name)) {
        return error.InvalidSchemaUpdateRequest;
    }
    if (document_schema.properties.len == 0) return error.InvalidSchemaUpdateRequest;
    if (schema.ttl_duration_ns > 0 and
        findDocumentProperty(document_schema.properties, schema.ttl_field) == null)
    {
        return error.InvalidSchemaUpdateRequest;
    }
    for (document_schema.required_fields) |required_field| {
        if (findDocumentProperty(document_schema.properties, required_field) == null) {
            return error.InvalidSchemaUpdateRequest;
        }
    }
    if (document_schema.additional_properties_allowed orelse false) return error.InvalidSchemaUpdateRequest;
    if (document_schema.additional_properties_schema != null or
        document_schema.pattern_properties.len != 0 or
        document_schema.dynamic_infer_types)
    {
        return error.InvalidSchemaUpdateRequest;
    }
    // The relational catalog must be a complete, static description of every
    // possible row field and its nullability. Root-level JSON Schema
    // compositions can add evaluated properties or conditional requirements
    // that are accepted by validation but absent from the physical column
    // plan. Reject them until the catalog compiler can flatten an effective
    // schema without losing composition semantics.
    if (document_schema.unevaluated_properties_allowed != null or
        document_schema.unevaluated_properties_schema != null or
        document_schema.dependent_required.len != 0 or
        document_schema.dependent_schemas.len != 0 or
        document_schema.any_of.len != 0 or
        document_schema.one_of.len != 0 or
        document_schema.all_of.len != 0 or
        document_schema.not_schema != null or
        document_schema.if_schema != null or
        document_schema.then_schema != null or
        document_schema.else_schema != null)
    {
        return error.InvalidSchemaUpdateRequest;
    }
    for (document_schema.properties) |property| {
        var descendants = property;
        descendants.sql_type = null;
        descendants.numeric_modifier = null;
        if (propertyContainsSqlType(&descendants)) return error.InvalidSchemaUpdateRequest;
        if (!isRelationalStorageProperty(property) or !relationalPhysicalConstraintsAreExact(property)) {
            return error.InvalidSchemaUpdateRequest;
        }
    }
}

test "relational primary keys retain deferred enforcement timing" {
    try verifyImmediateConstraintOwners();
}

test "relational declarations index owners cannot be primary or deferred" {
    try verifyImmediateConstraintOwners();
}

fn verifyImmediateConstraintOwners() !void {
    const alloc = std.testing.allocator;
    const prefix = "{\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\",\"nullable\":false}},\"required\":[\"id\"],\"additionalProperties\":false}}},\"unique_constraints\":[";
    for ([_][]const u8{
        "{\"name\":\"pk\",\"columns\":[\"id\"],\"primary\":true,\"deferrable\":true,\"timing\":\"deferred\"}",
        "{\"name\":\"pk\",\"columns\":[\"id\"],\"primary\":true,\"deferrable\":true,\"timing\":\"immediate\"}",
        "{\"name\":\"pk\",\"columns\":[],\"primary\":true}",
        "{\"name\":\"index_pk\",\"origin\":\"index\",\"columns\":[\"id\"],\"primary\":true}",
        "{\"name\":\"index_deferred\",\"origin\":\"index\",\"columns\":[\"id\"],\"deferrable\":true}",
        "{\"name\":\"index_timing\",\"origin\":\"index\",\"columns\":[\"id\"],\"timing\":\"deferred\"}",
    }) |constraint| {
        const json = try std.fmt.allocPrint(alloc, "{s}{s}]}}", .{ prefix, constraint });
        defer alloc.free(json);
        const primary = std.mem.indexOf(u8, constraint, "\"origin\"") == null;
        const deferred = std.mem.indexOf(u8, constraint, "\"deferrable\":true") != null;
        if (primary and deferred) {
            var parsed = try parseSchema(alloc, json);
            defer parsed.deinit(alloc);
            const rule = parsed.unique_constraints.?.value[0];
            try std.testing.expect(rule.primary.?);
            try std.testing.expect(rule.deferrable.?);
            const runtime = try @import("mod.zig").deriveRuntimeTableSchema(alloc, parsed);
            defer storage_schema.freeSchema(alloc, runtime);
            try std.testing.expect(runtime.requires_deferred_constraints);
            try std.testing.expectEqual(@as(u32, 32), storage_schema.requiredReaderVersion(runtime));
        } else {
            try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc, json));
        }
    }
}

test "relational declarations exact NUMERIC definition positivity does not underflow or skip invalid definitions" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "1e-1000", "-1e-1000", "0", "-0.0000" }, 0..) |token, i| {
        const text = try std.fmt.allocPrint(a, "{{\"type\":\"number\",\"$defs\":{{\"unused\":{{\"multipleOf\":{s}}}}}}}", .{token});
        defer a.free(text);
        var definition = try std.json.parseFromSlice(std.json.Value, a, text, .{ .parse_numbers = false });
        defer definition.deinit();
        const scope: SchemaContext = .{ .document_root = definition.value.object, .scope_schema = definition.value.object, .numeric_domain = true };
        if (i == 0) try validatePropertySchemaDefinitionWithContext(scope, definition.value) else try std.testing.expectError(error.InvalidSchemaUpdateRequest, validatePropertySchemaDefinitionWithContext(scope, definition.value));
    }
}

test "relational declarations exact NUMERIC field validation matches PostgreSQL constraint predicates" {
    const a = std.testing.allocator;
    const Case = struct { schema: []const u8, value: []const u8, expected: bool };
    const Fixture = struct { reference: []const u8, entries: []const Case };
    var fixture = try std.json.parseFromSlice(Fixture, a, @embedFile("../sql/fixtures/sql_numeric_constraints_reference.json"), .{});
    defer fixture.deinit();
    for (fixture.value.entries) |case| {
        const property = blk: {
            var definition = try std.json.parseFromSlice(std.json.Value, a, case.schema, .{ .parse_numbers = false });
            defer definition.deinit();
            const scope: SchemaContext = .{ .document_root = definition.value.object, .scope_schema = definition.value.object, .numeric_domain = true };
            break :blk try parseAnonymousProperty(a, scope, definition.value.object);
        };
        defer a.destroy(property);
        defer property.deinit(a);
        property.sql_type = .numeric;
        property.field_type = try a.dupe(u8, "number");
        var context: RuntimeValidationContext = .{ .alloc = a, .require_physical_encoding = true };
        defer context.deinit();
        const value: std.json.Value = .{ .number_string = case.value };
        validateDocumentFieldValueWithContext(&context, property.*, &value, true) catch |err| {
            if (err != error.InvalidBatchRequest or case.expected) return err;
            continue;
        };
        try std.testing.expect(case.expected);
    }
}

test "relational declarations SQL row normalization shares array admission and skips unchanged base fields" {
    const a = std.testing.allocator;
    const expressions = @import("relational_expression.zig");
    const columns = [_]CompiledValidationPlan.SqlColumn{
        .{ .name = "base", .kind = .numeric, .is_array = true, .generated = false, .defaulted = false },
        .{ .name = "derived", .kind = .numeric, .is_array = true, .generated = true, .defaulted = false },
    };
    const plan: CompiledValidationPlan = .{ .sql_columns = &columns };
    var document = try std.json.parseFromSlice(std.json.Value, a,
        \\{"base":{"dimensions":[{"length":2,"lower_bound":-2}],"values":["1.25",null],"sql_nulls":[false,true]},"derived":false}
    , .{});
    defer document.deinit();
    var budget: usize = expressions.max_allocated_bytes;
    var execution = expressions.Execution.init(a, &budget);
    try plan.normalizeSql(&execution, &document.value, false, .base);
    const used = 8 * 1024 * 1024 - execution.numeric.remaining;
    try std.testing.expectError(error.InvalidBatchRequest, plan.normalizeSql(&execution, &document.value, false, .derived));
    // Invalid submitted generated fields are ignored before evaluation, but
    // produced values cannot bypass their ordinary array-domain validation.
    document.value.object.getPtr("derived").?.* = document.value.object.get("base").?;
    document.value.object.getPtr("base").?.* = .{ .bool = false };
    execution = expressions.Execution.init(a, &budget);
    try plan.normalizeSql(&execution, &document.value, false, .derived);
    try std.testing.expectError(error.InvalidBatchRequest, plan.normalizeSql(&execution, &document.value, true, .all));
    document.value.object.getPtr("base").?.* = document.value.object.get("derived").?;
    execution = expressions.Execution.init(a, &budget);
    execution.numeric.remaining = used;
    // Each array fits alone; the row must not receive two independent quotas.
    try std.testing.expectError(error.RelationalExpressionBudgetExceeded, plan.normalizeSql(&execution, &document.value, true, .all));
    execution.numeric.remaining = 8 * 1024 * 1024;
    try std.testing.expectError(error.RelationalExpressionBudgetExceeded, plan.normalizeSql(&execution, &document.value, false, .base));
}

test "relational declarations SQL row array ingress preserves cancellation and atomic normalization" {
    const a = std.testing.allocator;
    const expressions = @import("relational_expression.zig");
    for ([_]@import("../common/sql_builtin_type.zig").Type{ .float32, .numeric }) |kind| {
        const columns = [_]CompiledValidationPlan.SqlColumn{
            .{ .name = "base", .kind = kind, .is_array = true, .generated = false, .defaulted = false },
        };
        const plan: CompiledValidationPlan = .{ .sql_columns = &columns };
        var document = try std.json.parseFromSlice(std.json.Value, a, if (kind == .numeric)
            \\{"base":{"dimensions":[{"length":2,"lower_bound":-2}],"values":["1.25",null],"sql_nulls":[false,true]}}
        else
            \\{"base":{"dimensions":[{"length":2,"lower_bound":-2}],"values":[0.1,null],"sql_nulls":[false,true]}}
        , .{});
        defer document.deinit();
        const before = try std.json.Stringify.valueAlloc(a, document.value, .{});
        defer a.free(before);
        const Cancel = struct {
            fn poll(_: ?*anyopaque) !void {
                return error.Canceled;
            }
        };
        var bytes: usize = expressions.max_allocated_bytes;
        var row = expressions.Execution.init(a, &bytes);
        // Let the outer column admission succeed; cancellation must arrive
        // from inside envelope inspection and keep its transport identity.
        row.numeric.since_poll = 250;
        row.numeric.checkpoint = Cancel.poll;
        try std.testing.expectError(error.Canceled, plan.normalizeSql(&row, &document.value, false, .base));
        const after = try std.json.Stringify.valueAlloc(a, document.value, .{});
        defer a.free(after);
        try std.testing.expectEqualStrings(before, after);
        row.numeric.checkpoint = null;
        row.numeric.remaining = 8 * 1024 * 1024;
        try std.testing.expectError(error.Canceled, plan.normalizeSql(&row, &document.value, false, .base));
    }
}

test "relational declarations exact NUMERIC composition parses once and shares the scalar work budget" {
    const a = std.testing.allocator;
    const exact = @import("../sql/numeric/value.zig");
    var definition = try std.json.parseFromSlice(std.json.Value, a, "{\"type\":\"number\",\"allOf\":[{\"minimum\":1},{\"maximum\":2}]}", .{ .parse_numbers = false });
    defer definition.deinit();
    const scope: SchemaContext = .{ .document_root = definition.value.object, .scope_schema = definition.value.object, .numeric_domain = true };
    const property = try parseAnonymousProperty(a, scope, definition.value.object);
    defer a.destroy(property);
    defer property.deinit(a);
    property.sql_type = .numeric;
    var context: RuntimeValidationContext = .{ .alloc = a, .require_physical_encoding = true };
    defer context.deinit();
    var reference: exact.Context = .{ .alloc = a };
    for ([_][]const u8{ "1.5", "1.6" }) |text| {
        const value: std.json.Value = .{ .number_string = text };
        try validateDocumentFieldValueWithContext(&context, property.*, &value, true);
        var parsed = try exact.parse(&reference, text);
        defer parsed.deinit();
        for (property.all_of) |child| try child.numeric_constraints.?.validate(&reference, parsed.value);
        try std.testing.expectEqual(reference.remaining, context.numeric_execution.?.context.remaining);
    }
}

test "relational declarations validation shares one allowance across NUMERIC constraints and all CHECK forms" {
    const a = std.testing.allocator;
    const expressions = @import("relational_expression.zig");
    var table = try parseSchema(a,
        \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"n","op":"gte","value":1},{"name":"small","expression":{"op":"lt","args":[{"op":"column","column":"n"},{"op":"literal","type":"numeric","value":"10"}]}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"number","x-antfly-sql-type":"numeric","minimum":1,"multipleOf":0.25}},"additionalProperties":false}}}}
    );
    defer table.deinit(a);
    var compiled = try CompiledValidationPlan.init(a, table);
    defer compiled.deinit(a);
    var document = try std.json.parseFromSlice(std.json.Value, a, "{\"n\":1.25}", .{ .parse_numbers = false });
    defer document.deinit();
    var budget: usize = expressions.max_allocated_bytes;
    var row = expressions.Execution.init(a, &budget);
    try validateDocumentValueInternal(a, table, &document.value, &.{}, &compiled, true, &.{}, false, &row, null);
    const used = 8 * 1024 * 1024 - row.numeric.remaining;
    try std.testing.expect(used > 1);
    try std.testing.expect(budget < expressions.max_allocated_bytes - @sizeOf(@import("numeric_constraints.zig").Execution));
    try std.testing.expectEqual(a.ptr, row.numeric.alloc.ptr);
    try std.testing.expectEqual(a.vtable, row.numeric.alloc.vtable);
    budget = expressions.max_allocated_bytes;
    row = expressions.Execution.init(a, &budget);
    row.numeric.remaining = used - 1;
    try std.testing.expectError(error.RelationalExpressionBudgetExceeded, validateDocumentValueInternal(a, table, &document.value, &.{}, &compiled, true, &.{}, false, &row, null));
    row.numeric.remaining = 8 * 1024 * 1024;
    try std.testing.expectError(error.RelationalExpressionBudgetExceeded, validateDocumentValueInternal(a, table, &document.value, &.{}, &compiled, true, &.{}, false, &row, null));
}

test "relational declarations exact NUMERIC preparation lends sticky quotas to recursive constraints" {
    const a = std.testing.allocator;
    const expressions = @import("relational_expression.zig");
    const Run = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const definition = try std.json.parseFromSlice(std.json.Value, alloc,
                \\{"type":"number","allOf":[{"minimum":1},{"maximum":2}],"multipleOf":0.1}
            , .{ .parse_numbers = false });
            defer definition.deinit();
            const scope: SchemaContext = .{ .document_root = definition.value.object, .scope_schema = definition.value.object, .numeric_domain = true };
            const property = try parseAnonymousProperty(alloc, scope, definition.value.object);
            defer alloc.destroy(property);
            defer property.deinit(alloc);
            property.sql_type = .numeric;
            var budget: usize = expressions.max_allocated_bytes;
            var row = expressions.Execution.init(alloc, &budget);
            var context: RuntimeValidationContext = .{ .alloc = alloc, .require_physical_encoding = true, .preparation_execution = &row };
            defer context.deinit();
            const before = row.numeric.remaining;
            const value: std.json.Value = .{ .number_string = "1.5" };
            try validateDocumentFieldValueWithContext(&context, property.*, &value, true);
            try std.testing.expect(row.numeric.remaining < before);
            try std.testing.expectEqual(&row.numeric, context.numeric_execution.?.shared_context.?);
            try std.testing.expectEqual(alloc.ptr, row.numeric.alloc.ptr);
            try std.testing.expectEqual(alloc.vtable, row.numeric.alloc.vtable);
            try std.testing.expect(budget < expressions.max_allocated_bytes);
            row.numeric.remaining = 0;
            try std.testing.expectError(error.RelationalExpressionBudgetExceeded, validateDocumentFieldValueWithContext(&context, property.*, &value, true));
            row.numeric.remaining = before;
            try std.testing.expectError(error.RelationalExpressionBudgetExceeded, expressions.normalizeNumericJson(&row, value, null, true));
            const Cancel = struct {
                fn poll(_: ?*anyopaque) anyerror!void {
                    return error.Canceled;
                }
            };
            row = expressions.Execution.init(alloc, &budget);
            row.numeric.checkpoint = Cancel.poll;
            try std.testing.expectError(error.Canceled, validateDocumentFieldValueWithContext(&context, property.*, &value, true));
            row.numeric.checkpoint = null;
            try std.testing.expectError(error.Canceled, expressions.normalizeNumericJson(&row, value, null, true));
        }
    };
    try Run.run(a);
    var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{});
}

test "relational declarations exact NUMERIC composition owns plans and preserves faults and cancellation" {
    const a = std.testing.allocator;
    const Run = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const property = blk: {
                var definition = try std.json.parseFromSlice(std.json.Value, alloc, "{\"type\":\"number\",\"multipleOf\":1e-1000,\"allOf\":[{\"minimum\":1e-1000}],\"anyOf\":[{\"maximum\":1e-999},{\"const\":1e1000}],\"not\":{\"const\":2e-999},\"if\":{\"minimum\":1e-998},\"then\":{\"maximum\":1e999},\"else\":{\"maximum\":1e-999}}", .{ .parse_numbers = false });
                defer definition.deinit();
                const scope: SchemaContext = .{ .document_root = definition.value.object, .scope_schema = definition.value.object, .numeric_domain = true };
                break :blk try parseAnonymousProperty(alloc, scope, definition.value.object);
            };
            defer alloc.destroy(property);
            defer property.deinit(alloc);
            property.sql_type = .numeric;
            var context: RuntimeValidationContext = .{ .alloc = alloc, .require_physical_encoding = true };
            defer context.deinit();
            var value: std.json.Value = .{ .number_string = "1e-999" };
            try validateDocumentFieldValueWithContext(&context, property.*, &value, true);
            try std.testing.expect(context.numeric_parsed == null);
            try std.testing.expect(context.numeric_domain_value == null);
            value = .{ .number_string = "2e-999" };
            validateDocumentFieldValueWithContext(&context, property.*, &value, true) catch |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(error.InvalidBatchRequest, err);
                return;
            };
            return error.TestExpectedError;
        }
    };
    try Run.run(a);
    // Heap-dependent arena remaps must not change exhaustive fault indexes.
    var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{});

    var definition = try std.json.parseFromSlice(std.json.Value, a, "{\"type\":\"number\",\"anyOf\":[{\"type\":\"integer\"},{\"const\":1.5}]}", .{ .parse_numbers = false });
    defer definition.deinit();
    const scope: SchemaContext = .{ .document_root = definition.value.object, .scope_schema = definition.value.object, .numeric_domain = true };
    const property = try parseAnonymousProperty(a, scope, definition.value.object);
    defer a.destroy(property);
    defer property.deinit(a);
    property.sql_type = .numeric;
    var context: RuntimeValidationContext = .{ .alloc = a, .require_physical_encoding = true };
    defer context.deinit();
    var value: std.json.Value = .{ .number_string = "9007199254740993" };
    try validateDocumentFieldValueWithContext(&context, property.*, &value, true);
    value = .{ .number_string = "1.5000" };
    try validateDocumentFieldValueWithContext(&context, property.*, &value, true);
    value = .{ .string = "NaN" };
    try std.testing.expectError(error.InvalidBatchRequest, validateDocumentFieldValueWithContext(&context, property.*, &value, true));
    const Cancel = struct {
        fn check(_: ?*anyopaque) anyerror!void {
            return error.Canceled;
        }
    };
    context.numeric_execution.?.context.checkpoint = Cancel.check;
    context.numeric_execution.?.context.since_poll = 256;
    value = .{ .number_string = "1.5" };
    try std.testing.expectError(error.Canceled, validateDocumentFieldValueWithContext(&context, property.*, &value, true));
    context.numeric_execution.?.context.checkpoint = null;
    try std.testing.expectError(error.Canceled, validateDocumentFieldValueWithContext(&context, property.*, &value, true));
}

const RelationalNumericKind = enum { integer, number, numeric };

fn relationalPhysicalConstraintsAreExact(property: DocumentProperty) bool {
    return relationalPhysicalConstraintsAreExactForKind(property, null);
}

fn relationalPhysicalConstraintsAreExactForKind(property: DocumentProperty, inherited_kind: ?RelationalNumericKind) bool {
    // A JSON-backed property is one lossless bytes column. Its descendants are
    // validated as JSON but never lowered into physical numeric cells, so their
    // constraints do not need to fit a relational scalar encoding.
    if (documentPropertyUsesJsonEncoding(property) or propertyIsSqlArray(property)) return true;
    if (property.field_type) |kind| if (std.meta.stringToEnum(@import("../sql/range/value.zig").Kind, kind) != null) return true;

    const kind = inherited_kind orelse relationalNumericKind(property);
    if (kind) |numeric_kind| {
        switch (numeric_kind) {
            .integer => {
                if (property.minimum != null and property.minimum_i64 == null) return false;
                if (property.maximum != null and property.maximum_i64 == null) return false;
                if (property.exclusive_minimum != null and property.exclusive_minimum_i64 == null) return false;
                if (property.exclusive_maximum != null and property.exclusive_maximum_i64 == null) return false;
                if (property.multiple_of != null and property.multiple_of_i64 == null) return false;
            },
            .number => {
                if (!property.numeric_constraints_are_lossless_f64) return false;
            },
            .numeric => {},
        }
        if (property.const_value) |literal| {
            if (!relationalNumericLiteralIsEncodable(literal, numeric_kind)) return false;
        }
        for (property.enum_values) |literal| {
            if (!relationalNumericLiteralIsEncodable(literal, numeric_kind)) return false;
        }
    }

    for (property.prefix_items) |child| if (!relationalPhysicalConstraintsAreExactForKind(child, kind)) return false;
    for (property.properties) |child| if (!relationalPhysicalConstraintsAreExactForKind(child, kind)) return false;
    for (property.pattern_properties) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.property.*, kind)) return false;
    for (property.dependent_schemas) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.schema.*, kind)) return false;
    for (property.any_of) |child| if (!relationalPhysicalConstraintsAreExactForKind(child, kind)) return false;
    for (property.one_of) |child| if (!relationalPhysicalConstraintsAreExactForKind(child, kind)) return false;
    for (property.all_of) |child| if (!relationalPhysicalConstraintsAreExactForKind(child, kind)) return false;

    if (property.additional_properties_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.unevaluated_properties_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.property_names) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.not_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.if_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.then_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.else_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.contains_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.item) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    if (property.unevaluated_items_schema) |child| if (!relationalPhysicalConstraintsAreExactForKind(child.*, kind)) return false;
    return true;
}

fn relationalNumericKind(property: DocumentProperty) ?RelationalNumericKind {
    if (property.sql_type == .numeric) return .numeric;
    if (property.integer_only) return .integer;
    const field_type = property.field_type orelse return null;
    if (std.mem.eql(u8, field_type, "integer")) return .integer;
    if (std.mem.eql(u8, field_type, "numeric") or std.mem.eql(u8, field_type, "number")) return .number;
    return null;
}

fn relationalNumericLiteralIsEncodable(literal: []const u8, kind: RelationalNumericKind) bool {
    if (normalizeJsonDecimal(literal) == null) return true;
    return switch (kind) {
        .integer => exactI64JsonNumber(.{ .number_string = literal }) != null,
        .number => losslessJsonNumberTextToF64(literal) != null,
        .numeric => true, // Exact literals were validated by the owned plan.
    };
}

fn isRelationalStorageProperty(property: DocumentProperty) bool {
    if (property.field_type) |kind| if (std.meta.stringToEnum(@import("../sql/range/value.zig").Kind, kind) != null) return !relationalPropertyContainsRootRef(property);
    // A root reference is context-sensitive: validation resolves it against
    // the enclosing document schema, while the physical column catalog only
    // sees this property. Reject recursive relational shapes until the catalog
    // can carry and evaluate that root context without changing nullability or
    // the stored representation.
    if (relationalPropertyContainsRootRef(property)) return false;
    if (property.field_type) |field_type| {
        return std.mem.eql(u8, field_type, "keyword") or
            std.mem.eql(u8, field_type, "link") or
            std.mem.eql(u8, field_type, "string") or
            std.mem.eql(u8, field_type, "text") or
            std.mem.eql(u8, field_type, "html") or
            std.mem.eql(u8, field_type, "search_as_you_type") or
            std.mem.eql(u8, field_type, "blob") or
            std.mem.eql(u8, field_type, "boolean") or
            std.mem.eql(u8, field_type, "datetime") or
            std.mem.eql(u8, field_type, "integer") or
            std.mem.eql(u8, field_type, "numeric") or
            std.mem.eql(u8, field_type, "number") or
            std.mem.eql(u8, field_type, "geopoint") or
            std.mem.eql(u8, field_type, "geoshape") or
            std.mem.eql(u8, field_type, "embedding") or
            std.mem.eql(u8, field_type, "json") or
            std.mem.eql(u8, field_type, "sql_array") or
            std.mem.eql(u8, field_type, "sql_enum") or
            std.mem.eql(u8, field_type, "object") or
            std.mem.eql(u8, field_type, "array");
    }
    // JSON Schema object/array keywords do not imply an instance type. Without
    // an explicit type this property can admit values that the inferred
    // physical column would reject, so it is not a representable relational
    // column contract.
    return false;
}

fn relationalPropertyContainsRootRef(property: DocumentProperty) bool {
    if (property.root_ref) return true;

    for (property.prefix_items) |child| if (relationalPropertyContainsRootRef(child)) return true;
    for (property.properties) |child| if (relationalPropertyContainsRootRef(child)) return true;
    for (property.pattern_properties) |child| if (relationalPropertyContainsRootRef(child.property.*)) return true;
    for (property.dependent_schemas) |child| if (relationalPropertyContainsRootRef(child.schema.*)) return true;
    for (property.any_of) |child| if (relationalPropertyContainsRootRef(child)) return true;
    for (property.one_of) |child| if (relationalPropertyContainsRootRef(child)) return true;
    for (property.all_of) |child| if (relationalPropertyContainsRootRef(child)) return true;

    if (property.additional_properties_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.unevaluated_properties_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.property_names) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.not_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.if_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.then_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.else_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.contains_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.item) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    if (property.unevaluated_items_schema) |child| if (relationalPropertyContainsRootRef(child.*)) return true;
    return false;
}

fn parseDocumentSchemas(alloc: std.mem.Allocator, value: std.json.Value) ![]DocumentSchema {
    const object = value.object;
    const document_schemas = try alloc.alloc(DocumentSchema, object.count());
    var initialized: usize = 0;
    errdefer {
        for (document_schemas[0..initialized]) |*document_schema| document_schema.deinit(alloc);
        alloc.free(document_schemas);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        const schema_value = entry.value_ptr.object.get("schema").?;
        var named_type_seen = false;
        const context: SchemaContext = .{
            .named_type_seen = &named_type_seen,
            .document_root = schema_value.object,
            .scope_schema = schema_value.object,
        };
        const property = try parseAnonymousProperty(alloc, context, schema_value.object);
        defer alloc.destroy(property);
        errdefer property.deinit(alloc);
        document_schemas[initialized] = try parseDocumentSchemaFromProperty(alloc, entry.key_ptr.*, property);
        document_schemas[initialized].has_named_type_fields = named_type_seen;
        initialized += 1;
    }
    return document_schemas;
}

fn parseDocumentSchemaFromProperty(
    alloc: std.mem.Allocator,
    name: []const u8,
    property: *DocumentProperty,
) !DocumentSchema {
    const document_schema: DocumentSchema = .{
        .name = try alloc.dupe(u8, name),
        .min_properties = property.min_properties,
        .max_properties = property.max_properties,
        .required_fields = property.required_fields,
        .include_in_all_fields = property.include_in_all_fields,
        .properties = property.properties,
        .pattern_properties = property.pattern_properties,
        .additional_properties_allowed = property.additional_properties_allowed,
        .additional_properties_schema = property.additional_properties_schema,
        .dynamic_infer_types = property.dynamic_infer_types,
        .unevaluated_properties_allowed = property.unevaluated_properties_allowed,
        .unevaluated_properties_schema = property.unevaluated_properties_schema,
        .property_names = property.property_names,
        .dependent_required = property.dependent_required,
        .dependent_schemas = property.dependent_schemas,
        .any_of = property.any_of,
        .one_of = property.one_of,
        .all_of = property.all_of,
        .not_schema = property.not_schema,
        .if_schema = property.if_schema,
        .then_schema = property.then_schema,
        .else_schema = property.else_schema,
    };

    property.required_fields = &.{};
    property.include_in_all_fields = &.{};
    property.properties = &.{};
    property.pattern_properties = &.{};
    property.additional_properties_allowed = null;
    property.additional_properties_schema = null;
    property.dynamic_infer_types = false;
    property.unevaluated_properties_allowed = null;
    property.unevaluated_properties_schema = null;
    property.property_names = null;
    property.dependent_required = &.{};
    property.dependent_schemas = &.{};
    property.any_of = &.{};
    property.one_of = &.{};
    property.all_of = &.{};
    property.not_schema = null;
    property.if_schema = null;
    property.then_schema = null;
    property.else_schema = null;
    property.deinit(alloc);
    return document_schema;
}

fn parseDocumentProperties(alloc: std.mem.Allocator, context: SchemaContext, object: std.json.ObjectMap) anyerror![]DocumentProperty {
    const properties = try alloc.alloc(DocumentProperty, object.count());
    var initialized: usize = 0;
    errdefer {
        for (properties[0..initialized]) |*property| property.deinit(alloc);
        alloc.free(properties);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        const property_object = switch (entry.value_ptr.*) {
            .object => |property_object| property_object,
            else => return error.InvalidSchemaUpdateRequest,
        };
        const property = try parseAnonymousProperty(alloc, context, property_object);
        defer alloc.destroy(property);
        errdefer property.deinit(alloc);
        const name = try alloc.dupe(u8, entry.key_ptr.*);
        alloc.free(property.name);
        property.name = name;
        properties[initialized] = property.*;
        initialized += 1;
    }
    return properties;
}

/// Bind a referenced scalar without copying an entire wide schema. The same
/// property parser and runtime mapper used by the immutable layout remain the
/// authority, including local references, nullable types and datetime mappings.
pub fn projectedRelationalColumnType(alloc: std.mem.Allocator, document: std.json.ObjectMap, name: []const u8) !?storage_schema.RelationalColumnType {
    var object = document;
    var context: SchemaContext = .{ .document_root = document, .scope_schema = document };
    for (0..16) |_| {
        const ref = object.get("$ref") orelse break;
        if (hasRefSiblings(object)) return null;
        const path = try parseSchemaRefPath(ref);
        if (isRootSchemaRef(path)) return null;
        object = try resolveSchemaRef(context, path);
        context = context.child(object);
    } else return error.InvalidSchemaUpdateRequest;
    const properties = object.get("properties") orelse return null;
    if (properties != .object) return null;
    const raw = properties.object.get(name) orelse return null;
    if (raw != .object) return null;
    const property = try parseAnonymousProperty(alloc, context, raw.object);
    defer alloc.destroy(property);
    defer property.deinit(alloc);
    return @import("mod.zig").runtimeRelationalColumnType(property.*);
}

fn parseAnonymousProperty(alloc: std.mem.Allocator, context: SchemaContext, unresolved_object: std.json.ObjectMap) anyerror!*DocumentProperty {
    const current_context = context.child(unresolved_object);
    if (unresolved_object.get("$ref")) |ref_value| {
        const ref_path = try parseSchemaRefPath(ref_value);
        if (isRootSchemaRef(ref_path)) {
            const property = try parseAnonymousPropertyKeywords(alloc, current_context, unresolved_object);
            property.root_ref = true;
            return property;
        }
        const resolved_property = try parseAnonymousProperty(alloc, current_context, try resolveSchemaRef(current_context, ref_path));
        errdefer {
            resolved_property.deinit(alloc);
            alloc.destroy(resolved_property);
        }
        if (!hasRefSiblings(unresolved_object)) return resolved_property;

        const sibling_property = try parseAnonymousPropertyKeywords(alloc, current_context, unresolved_object);
        errdefer {
            sibling_property.deinit(alloc);
            alloc.destroy(sibling_property);
        }

        const combined = try alloc.create(DocumentProperty);
        errdefer alloc.destroy(combined);
        const all_of = try alloc.alloc(DocumentProperty, 2);
        all_of[0] = resolved_property.*;
        all_of[1] = sibling_property.*;
        alloc.destroy(resolved_property);
        alloc.destroy(sibling_property);
        combined.* = .{
            .name = try alloc.dupe(u8, ""),
            .all_of = all_of,
        };
        return combined;
    }
    return try parseAnonymousPropertyKeywords(alloc, current_context, unresolved_object);
}

fn jsonNumberKeywordIsLosslessF64(object: std.json.ObjectMap, name: []const u8) bool {
    const value = object.get(name) orelse return true;
    return value == .null or documentNumberToF64(value) != null;
}

fn parseAnonymousPropertyKeywords(alloc: std.mem.Allocator, context: SchemaContext, object: std.json.ObjectMap) anyerror!*DocumentProperty {
    // Commit ownership directly to the existing heap node. Independent local
    // owners and their cleanup copies otherwise grow every recursive Debug
    // frame enough to exhaust the serving thread's stack on ordinary schemas.
    const property = try alloc.create(DocumentProperty);
    property.* = .{ .name = "" };
    errdefer {
        property.deinit(alloc);
        alloc.destroy(property);
    }

    // Scalar parsing owns large Debug temporaries. Finish that work before
    // descending so nested schemas retain only the child traversal frame.
    try @call(.never_inline, parseScalarPropertyKeywords, .{ alloc, context.numeric_domain, object, property });
    if (property.named_type_id != null) if (context.named_type_seen) |seen| {
        seen.* = true;
    };
    property.properties = if (object.get("properties")) |properties_value|
        if (properties_value == .object) try parseDocumentProperties(alloc, context, properties_value.object) else &[_]DocumentProperty{}
    else
        &[_]DocumentProperty{};
    try @call(.never_inline, parseChildPropertyKeywords, .{ alloc, context, object, property });
    try validatePropertyKeywords(property);
    return property;
}

fn parseScalarPropertyKeywords(alloc: std.mem.Allocator, numeric_domain: bool, object: std.json.ObjectMap, property: *DocumentProperty) anyerror!void {
    const type_spec = if (object.get("type")) |property_type|
        try parseTypeSpec(alloc, property_type, false)
    else
        ParsedTypeSpec{};
    property.field_type = type_spec.field_type;
    property.integer_only = type_spec.integer_only;
    if (object.get("x-antfly-column-name")) |name| {
        if (name != .string or name.string.len == 0 or name.string.len > 128 or std.mem.indexOfScalar(u8, name.string, 0) != null or
            std.mem.eql(u8, name.string, "_id") or std.mem.eql(u8, name.string, "_doc") or std.mem.eql(u8, name.string, "_version")) return error.InvalidSchemaUpdateRequest;
        property.sql_column_name = try alloc.dupe(u8, name.string);
    }
    property.named_type_id = if (object.get("x-antfly-sql-type-id")) |value| id: {
        const number = exactU64JsonNumber(value) orelse return error.InvalidSchemaUpdateRequest;
        if (number == 0) return error.InvalidSchemaUpdateRequest;
        break :id number;
    } else null;
    const enum_family = if (property.field_type) |physical| std.mem.eql(u8, physical, "sql_enum") else false;
    if ((enum_family and property.named_type_id == null) or (enum_family and (object.contains("x-antfly-sql-type") or object.contains("x-antfly-sql-numeric-modifier")))) return error.InvalidSchemaUpdateRequest;
    property.sql_type = if (object.get("x-antfly-sql-type")) |value| blk: {
        if (value != .string) return error.InvalidSchemaUpdateRequest;
        const physical = property.field_type orelse return error.InvalidSchemaUpdateRequest;
        const Type = @import("../common/sql_builtin_type.zig").Type;
        // Array element identity never changes the array envelope into a scalar.
        const kind = if (std.mem.eql(u8, physical, "sql_array"))
            Type.fromWire(std.meta.stringToEnum(relational_wire.SQLArrayElementType, value.string) orelse return error.InvalidSchemaUpdateRequest)
        else
            Type.fromWire(std.meta.stringToEnum(relational_wire.SQLBuiltinType, value.string) orelse return error.InvalidSchemaUpdateRequest);
        const matches = std.mem.eql(u8, physical, "sql_array") or switch (kind) {
            .text, .uuid => std.mem.eql(u8, physical, "string") or std.mem.eql(u8, physical, "keyword") or std.mem.eql(u8, physical, "text"),
            .int16, .int32, .int64 => type_spec.integer_only or std.mem.eql(u8, physical, "integer"),
            .float32, .float64 => !type_spec.integer_only and (std.mem.eql(u8, physical, "numeric") or std.mem.eql(u8, physical, "number")),
            .boolean => std.mem.eql(u8, physical, "boolean"),
            .jsonb => std.mem.eql(u8, physical, "json"),
            .numeric => !type_spec.integer_only and (std.mem.eql(u8, physical, "numeric") or std.mem.eql(u8, physical, "number")),
        };
        if (!matches) return error.InvalidSchemaUpdateRequest;
        break :blk kind;
    } else null;
    if (property.field_type) |physical| if (std.mem.eql(u8, physical, "sql_array") and property.sql_type == null) return error.InvalidSchemaUpdateRequest;
    property.numeric_modifier = if (object.get("x-antfly-sql-numeric-modifier")) |value| blk: {
        if (property.sql_type != .numeric) return error.InvalidSchemaUpdateRequest;
        break :blk @import("../sql/numeric/storage.zig").modifierFromJson(value) catch return error.InvalidSchemaUpdateRequest;
    } else null;
    property.format = if (object.get("format")) |format_value|
        switch (format_value) {
            .string => |format_string| try alloc.dupe(u8, format_string),
            .null => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    if (property.sql_type) |kind| if (property.format) |name| {
        if (std.mem.eql(u8, name, "uuid") and kind != .uuid) return error.InvalidSchemaUpdateRequest;
    };
    property.allows_null = type_spec.allows_null or parseNullableFlag(object);
    property.const_value = if (object.get("const")) |const_schema_value|
        try stringifyJsonValue(alloc, const_schema_value)
    else
        null;
    property.numeric_constraints = if (numeric_domain) try @import("numeric_constraints.zig").Plan.create(alloc, object) else null;
    property.minimum = if (numeric_domain) null else if (object.get("minimum")) |minimum_value|
        if (minimum_value == .null) null else parseJsonNumber(minimum_value) catch return error.InvalidSchemaUpdateRequest
    else
        null;
    property.minimum_i64 = if (object.get("minimum")) |minimum_value|
        if (minimum_value == .null) null else exactI64JsonNumber(minimum_value)
    else
        null;
    property.maximum = if (numeric_domain) null else if (object.get("maximum")) |maximum_value|
        if (maximum_value == .null) null else parseJsonNumber(maximum_value) catch return error.InvalidSchemaUpdateRequest
    else
        null;
    property.maximum_i64 = if (object.get("maximum")) |maximum_value|
        if (maximum_value == .null) null else exactI64JsonNumber(maximum_value)
    else
        null;
    property.exclusive_minimum = if (numeric_domain) null else if (object.get("exclusiveMinimum")) |exclusive_minimum_value|
        if (exclusive_minimum_value == .null) null else parseJsonNumber(exclusive_minimum_value) catch return error.InvalidSchemaUpdateRequest
    else
        null;
    property.exclusive_minimum_i64 = if (object.get("exclusiveMinimum")) |exclusive_minimum_value|
        if (exclusive_minimum_value == .null) null else exactI64JsonNumber(exclusive_minimum_value)
    else
        null;
    property.exclusive_maximum = if (numeric_domain) null else if (object.get("exclusiveMaximum")) |exclusive_maximum_value|
        if (exclusive_maximum_value == .null) null else parseJsonNumber(exclusive_maximum_value) catch return error.InvalidSchemaUpdateRequest
    else
        null;
    property.exclusive_maximum_i64 = if (object.get("exclusiveMaximum")) |exclusive_maximum_value|
        if (exclusive_maximum_value == .null) null else exactI64JsonNumber(exclusive_maximum_value)
    else
        null;
    property.multiple_of = if (numeric_domain) null else if (object.get("multipleOf")) |multiple_of_value|
        if (multiple_of_value == .null) null else blk: {
            const parsed = parseJsonNumber(multiple_of_value) catch return error.InvalidSchemaUpdateRequest;
            if (parsed <= 0) return error.InvalidSchemaUpdateRequest;
            break :blk parsed;
        }
    else
        null;
    property.numeric_constraints_are_lossless_f64 =
        jsonNumberKeywordIsLosslessF64(object, "minimum") and
        jsonNumberKeywordIsLosslessF64(object, "maximum") and
        jsonNumberKeywordIsLosslessF64(object, "exclusiveMinimum") and
        jsonNumberKeywordIsLosslessF64(object, "exclusiveMaximum") and
        jsonNumberKeywordIsLosslessF64(object, "multipleOf");
    property.multiple_of_i64 = if (object.get("multipleOf")) |multiple_of_value|
        if (multiple_of_value == .null) null else exactPositiveI64JsonNumber(multiple_of_value)
    else
        null;
    property.min_length = if (object.get("minLength")) |min_length_value|
        if (min_length_value == .null) null else exactU64JsonNumber(min_length_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.max_length = if (object.get("maxLength")) |max_length_value|
        if (max_length_value == .null) null else exactU64JsonNumber(max_length_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.min_properties = if (object.get("minProperties")) |min_properties_value|
        if (min_properties_value == .null) null else exactU64JsonNumber(min_properties_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.max_properties = if (object.get("maxProperties")) |max_properties_value|
        if (max_properties_value == .null) null else exactU64JsonNumber(max_properties_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.pattern = if (object.get("pattern")) |pattern_value|
        switch (pattern_value) {
            .string => |pattern_string| try alloc.dupe(u8, pattern_string),
            .null => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    property.min_items = if (object.get("minItems")) |min_items_value|
        if (min_items_value == .null) null else exactU64JsonNumber(min_items_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.max_items = if (object.get("maxItems")) |max_items_value|
        if (max_items_value == .null) null else exactU64JsonNumber(max_items_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.min_contains = if (object.get("minContains")) |min_contains_value|
        if (min_contains_value == .null) null else exactU64JsonNumber(min_contains_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.max_contains = if (object.get("maxContains")) |max_contains_value|
        if (max_contains_value == .null) null else exactU64JsonNumber(max_contains_value) orelse return error.InvalidSchemaUpdateRequest
    else
        null;
    property.unique_items = if (object.get("uniqueItems")) |unique_items_value|
        if (unique_items_value == .null) false else unique_items_value.bool
    else
        false;
    property.enum_values = if (object.get("enum")) |enum_value|
        if (enum_value == .array) try parseEnumValues(alloc, enum_value.array) else &[_][]const u8{}
    else
        &[_][]const u8{};

    property.required_fields = if (object.get("required")) |required|
        if (required == .array) try parseRequiredFields(alloc, required.array) else &[_][]const u8{}
    else
        &[_][]const u8{};
    property.antfly_types = if (object.get("x-antfly-types")) |types_value|
        if (types_value == .array) try parseRequiredFields(alloc, types_value.array) else &[_][]const u8{}
    else
        &[_][]const u8{};
    property.antfly_field = if (object.get("x-antfly-field")) |field_value|
        if (field_value == .object) try parseFieldMappingSpec(alloc, "", field_value.object, true) else null
    else
        null;
    property.analyzer = if (object.get("x-antfly-analyzer")) |analyzer_value|
        switch (analyzer_value) {
            .string => |name| try alloc.dupe(u8, name),
            .null => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    property.antfly_index = if (object.get("x-antfly-index")) |index_value|
        switch (index_value) {
            .bool => |enabled| enabled,
            .null => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    property.include_in_all_fields = if (object.get("x-antfly-include-in-all")) |include_value|
        if (include_value == .array) try parseRequiredFields(alloc, include_value.array) else &[_][]const u8{}
    else
        &[_][]const u8{};
}

fn parseChildPropertyKeywords(alloc: std.mem.Allocator, context: SchemaContext, object: std.json.ObjectMap, property: *DocumentProperty) anyerror!void {
    property.prefix_items = if (object.get("prefixItems")) |prefix_items_value|
        if (prefix_items_value == .array) try parsePropertyVariants(alloc, context, prefix_items_value.array) else &[_]DocumentProperty{}
    else
        &[_]DocumentProperty{};
    property.additional_items_allowed = if (object.get("additionalItems")) |additional_items_value|
        switch (additional_items_value) {
            .bool => |allowed| allowed,
            .null, .object => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    property.additional_properties_allowed = if (object.get("additionalProperties")) |additional_properties_value|
        switch (additional_properties_value) {
            .bool => |allowed| allowed,
            .null, .object => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    property.additional_properties_schema = if (object.get("additionalProperties")) |additional_properties_value|
        if (additional_properties_value == .object) try parseAnonymousProperty(alloc, context, additional_properties_value.object) else null
    else
        null;
    property.dynamic_infer_types = if (object.get("x-antfly-dynamic-indexing")) |dynamic_indexing_value|
        try parseDynamicIndexingMode(dynamic_indexing_value)
    else
        false;
    property.unevaluated_properties_allowed = if (object.get("unevaluatedProperties")) |unevaluated_properties_value|
        switch (unevaluated_properties_value) {
            .bool => |allowed| allowed,
            .null, .object => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    property.unevaluated_properties_schema = if (object.get("unevaluatedProperties")) |unevaluated_properties_value|
        if (unevaluated_properties_value == .object) try parseAnonymousProperty(alloc, context, unevaluated_properties_value.object) else null
    else
        null;
    property.pattern_properties = if (object.get("patternProperties")) |pattern_properties_value|
        if (pattern_properties_value == .object) try parsePatternProperties(alloc, context, pattern_properties_value.object) else &[_]PatternProperty{}
    else
        &[_]PatternProperty{};

    property.property_names = if (object.get("propertyNames")) |property_names_value|
        if (property_names_value == .object) try parseAnonymousProperty(alloc, context, property_names_value.object) else null
    else
        null;
    property.dependent_required = blk: {
        var explicit = if (object.get("dependentRequired")) |dependent_required_value|
            if (dependent_required_value == .object) try parseDependentRequired(alloc, dependent_required_value.object) else &[_]DependentRequired{}
        else
            &[_]DependentRequired{};
        errdefer freeDependentRequiredSlice(alloc, explicit);
        var legacy = if (object.get("dependencies")) |dependencies_value|
            if (dependencies_value == .object) try parseLegacyDependentRequired(alloc, dependencies_value.object) else &[_]DependentRequired{}
        else
            &[_]DependentRequired{};
        errdefer freeDependentRequiredSlice(alloc, legacy);
        const merged = try mergeDependentRequiredSlices(alloc, explicit, legacy);
        explicit = &[_]DependentRequired{};
        legacy = &[_]DependentRequired{};
        break :blk merged;
    };
    property.dependent_schemas = blk: {
        var explicit = if (object.get("dependentSchemas")) |dependent_schemas_value|
            if (dependent_schemas_value == .object) try parseDependentSchemas(alloc, context, dependent_schemas_value.object) else &[_]DependentSchema{}
        else
            &[_]DependentSchema{};
        errdefer freeDependentSchemaSlice(alloc, explicit);
        var legacy = if (object.get("dependencies")) |dependencies_value|
            if (dependencies_value == .object) try parseLegacyDependentSchemas(alloc, context, dependencies_value.object) else &[_]DependentSchema{}
        else
            &[_]DependentSchema{};
        errdefer freeDependentSchemaSlice(alloc, legacy);
        const merged = try mergeDependentSchemaSlices(alloc, explicit, legacy);
        explicit = &[_]DependentSchema{};
        legacy = &[_]DependentSchema{};
        break :blk merged;
    };
    property.any_of = if (object.get("anyOf")) |any_of_value|
        if (any_of_value == .array) try parsePropertyVariants(alloc, context, any_of_value.array) else &[_]DocumentProperty{}
    else
        &[_]DocumentProperty{};
    property.one_of = if (object.get("oneOf")) |one_of_value|
        if (one_of_value == .array) try parsePropertyVariants(alloc, context, one_of_value.array) else &[_]DocumentProperty{}
    else
        &[_]DocumentProperty{};
    property.all_of = if (object.get("allOf")) |all_of_value|
        if (all_of_value == .array) try parsePropertyVariants(alloc, context, all_of_value.array) else &[_]DocumentProperty{}
    else
        &[_]DocumentProperty{};
    property.not_schema = if (object.get("not")) |not_value|
        if (not_value == .object) try parseAnonymousProperty(alloc, context, not_value.object) else null
    else
        null;
    property.if_schema = if (object.get("if")) |if_value|
        if (if_value == .object) try parseAnonymousProperty(alloc, context, if_value.object) else null
    else
        null;
    property.then_schema = if (object.get("then")) |then_value|
        if (then_value == .object) try parseAnonymousProperty(alloc, context, then_value.object) else null
    else
        null;
    property.else_schema = if (object.get("else")) |else_value|
        if (else_value == .object) try parseAnonymousProperty(alloc, context, else_value.object) else null
    else
        null;
    property.contains_schema = if (object.get("contains")) |contains_value|
        if (contains_value == .object) try parseAnonymousProperty(alloc, context, contains_value.object) else null
    else
        null;

    property.item = if (object.get("items")) |items_value|
        if (items_value == .object) try parseAnonymousProperty(alloc, context, items_value.object) else null
    else if (object.get("additionalItems")) |additional_items_value|
        if (additional_items_value == .object) try parseAnonymousProperty(alloc, context, additional_items_value.object) else null
    else
        null;
    property.unevaluated_items_allowed = if (object.get("unevaluatedItems")) |unevaluated_items_value|
        switch (unevaluated_items_value) {
            .bool => |allowed| allowed,
            .null, .object => null,
            else => return error.InvalidSchemaUpdateRequest,
        }
    else
        null;
    property.unevaluated_items_schema = if (object.get("unevaluatedItems")) |unevaluated_items_value|
        if (unevaluated_items_value == .object) try parseAnonymousProperty(alloc, context, unevaluated_items_value.object) else null
    else
        null;
}

fn validatePropertyKeywords(property: *DocumentProperty) !void {
    const array_like = schemaShapeIsArrayLike(
        property.field_type,
        property.min_items,
        property.max_items,
        property.prefix_items.len,
        property.additional_items_allowed != null,
        property.item != null,
        property.unevaluated_items_allowed != null,
        property.unevaluated_items_schema != null,
        property.contains_schema != null,
        property.min_contains,
        property.max_contains,
        property.unique_items,
    );
    if (array_like) {
        if (fieldMappingContainsSortable(property.antfly_field)) return error.InvalidSchemaUpdateRequest;
        if (documentPropertiesContainSortableMapping(property.prefix_items)) return error.InvalidSchemaUpdateRequest;
        if (property.item) |array_item| {
            if (documentPropertyContainsSortableMapping(array_item.*)) return error.InvalidSchemaUpdateRequest;
        }
        if (property.contains_schema) |contains_item| {
            if (documentPropertyContainsSortableMapping(contains_item.*)) return error.InvalidSchemaUpdateRequest;
        }
        if (property.unevaluated_items_schema) |unevaluated_item| {
            if (documentPropertyContainsSortableMapping(unevaluated_item.*)) return error.InvalidSchemaUpdateRequest;
        }
    }

    if (!array_like and (property.antfly_index orelse true)) {
        try validateFieldMappingSchemaCompatibility(property.field_type, property.antfly_field);
    }

    if (property.dynamic_infer_types and (!(property.additional_properties_allowed orelse false) or property.additional_properties_schema != null)) {
        return error.InvalidSchemaUpdateRequest;
    }
}

test "relational contract property child traversal retains every keyword and sibling" {
    const alloc = std.testing.allocator;
    const cases = [_][]const u8{
        \\{"$defs":{"a":{"type":"string"},"b":CHILD}}
        ,
        \\{"properties":{"a":{"type":"string"},"b":CHILD}}
        ,
        \\{"patternProperties":{"^a":{"type":"string"},"^b":CHILD}}
        ,
        \\{"dependentSchemas":{"a":{"type":"string"},"b":CHILD}}
        ,
        \\{"dependencies":{"a":["b"],"b":CHILD}}
        ,
        \\{"prefixItems":[{"type":"string"},CHILD]}
        ,
        \\{"anyOf":[{"type":"string"},CHILD]}
        ,
        \\{"oneOf":[{"type":"string"},CHILD]}
        ,
        \\{"allOf":[{"type":"string"},CHILD]}
        ,
        \\{"propertyNames":CHILD}
        ,
        \\{"additionalProperties":CHILD}
        ,
        \\{"unevaluatedProperties":CHILD}
        ,
        \\{"items":CHILD}
        ,
        \\{"prefixItems":[],"additionalItems":CHILD}
        ,
        \\{"unevaluatedItems":CHILD}
        ,
        \\{"contains":CHILD}
        ,
        \\{"not":CHILD}
        ,
        \\{"if":CHILD}
        ,
        \\{"if":{},"then":CHILD}
        ,
        \\{"if":{},"else":CHILD}
        ,
    };
    for (cases) |template| for ([_]bool{ false, true }) |invalid| {
        const text = try std.mem.replaceOwned(u8, alloc, template, "CHILD", if (invalid) "{\"type\":7}" else "{\"type\":\"string\"}");
        defer alloc.free(text);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, text, .{});
        defer parsed.deinit();
        if (invalid) {
            try std.testing.expectError(error.InvalidSchemaUpdateRequest, validatePropertySchemaDefinition(parsed.value));
        } else try validatePropertySchemaDefinition(parsed.value);
    };
}

test "relational contract schema parsing uses bounded stack and unwinds partial ownership" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var input: std.ArrayList(u8) = .empty;
    defer input.deinit(alloc);
    try input.appendSlice(alloc, "{\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":");
    for (0..32) |_| try input.appendSlice(alloc, "{\"type\":\"object\",\"properties\":{\"child\":");
    try input.appendSlice(alloc, "{\"type\":\"string\",\"enum\":[\"a\",\"b\"],\"minLength\":1,\"pattern\":\".\"}");
    for (0..32) |_| try input.appendSlice(alloc, "}}");
    try input.appendSlice(alloc, "}}}");
    const Probe = struct {
        input: []const u8,
        failure: ?anyerror = null,
        stack_start: usize = 0,
        peak_stack_bytes: usize = 0,
        backing: std.mem.Allocator = undefined,

        fn observeStack(self: *@This()) void {
            const here = @frameAddress();
            const used = if (here < self.stack_start) self.stack_start - here else here - self.stack_start;
            self.peak_stack_bytes = @max(self.peak_stack_bytes, used);
        }
        fn allocate(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observeStack();
            return self.backing.rawAlloc(len, alignment, ra);
        }
        fn resize(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observeStack();
            return self.backing.rawResize(bytes, alignment, len, ra);
        }
        fn remap(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observeStack();
            return self.backing.rawRemap(bytes, alignment, len, ra);
        }
        fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observeStack();
            self.backing.rawFree(bytes, alignment, ra);
        }

        fn parse(a: std.mem.Allocator, text: []const u8) !void {
            var parsed = try parseSchema(a, text);
            defer parsed.deinit(a);
            try std.testing.expectEqual(@as(usize, 1), parsed.document_schemas.len);
        }

        fn run(self: *@This()) void {
            // Measure parser stack, not the DWARF unwinder's additional
            // recursive stack at every allocation. Leak/ownership checking
            // stays enabled; failure enumeration below retains full traces
            // on the normal test thread.
            var checked: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
            defer std.debug.assert(checked.deinit() == 0);
            self.backing = checked.allocator();
            self.stack_start = @frameAddress();
            const measured: std.mem.Allocator = .{ .ptr = self, .vtable = &.{ .alloc = allocate, .resize = resize, .remap = remap, .free = free } };
            parse(measured, self.input) catch |err| {
                self.failure = err;
            };
        }
    };
    var probe = Probe{ .input = input.items };
    // Linux includes static TLS in the requested pthread stack mapping. Its
    // size varies with linked runtime owners, so a 1 MiB mapping does not give
    // the parser 1 MiB of usable stack. Use the ordinary serving stack and
    // measure parser/ownership traversal at every allocation and release.
    const thread = try std.Thread.spawn(.{}, Probe.run, .{&probe});
    thread.join();
    if (probe.failure) |err| return err;
    std.debug.print("SCHEMA_STACK depth=32 peak_bytes={d} budget_bytes={d}\n", .{ probe.peak_stack_bytes, 1024 * 1024 });
    try std.testing.expect(probe.peak_stack_bytes > 0 and probe.peak_stack_bytes <= 1024 * 1024);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Probe.parse, .{input.items});
}

fn schemaShapeIsArrayLike(
    field_type: ?[]const u8,
    min_items: ?u64,
    max_items: ?u64,
    prefix_items_len: usize,
    has_additional_items: bool,
    has_item: bool,
    has_unevaluated_items: bool,
    has_unevaluated_items_schema: bool,
    has_contains_schema: bool,
    min_contains: ?u64,
    max_contains: ?u64,
    unique_items: bool,
) bool {
    if (field_type) |name| {
        if (std.mem.eql(u8, name, "array")) return true;
    }
    return min_items != null or
        max_items != null or
        prefix_items_len > 0 or
        has_additional_items or
        has_item or
        has_unevaluated_items or
        has_unevaluated_items_schema or
        has_contains_schema or
        min_contains != null or
        max_contains != null or
        unique_items;
}

fn fieldMappingContainsSortable(mapping: ?DynamicTemplate) bool {
    const resolved = mapping orelse return false;
    if (resolved.sortable orelse false) return true;
    return dynamicTemplatesContainSortableMapping(resolved.fields);
}

fn dynamicTemplatesContainSortableMapping(templates: []const DynamicTemplate) bool {
    for (templates) |template| {
        if (fieldMappingContainsSortable(template)) return true;
    }
    return false;
}

fn documentPropertiesContainSortableMapping(properties: []const DocumentProperty) bool {
    for (properties) |property| {
        if (documentPropertyContainsSortableMapping(property)) return true;
    }
    return false;
}

fn documentPropertyContainsSortableMapping(property: DocumentProperty) bool {
    if (fieldMappingContainsSortable(property.antfly_field)) return true;
    if (documentPropertiesContainSortableMapping(property.prefix_items)) return true;
    if (documentPropertiesContainSortableMapping(property.properties)) return true;
    for (property.pattern_properties) |pattern_property| {
        if (documentPropertyContainsSortableMapping(pattern_property.property.*)) return true;
    }
    if (property.additional_properties_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.unevaluated_properties_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.property_names) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    for (property.dependent_schemas) |dependent_schema| {
        if (documentPropertyContainsSortableMapping(dependent_schema.schema.*)) return true;
    }
    if (documentPropertiesContainSortableMapping(property.any_of)) return true;
    if (documentPropertiesContainSortableMapping(property.one_of)) return true;
    if (documentPropertiesContainSortableMapping(property.all_of)) return true;
    if (property.not_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.if_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.then_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.else_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.contains_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.item) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    if (property.unevaluated_items_schema) |child| {
        if (documentPropertyContainsSortableMapping(child.*)) return true;
    }
    return false;
}

fn parseDynamicIndexingMode(value: std.json.Value) !bool {
    if (value != .object) return error.InvalidSchemaUpdateRequest;
    const mode_value = value.object.get("mode") orelse return error.InvalidSchemaUpdateRequest;
    return switch (mode_value) {
        .string => |mode| if (std.mem.eql(u8, mode, "infer_types")) true else error.InvalidSchemaUpdateRequest,
        else => error.InvalidSchemaUpdateRequest,
    };
}

fn parseDependentRequired(alloc: std.mem.Allocator, object: std.json.ObjectMap) ![]DependentRequired {
    const dependencies = try alloc.alloc(DependentRequired, object.count());
    var initialized: usize = 0;
    errdefer {
        for (dependencies[0..initialized]) |*dependency| dependency.deinit(alloc);
        alloc.free(dependencies);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        const required = switch (entry.value_ptr.*) {
            .array => |required| required,
            else => return error.InvalidSchemaUpdateRequest,
        };
        dependencies[initialized] = .{
            .name = try alloc.dupe(u8, entry.key_ptr.*),
            .required_fields = try parseRequiredFields(alloc, required),
        };
        initialized += 1;
    }
    return dependencies;
}

fn parseDependentSchemas(alloc: std.mem.Allocator, context: SchemaContext, object: std.json.ObjectMap) ![]DependentSchema {
    const dependencies = try alloc.alloc(DependentSchema, object.count());
    var initialized: usize = 0;
    errdefer {
        for (dependencies[0..initialized]) |*dependency| dependency.deinit(alloc);
        alloc.free(dependencies);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        const schema_object = switch (entry.value_ptr.*) {
            .object => |schema_object| schema_object,
            else => return error.InvalidSchemaUpdateRequest,
        };
        dependencies[initialized] = .{
            .name = try alloc.dupe(u8, entry.key_ptr.*),
            .schema = try parseAnonymousProperty(alloc, context, schema_object),
        };
        initialized += 1;
    }
    return dependencies;
}

fn parseLegacyDependentRequired(alloc: std.mem.Allocator, object: std.json.ObjectMap) ![]DependentRequired {
    const dependencies = try alloc.alloc(DependentRequired, object.count());
    var initialized: usize = 0;
    errdefer {
        for (dependencies[0..initialized]) |*dependency| dependency.deinit(alloc);
        alloc.free(dependencies);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .array) continue;
        dependencies[initialized] = .{
            .name = try alloc.dupe(u8, entry.key_ptr.*),
            .required_fields = try parseRequiredFields(alloc, entry.value_ptr.array),
        };
        initialized += 1;
    }

    if (initialized == 0) {
        alloc.free(dependencies);
        return &[_]DependentRequired{};
    }
    if (initialized == dependencies.len) return dependencies;

    const trimmed = try alloc.alloc(DependentRequired, initialized);
    @memcpy(trimmed, dependencies[0..initialized]);
    alloc.free(dependencies);
    return trimmed;
}

fn parseLegacyDependentSchemas(alloc: std.mem.Allocator, context: SchemaContext, object: std.json.ObjectMap) ![]DependentSchema {
    const dependencies = try alloc.alloc(DependentSchema, object.count());
    var initialized: usize = 0;
    errdefer {
        for (dependencies[0..initialized]) |*dependency| dependency.deinit(alloc);
        alloc.free(dependencies);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object) continue;
        dependencies[initialized] = .{
            .name = try alloc.dupe(u8, entry.key_ptr.*),
            .schema = try parseAnonymousProperty(alloc, context, entry.value_ptr.object),
        };
        initialized += 1;
    }

    if (initialized == 0) {
        alloc.free(dependencies);
        return &[_]DependentSchema{};
    }
    if (initialized == dependencies.len) return dependencies;

    const trimmed = try alloc.alloc(DependentSchema, initialized);
    @memcpy(trimmed, dependencies[0..initialized]);
    alloc.free(dependencies);
    return trimmed;
}

fn freeDependentRequiredSlice(alloc: std.mem.Allocator, dependencies: []const DependentRequired) void {
    for (dependencies) |dependency| {
        var owned = dependency;
        owned.deinit(alloc);
    }
    if (dependencies.len > 0) alloc.free(dependencies);
}

fn freeDependentSchemaSlice(alloc: std.mem.Allocator, dependencies: []const DependentSchema) void {
    for (dependencies) |dependency| {
        var owned = dependency;
        owned.deinit(alloc);
    }
    if (dependencies.len > 0) alloc.free(dependencies);
}

fn mergeDependentRequiredSlices(
    alloc: std.mem.Allocator,
    primary: []const DependentRequired,
    legacy: []const DependentRequired,
) ![]const DependentRequired {
    if (primary.len == 0) return legacy;
    if (legacy.len == 0) return primary;

    const merged = try alloc.alloc(DependentRequired, primary.len + legacy.len);
    @memcpy(merged[0..primary.len], primary);
    @memcpy(merged[primary.len..], legacy);
    alloc.free(primary);
    alloc.free(legacy);
    return merged;
}

fn mergeDependentSchemaSlices(
    alloc: std.mem.Allocator,
    primary: []const DependentSchema,
    legacy: []const DependentSchema,
) ![]const DependentSchema {
    if (primary.len == 0) return legacy;
    if (legacy.len == 0) return primary;

    const merged = try alloc.alloc(DependentSchema, primary.len + legacy.len);
    @memcpy(merged[0..primary.len], primary);
    @memcpy(merged[primary.len..], legacy);
    alloc.free(primary);
    alloc.free(legacy);
    return merged;
}

fn parseTypeSpec(alloc: std.mem.Allocator, value: std.json.Value, require_object_only: bool) !ParsedTypeSpec {
    const validated = try validateTypeSpecDefinition(value, require_object_only);
    return .{
        .field_type = if (validated.field_type) |field_type| try alloc.dupe(u8, field_type) else null,
        .integer_only = validated.integer_only,
        .allows_null = validated.allows_null,
    };
}

fn parseNullableFlag(object: std.json.ObjectMap) bool {
    return if (object.get("nullable")) |nullable|
        switch (nullable) {
            .bool => |enabled| enabled,
            .null => false,
            else => false,
        }
    else
        false;
}

fn parsePatternProperties(alloc: std.mem.Allocator, context: SchemaContext, object: std.json.ObjectMap) ![]PatternProperty {
    const properties = try alloc.alloc(PatternProperty, object.count());
    var initialized: usize = 0;
    errdefer {
        for (properties[0..initialized]) |*property| property.deinit(alloc);
        alloc.free(properties);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        const property_object = switch (entry.value_ptr.*) {
            .object => |property_object| property_object,
            else => return error.InvalidSchemaUpdateRequest,
        };
        properties[initialized] = .{
            .pattern = try alloc.dupe(u8, entry.key_ptr.*),
            .property = try parseAnonymousProperty(alloc, context, property_object),
        };
        initialized += 1;
    }
    return properties;
}

fn parseRequiredFields(alloc: std.mem.Allocator, required: std.json.Array) ![][]const u8 {
    const fields = try alloc.alloc([]const u8, required.items.len);
    var initialized: usize = 0;
    errdefer {
        for (fields[0..initialized]) |field_name| alloc.free(field_name);
        alloc.free(fields);
    }

    for (required.items) |entry| {
        fields[initialized] = try alloc.dupe(u8, entry.string);
        initialized += 1;
    }
    return fields;
}

fn parseEnumValues(alloc: std.mem.Allocator, values: std.json.Array) ![][]const u8 {
    const enum_values = try alloc.alloc([]const u8, values.items.len);
    var initialized: usize = 0;
    errdefer {
        for (enum_values[0..initialized]) |enum_value| alloc.free(enum_value);
        alloc.free(enum_values);
    }

    for (values.items) |value| {
        enum_values[initialized] = try stringifyJsonValue(alloc, value);
        initialized += 1;
    }
    return enum_values;
}

fn parsePropertyVariants(alloc: std.mem.Allocator, context: SchemaContext, variants: std.json.Array) ![]DocumentProperty {
    const parsed = try alloc.alloc(DocumentProperty, variants.items.len);
    var initialized: usize = 0;
    errdefer {
        for (parsed[0..initialized]) |*variant| variant.deinit(alloc);
        alloc.free(parsed);
    }

    for (variants.items) |variant_value| {
        const variant_object = switch (variant_value) {
            .object => |object| object,
            else => return error.InvalidSchemaUpdateRequest,
        };
        const variant = try parseAnonymousProperty(alloc, context, variant_object);
        defer alloc.destroy(variant);
        parsed[initialized] = variant.*;
        initialized += 1;
    }
    return parsed;
}

fn parseDynamicTemplates(alloc: std.mem.Allocator, value: std.json.Value) ![]DynamicTemplate {
    return switch (value) {
        .object => |object| blk: {
            const templates = try alloc.alloc(DynamicTemplate, object.count());
            var initialized: usize = 0;
            errdefer {
                for (templates[0..initialized]) |*template| template.deinit(alloc);
                alloc.free(templates);
            }

            var it = object.iterator();
            while (it.next()) |entry| {
                templates[initialized] = try parseDynamicTemplate(alloc, entry.key_ptr.*, entry.value_ptr.*);
                initialized += 1;
            }
            break :blk templates;
        },
        .array => |array| blk: {
            const templates = try alloc.alloc(DynamicTemplate, array.items.len);
            var initialized: usize = 0;
            errdefer {
                for (templates[0..initialized]) |*template| template.deinit(alloc);
                alloc.free(templates);
            }

            for (array.items) |item| {
                const name = if (item.object.get("name")) |name| switch (name) {
                    .string => |string| string,
                    else => "",
                } else "";
                templates[initialized] = try parseDynamicTemplate(alloc, name, item);
                initialized += 1;
            }
            break :blk templates;
        },
        else => unreachable,
    };
}

fn parseDynamicTemplate(alloc: std.mem.Allocator, default_name: []const u8, value: std.json.Value) !DynamicTemplate {
    const object = value.object;
    const mapping = object.get("mapping").?.object;
    var parsed = try parseFieldMappingSpec(alloc, default_name, mapping, false);
    errdefer parsed.deinit(alloc);
    parsed.match_pattern = if (object.get("match")) |match| switch (match) {
        .string => |pattern| try alloc.dupe(u8, pattern),
        else => null,
    } else null;
    parsed.unmatch_pattern = if (object.get("unmatch")) |unmatch| switch (unmatch) {
        .string => |pattern| try alloc.dupe(u8, pattern),
        else => null,
    } else null;
    parsed.path_match = if (object.get("path_match")) |path_match| switch (path_match) {
        .string => |pattern| try alloc.dupe(u8, pattern),
        else => null,
    } else null;
    parsed.path_unmatch = if (object.get("path_unmatch")) |path_unmatch| switch (path_unmatch) {
        .string => |pattern| try alloc.dupe(u8, pattern),
        else => null,
    } else null;
    parsed.match_mapping_type = if (object.get("match_mapping_type")) |match_mapping_type_value| switch (match_mapping_type_value) {
        .string => |name| try alloc.dupe(u8, name),
        .null => null,
        else => null,
    } else null;
    return parsed;
}

fn parseFieldMappingSpec(alloc: std.mem.Allocator, default_name: []const u8, mapping: std.json.ObjectMap, allow_fields: bool) anyerror!DynamicTemplate {
    const field_type = if (mapping.get("type")) |mapping_type|
        switch (mapping_type) {
            .string => |name| try alloc.dupe(u8, name),
            .null => null,
            else => null,
        }
    else
        null;
    errdefer if (field_type) |owned| alloc.free(owned);
    const analyzer = if (mapping.get("analyzer")) |analyzer_value|
        switch (analyzer_value) {
            .string => |name| try alloc.dupe(u8, name),
            .null => null,
            else => null,
        }
    else
        null;
    errdefer if (analyzer) |owned| alloc.free(owned);
    var fields: []DynamicTemplate = &.{};
    if (allow_fields) {
        fields = try parseFieldMappingSubfields(alloc, mapping);
    }
    errdefer freeFieldMappingSubfields(alloc, fields);
    return .{
        .name = try alloc.dupe(u8, default_name),
        .field_type = field_type,
        .analyzer = analyzer,
        .do_index = if (mapping.get("index")) |index| switch (index) {
            .bool => |enabled| enabled,
            else => null,
        } else null,
        .store = if (mapping.get("store")) |store| switch (store) {
            .bool => |enabled| enabled,
            else => null,
        } else null,
        .sortable = if (mapping.get("sortable")) |sortable| switch (sortable) {
            .bool => |enabled| enabled,
            else => null,
        } else null,
        .missing_null_policy = if (mapping.get("missing_null_policy")) |policy| switch (policy) {
            .string => |policy_value| try alloc.dupe(u8, policy_value),
            else => null,
        } else null,
        .include_in_all = if (mapping.get("include_in_all")) |include_in_all| switch (include_in_all) {
            .bool => |enabled| enabled,
            else => null,
        } else null,
        .fields = fields,
    };
}

fn parseFieldMappingSubfields(alloc: std.mem.Allocator, mapping: std.json.ObjectMap) anyerror![]DynamicTemplate {
    const fields_value = mapping.get("fields") orelse return &[_]DynamicTemplate{};
    const fields_object = fields_value.object;
    if (fields_object.count() == 0) return &[_]DynamicTemplate{};
    var fields = try alloc.alloc(DynamicTemplate, fields_object.count());
    var initialized: usize = 0;
    errdefer {
        for (fields[0..initialized]) |*field| field.deinit(alloc);
        alloc.free(fields);
    }
    var it = fields_object.iterator();
    while (it.next()) |entry| {
        fields[initialized] = try parseFieldMappingSpec(alloc, entry.key_ptr.*, entry.value_ptr.object, false);
        initialized += 1;
    }
    return fields;
}

fn freeFieldMappingSubfields(alloc: std.mem.Allocator, fields: []DynamicTemplate) void {
    for (fields) |*field| field.deinit(alloc);
    if (fields.len > 0) alloc.free(fields);
}

fn resolveDocumentSchema(
    schema: TableSchema,
    root: std.json.ObjectMap,
) !?DocumentSchema {
    if (schema.document_schemas.len == 0) return null;

    if (root.get("_type")) |type_value| {
        if (type_value == .null) return error.InvalidBatchRequest;
        const document_type = switch (type_value) {
            .string => |document_type| document_type,
            else => return error.InvalidBatchRequest,
        };
        return findDocumentSchema(schema.document_schemas, document_type) orelse return error.InvalidBatchRequest;
    }

    if (schema.default_type.len > 0) {
        if (findDocumentSchema(schema.document_schemas, schema.default_type)) |document_schema| return document_schema;
    }
    if (schema.document_schemas.len == 1) return schema.document_schemas[0];
    return error.InvalidBatchRequest;
}

fn findDocumentSchema(document_schemas: []const DocumentSchema, document_type: []const u8) ?DocumentSchema {
    for (document_schemas) |document_schema| {
        if (std.mem.eql(u8, document_schema.name, document_type)) return document_schema;
    }
    return null;
}

fn findDocumentProperty(properties: []const DocumentProperty, field_name: []const u8) ?DocumentProperty {
    for (properties) |property| {
        if (std.mem.eql(u8, property.name, field_name)) return property;
    }
    return null;
}

pub fn shouldIgnoreSchemaValidationField(field_name: []const u8) bool {
    return field_name.len > 0 and field_name[0] == '_';
}

pub fn pathContainsSchemaIgnoredField(path: []const u8) bool {
    var segments = std.mem.splitScalar(u8, path, '.');
    while (segments.next()) |segment| {
        if (shouldIgnoreSchemaValidationField(segment)) return true;
    }
    return false;
}

fn fieldMatchesDynamicTemplates(dynamic_templates: []const DynamicTemplate, path: []const u8, value: std.json.Value) bool {
    const field_name = fieldNameFromPath(path);
    for (dynamic_templates) |dynamic_template| {
        if (dynamicTemplateMatches(dynamic_template, path, field_name, value)) return true;
    }
    return false;
}

fn dynamicTemplateMatches(
    dynamic_template: DynamicTemplate,
    path: []const u8,
    field_name: []const u8,
    value: std.json.Value,
) bool {
    if (dynamic_template.match_pattern) |match_pattern| {
        if (!globMatch(match_pattern, field_name)) return false;
    }
    if (dynamic_template.unmatch_pattern) |unmatch_pattern| {
        if (globMatch(unmatch_pattern, field_name)) return false;
    }
    if (dynamic_template.path_match) |path_match| {
        if (!globMatch(path_match, path)) return false;
    }
    if (dynamic_template.path_unmatch) |path_unmatch| {
        if (globMatch(path_unmatch, path)) return false;
    }
    if (dynamic_template.match_mapping_type) |match_mapping_type| {
        const inferred = inferDynamicTemplateMatchType(value) orelse return false;
        if (!std.mem.eql(u8, match_mapping_type, inferred)) return false;
    }
    return true;
}

fn inferDynamicTemplateMatchType(value: std.json.Value) ?[]const u8 {
    return switch (value) {
        .string => |text| if (storage_schema.parseRfc3339ToSignedNs(text) != null or isValidDate(text)) "date" else "string",
        .integer, .float, .number_string => "number",
        .bool => "boolean",
        .object => "object",
        else => null,
    };
}

fn fieldNameFromPath(path: []const u8) []const u8 {
    const last_dot = std.mem.lastIndexOfScalar(u8, path, '.') orelse return path;
    return path[last_dot + 1 ..];
}

fn validateDocumentFieldValueWithContext(
    context: *RuntimeValidationContext,
    property: DocumentProperty,
    value: *const std.json.Value,
    enforce_types: bool,
) !void {
    const defer_root_members = context.defer_next_root_members;
    context.defer_next_root_members = false;
    const require_physical_encoding = context.require_physical_encoding;
    const physical_numeric_kind = context.physical_numeric_kind;
    const numeric_domain_value = context.numeric_domain_value;
    const numeric_parsed = context.numeric_parsed;
    if (property.sql_type == .numeric and !propertyIsSqlArray(property)) {
        if (context.numeric_domain_value != value) context.numeric_parsed = null;
        context.numeric_domain_value = value;
    }
    if (require_physical_encoding) {
        if (documentPropertyUsesJsonEncoding(property) or propertyIsSqlArray(property)) {
            context.require_physical_encoding = false;
            context.physical_numeric_kind = null;
        } else if (context.physical_numeric_kind == null) {
            context.physical_numeric_kind = relationalNumericKind(property);
        }
    }
    defer {
        context.require_physical_encoding = require_physical_encoding;
        context.physical_numeric_kind = physical_numeric_kind;
        context.numeric_domain_value = numeric_domain_value;
        context.numeric_parsed = numeric_parsed;
    }

    const composed_enforce_types = false;

    if (property.root_ref) {
        const root_property = context.root_property orelse return error.InvalidBatchRequest;
        if (try context.rootRefGuard(value)) |*guard| {
            defer guard.release();
            try validateDocumentFieldValueWithContext(context, root_property.*, value, enforce_types);
        }
    }

    if (value.* == .null) {
        for (context.json_null_values) |literal| if (literal == value) {
            // Only SQL nullability is bypassed. JSON Schema enum/const and
            // composition still constrain a literal JSON-null datum.
            if (!documentPropertyAllowsNullInternal(property, true)) return error.InvalidBatchRequest;
            return;
        };
        return validateNullValueWithContext(context, property, value, enforce_types);
    }

    const exact_numeric = context.numeric_domain_value == value;
    if (exact_numeric and context.numeric_parsed == null) {
        if (context.numeric_execution == null) {
            const size = @sizeOf(@import("numeric_constraints.zig").Execution);
            if (context.preparation_execution) |row| if (size > row.bytes.*) return row.limit();
            const execution = try context.alloc.create(@import("numeric_constraints.zig").Execution);
            if (context.preparation_execution) |row| {
                row.bytes.* -= size;
                execution.initShared(context.alloc, &row.numeric, row.bytes);
            } else execution.init(context.alloc);
            context.numeric_execution = execution;
        }
        context.numeric_parsed = context.numeric_execution.?.prepareJson(value.*) catch |err| return switch (err) {
            error.SqlProgramLimitExceeded => error.RelationalExpressionBudgetExceeded,
            else => err,
        };
    }

    if ((property.antfly_index orelse true)) {
        if (property.antfly_field) |mapping| try validateMappedFieldValue(mapping, value.*);
    }

    if (property.sql_type == .jsonb and !propertyIsSqlArray(property)) {
        const json_order = @import("../sql/json_order.zig");
        var budget = json_order.Budget{ .remaining = 8 * 1024 * 1024 };
        json_order.validateTextDomain(value.*, &budget, 0) catch return error.InvalidBatchRequest;
    }

    if (property.all_of.len > 0) {
        for (property.all_of) |variant| try validateDocumentFieldValueWithContext(context, variant, value, composed_enforce_types);
    }

    if (property.any_of.len > 0) {
        var matched = false;
        for (property.any_of) |variant| {
            if (!try schemaMatchesValue(context, variant, value, composed_enforce_types)) continue;
            matched = true;
            break;
        }
        if (!matched) return error.InvalidBatchRequest;
    }

    if (property.one_of.len > 0) {
        var matches: usize = 0;
        for (property.one_of) |variant| {
            if (!try schemaMatchesValue(context, variant, value, composed_enforce_types)) continue;
            matches += 1;
        }
        if (matches != 1) return error.InvalidBatchRequest;
    }

    if (property.not_schema) |not_schema| {
        if (try schemaMatchesValue(context, not_schema.*, value, composed_enforce_types)) return error.InvalidBatchRequest;
    }

    if (property.if_schema) |if_schema| {
        const matched = try schemaMatchesValue(context, if_schema.*, value, composed_enforce_types);
        if (matched) {
            if (property.then_schema) |then_schema| try validateDocumentFieldValueWithContext(context, then_schema.*, value, composed_enforce_types);
        } else {
            if (property.else_schema) |else_schema| try validateDocumentFieldValueWithContext(context, else_schema.*, value, composed_enforce_types);
        }
    }

    if (exact_numeric) {
        if (property.numeric_constraints) |plan| context.numeric_execution.?.validate(plan, context.numeric_parsed.?) catch |err| return switch (err) {
            error.SqlProgramLimitExceeded => error.RelationalExpressionBudgetExceeded,
            else => err,
        };
    }

    if (!exact_numeric) if (property.const_value) |const_value| {
        const rendered = try stringifyJsonValue(context.alloc, value.*);
        defer context.alloc.free(rendered);
        if (!std.mem.eql(u8, const_value, rendered) and !try jsonLiteralEqualsValue(context.alloc, const_value, value.*)) {
            return error.InvalidBatchRequest;
        }
    };

    if (!exact_numeric and property.enum_values.len > 0) {
        const rendered = try stringifyJsonValue(context.alloc, value.*);
        defer context.alloc.free(rendered);

        var matched = false;
        for (property.enum_values) |enum_value| {
            if (std.mem.eql(u8, enum_value, rendered)) {
                matched = true;
                break;
            }
        }
        if (!matched) {
            for (property.enum_values) |enum_value| {
                if (try jsonLiteralEqualsValue(context.alloc, enum_value, value.*)) {
                    matched = true;
                    break;
                }
            }
        }
        if (!matched) return error.InvalidBatchRequest;
    }

    if (!exact_numeric) if (property.pattern) |pattern| {
        if (value.* == .string and !try context.matchPattern(pattern, value.string)) return error.InvalidBatchRequest;
    };

    if (!exact_numeric) if (property.format) |format| {
        if (value.* == .string) try validateStringFormat(format, value.string);
    };

    if (!exact_numeric and (property.min_length != null or property.max_length != null) and value.* == .string) {
        const codepoints = std.unicode.utf8CountCodepoints(value.string) catch return error.InvalidBatchRequest;
        if (property.min_length) |min_length| {
            if (codepoints < min_length) return error.InvalidBatchRequest;
        }
        if (property.max_length) |max_length| {
            if (codepoints > max_length) return error.InvalidBatchRequest;
        }
    }

    if ((property.min_items != null or property.max_items != null) and value.* == .array) {
        if (property.min_items) |min_items| {
            if (value.array.items.len < min_items) return error.InvalidBatchRequest;
        }
        if (property.max_items) |max_items| {
            if (value.array.items.len > max_items) return error.InvalidBatchRequest;
        }
    }

    if (property.prefix_items.len > 0 and value.* == .array) {
        const array = value.array;
        const prefix_len = @min(property.prefix_items.len, array.items.len);
        for (property.prefix_items[0..prefix_len], array.items[0..prefix_len]) |prefix_item, item_value| {
            try validateDocumentFieldValueWithContext(context, prefix_item, &item_value, enforce_types);
        }
        if (property.additional_items_allowed != null and property.item == null) {
            if (!(property.additional_items_allowed orelse true) and array.items.len > prefix_len) {
                return error.InvalidBatchRequest;
            }
        }
    }

    if (property.unique_items and value.* == .array) {
        const array = value.array;
        for (array.items, 0..) |item, i| {
            for (array.items[i + 1 ..]) |other| {
                if (jsonValueEqual(item, other)) return error.InvalidBatchRequest;
            }
        }
    }

    if ((property.contains_schema != null or property.min_contains != null or property.max_contains != null) and value.* == .array) {
        const array = value.array;
        const contains_schema = property.contains_schema orelse return error.InvalidBatchRequest;
        var match_count: u64 = 0;
        for (array.items) |item_value| {
            if (!try schemaMatchesValue(context, contains_schema.*, &item_value, enforce_types)) continue;
            match_count += 1;
        }
        const min_contains = property.min_contains orelse 1;
        if (match_count < min_contains) return error.InvalidBatchRequest;
        if (property.max_contains) |max_contains| {
            if (match_count > max_contains) return error.InvalidBatchRequest;
        }
    }

    if ((property.unevaluated_items_allowed != null or property.unevaluated_items_schema != null) and value.* == .array) {
        const array = value.array;
        var evaluated_indices = std.AutoHashMapUnmanaged(usize, void).empty;
        defer evaluated_indices.deinit(context.alloc);
        try collectEvaluatedArrayIndices(context, property, value, enforce_types, &evaluated_indices, false);
        for (array.items, 0..) |item_value, index| {
            if (evaluated_indices.contains(index)) continue;
            if (property.unevaluated_items_schema) |unevaluated_items_schema| {
                try validateDocumentFieldValueWithContext(context, unevaluated_items_schema.*, &item_value, enforce_types);
                continue;
            }
            if (property.unevaluated_items_allowed) |allowed| {
                if (!allowed) return error.InvalidBatchRequest;
            }
        }
    }

    if ((property.properties.len > 0 or
        property.pattern_properties.len > 0 or
        property.required_fields.len > 0 or
        property.additional_properties_allowed != null or
        property.additional_properties_schema != null or
        property.unevaluated_properties_allowed != null or
        property.unevaluated_properties_schema != null or
        property.property_names != null or
        property.dependent_required.len > 0 or
        property.dependent_schemas.len > 0 or
        property.min_properties != null or
        property.max_properties != null) and value.* == .object)
    {
        const object = value.object;
        try validateObjectCardinality(context, object, property.properties, property.min_properties, property.max_properties);
        try validateRequiredFieldsPresent(object, property.required_fields);
        if (property.property_names) |property_names| try validatePropertyNames(context, object, property.properties, property_names.*, enforce_types);
        try validateDependentRequired(object, property.dependent_required);
        try validateDependentSchemas(context, object, property.dependent_schemas, composed_enforce_types);
        var composition_evaluated_fields = std.StringHashMapUnmanaged(void).empty;
        defer composition_evaluated_fields.deinit(context.alloc);
        if (hasComposedObjectCoverage(property))
            try collectComposedObjectFieldCoverage(context, property, object, enforce_types, &composition_evaluated_fields, false);
        var it = object.iterator();
        while (it.next()) |entry| {
            if (context.findProperty(property.properties, entry.key_ptr.*)) |child_property| {
                if (!defer_root_members)
                    try validateDocumentFieldValueWithContext(context, child_property, entry.value_ptr, enforce_types);
                continue;
            }
            if (shouldIgnoreSchemaValidationField(entry.key_ptr.*)) continue;
            if (try validatePatternProperties(context, entry.key_ptr.*, entry.value_ptr, property.pattern_properties, enforce_types)) continue;
            if (property.additional_properties_schema) |additional_properties_schema| {
                try validateDocumentFieldValueWithContext(context, additional_properties_schema.*, entry.value_ptr, enforce_types);
                continue;
            }
            if (property.additional_properties_allowed) |allowed| {
                if (!allowed) return error.InvalidBatchRequest;
                continue;
            }
            if (composition_evaluated_fields.contains(entry.key_ptr.*)) continue;
            if (property.unevaluated_properties_schema) |unevaluated_properties_schema| {
                try validateDocumentFieldValueWithContext(context, unevaluated_properties_schema.*, entry.value_ptr, enforce_types);
                continue;
            }
            if (property.unevaluated_properties_allowed) |allowed| {
                if (!allowed) return error.InvalidBatchRequest;
                continue;
            }
            if (enforce_types) return error.InvalidBatchRequest;
        }
    }

    if (property.item) |item| {
        if (value.* == .array) {
            const array = value.array;
            if (property.min_items) |min_items| {
                if (array.items.len < min_items) return error.InvalidBatchRequest;
            }
            if (property.max_items) |max_items| {
                if (array.items.len > max_items) return error.InvalidBatchRequest;
            }
            const start_index = @min(property.prefix_items.len, array.items.len);
            for (array.items[start_index..]) |item_value| try validateDocumentFieldValueWithContext(context, item.*, &item_value, enforce_types);
        }
    }

    if (!exact_numeric) try validateNumericKeywordsWithContext(context, property, value.*);

    const field_type = property.field_type orelse return;
    if (std.meta.stringToEnum(@import("../sql/range/value.zig").Kind, field_type)) |kind| {
        if (value.* != .string) return error.InvalidBatchRequest;
        var scratch = std.heap.ArenaAllocator.init(context.alloc);
        defer scratch.deinit();
        var range_context: @import("../sql/range/value.zig").Context = .{ .alloc = scratch.allocator() };
        _ = try @import("../sql/range/value.zig").parseLeaky(&range_context, kind, value.string);
        return;
    }

    if (exact_numeric) {
        if (std.mem.eql(u8, field_type, "number") or std.mem.eql(u8, field_type, "numeric") or std.mem.eql(u8, field_type, "integer")) {
            if (property.integer_only or std.mem.eql(u8, field_type, "integer")) {
                const parsed = context.numeric_parsed.?;
                if (parsed.kind != .finite or (!parsed.isZero() and parsed.weight < @as(i32, @intCast(parsed.digits.len)) - 1)) return error.InvalidBatchRequest;
            }
            return;
        }
        return error.InvalidBatchRequest;
    }

    if (property.enum_view != null) {
        if (value.* != .string) return error.InvalidBatchRequest;
        const view = property.enum_view orelse return error.InvalidBatchRequest;
        if (value.string.len > @import("../system_catalog/named_types.zig").max_label_bytes) return error.InvalidBatchRequest;
        if (context.preparation_execution) |execution| {
            var count = view.record.definition.labels.len;
            var branches: usize = 1;
            while (count != 0) : (count >>= 1) branches += 1;
            try execution.charge(branches * (1 + value.string.len));
        }
        _ = view.input(value.string) catch return error.InvalidBatchRequest;
        return;
    }

    if (propertyIsSqlArray(property)) {
        if (!context.validated_sql_arrays) {
            const kind = property.sql_type orelse return error.InvalidBatchRequest;
            var envelope = value.*;
            _ = @import("../sql/array/wire.zig").normalize(@import("../common/sql_builtin_type.zig").Type.fromWire(kind), &envelope, true, .{}) catch return error.InvalidBatchRequest;
        }
        return;
    }

    if (std.mem.eql(u8, field_type, "text") or
        std.mem.eql(u8, field_type, "keyword") or
        std.mem.eql(u8, field_type, "link") or
        std.mem.eql(u8, field_type, "blob") or
        std.mem.eql(u8, field_type, "html") or
        std.mem.eql(u8, field_type, "search_as_you_type") or
        std.mem.eql(u8, field_type, "string"))
    {
        if (value.* != .string) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, field_type, "numeric") or
        std.mem.eql(u8, field_type, "number") or
        std.mem.eql(u8, field_type, "integer"))
    {
        const integer_property = property.integer_only or std.mem.eql(u8, field_type, "integer");
        if (context.require_physical_encoding and context.physical_numeric_kind == .integer) {
            _ = documentIntegerToI64(value.*) orelse return error.InvalidBatchRequest;
            return;
        }
        const numeric_value = if (context.require_physical_encoding)
            documentNumberToF64(value.*) orelse return error.InvalidBatchRequest
        else
            parseJsonNumber(value.*) catch return error.InvalidBatchRequest;
        if (integer_property) {
            if (!isIntegralJsonNumber(value.*, numeric_value)) return error.InvalidBatchRequest;
        }
        return;
    }
    if (std.mem.eql(u8, field_type, "boolean")) {
        if (value.* != .bool) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, field_type, "null")) return error.InvalidBatchRequest;
    if (std.mem.eql(u8, field_type, "datetime")) {
        if (context.require_physical_encoding) {
            if (documentDateTimeToNs(value.*) == null) return error.InvalidBatchRequest;
            return;
        }
        switch (value.*) {
            .string, .integer, .number_string => return,
            else => return error.InvalidBatchRequest,
        }
    }
    if (std.mem.eql(u8, field_type, "geopoint")) {
        if (!context.require_physical_encoding) return;
        if (value.* != .object or value.object.count() != 2) return error.InvalidBatchRequest;
        const lat = documentNumberToF64(value.object.get("lat") orelse return error.InvalidBatchRequest) orelse return error.InvalidBatchRequest;
        const lon = documentNumberToF64(value.object.get("lon") orelse return error.InvalidBatchRequest) orelse return error.InvalidBatchRequest;
        if (!geo_mod.latitudeIsValid(lat) or !geo_mod.longitudeIsValid(lon)) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, field_type, "geoshape")) {
        if (!context.require_physical_encoding) return;
        if (value.* != .string) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, field_type, "object")) {
        if (value.* != .object) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, field_type, "array")) {
        const array = switch (value.*) {
            .array => |array| array,
            else => return error.InvalidBatchRequest,
        };
        if (property.min_items) |min_items| {
            if (array.items.len < min_items) return error.InvalidBatchRequest;
        }
        if (property.max_items) |max_items| {
            if (array.items.len > max_items) return error.InvalidBatchRequest;
        }
        return;
    }
}

fn validateNumericKeywordsWithContext(
    context: *const RuntimeValidationContext,
    property: DocumentProperty,
    value: std.json.Value,
) !void {
    if (property.minimum == null and
        property.maximum == null and
        property.exclusive_minimum == null and
        property.exclusive_maximum == null and
        property.multiple_of == null)
    {
        return;
    }

    switch (value) {
        .integer, .float, .number_string => {},
        else => return,
    }

    if (context.require_physical_encoding and context.physical_numeric_kind == .integer) {
        const integer_value = documentIntegerToI64(value) orelse return error.InvalidBatchRequest;
        if (property.minimum != null and
            integer_value < (property.minimum_i64 orelse return error.InvalidBatchRequest))
        {
            return error.InvalidBatchRequest;
        }
        if (property.maximum != null and
            integer_value > (property.maximum_i64 orelse return error.InvalidBatchRequest))
        {
            return error.InvalidBatchRequest;
        }
        if (property.exclusive_minimum != null and
            integer_value <= (property.exclusive_minimum_i64 orelse return error.InvalidBatchRequest))
        {
            return error.InvalidBatchRequest;
        }
        if (property.exclusive_maximum != null and
            integer_value >= (property.exclusive_maximum_i64 orelse return error.InvalidBatchRequest))
        {
            return error.InvalidBatchRequest;
        }
        if (property.multiple_of != null and
            @rem(integer_value, property.multiple_of_i64 orelse return error.InvalidBatchRequest) != 0)
        {
            return error.InvalidBatchRequest;
        }
        return;
    }

    const numeric_value = if (context.require_physical_encoding)
        documentNumberToF64(value) orelse return error.InvalidBatchRequest
    else
        parseJsonNumber(value) catch return error.InvalidBatchRequest;
    if (property.minimum) |minimum| {
        if (numeric_value < minimum) return error.InvalidBatchRequest;
    }
    if (property.maximum) |maximum| {
        if (numeric_value > maximum) return error.InvalidBatchRequest;
    }
    if (property.exclusive_minimum) |exclusive_minimum| {
        if (numeric_value <= exclusive_minimum) return error.InvalidBatchRequest;
    }
    if (property.exclusive_maximum) |exclusive_maximum| {
        if (numeric_value >= exclusive_maximum) return error.InvalidBatchRequest;
    }
    if (property.multiple_of) |multiple_of| {
        const matches = if (context.require_physical_encoding)
            exactF64MultipleOf(numeric_value, multiple_of)
        else
            isMultipleOf(numeric_value, multiple_of);
        if (!matches) return error.InvalidBatchRequest;
    }
}

/// Parse every document representation accepted for a datetime field into its
/// canonical epoch-nanosecond value. Validation and relational projection both
/// call this function so accepted writes are always physically encodable.
pub fn documentDateTimeToNs(value: std.json.Value) ?u64 {
    return switch (value) {
        .integer => |number| if (number >= 0) @intCast(number) else null,
        .number_string => |text| std.fmt.parseInt(u64, std.mem.trim(u8, text, " \t\r\n"), 10) catch null,
        .string => |text| blk: {
            const trimmed = std.mem.trim(u8, text, " \t\r\n");
            break :blk std.fmt.parseInt(u64, trimmed, 10) catch storage_schema.parseDateTimeToNs(trimmed);
        },
        else => null,
    };
}

/// Convert every JSON number that satisfies the JSON Schema `integer` type and
/// is physically representable by the relational i64 column encoding. Keeping
/// this shared between validation and projection prevents valid writes from
/// failing later when the row is materialized.
pub fn documentIntegerToI64(value: std.json.Value) ?i64 {
    // A std.json.Value.float has already discarded the original decimal
    // lexeme, so even an integral-looking f64 may be a rounded non-integer or a
    // different integer above 2^53. Relational callers parse with
    // parse_numbers=false and arrive here as number_string instead.
    return exactI64JsonNumber(value);
}

/// Convert every JSON number accepted by a relational floating-point column
/// into its finite f64 representation. Validation and projection share this
/// boundary so a validated write is always encodable by the row codec.
pub fn documentNumberToF64(value: std.json.Value) ?f64 {
    return switch (value) {
        .integer => |integer| blk: {
            var integer_buf: [32]u8 = undefined;
            const text = std.fmt.bufPrint(&integer_buf, "{d}", .{integer}) catch break :blk null;
            break :blk losslessJsonNumberTextToF64(text);
        },
        // A Value.float has already chosen binary64 semantics, so there is no
        // original decimal token left to compare.
        .float => |float| if (std.math.isFinite(float)) float else null,
        .number_string => |text| losslessJsonNumberTextToF64(text),
        else => null,
    };
}

fn losslessJsonNumberTextToF64(text: []const u8) ?f64 {
    const number = std.fmt.parseFloat(f64, text) catch return null;
    if (!std.math.isFinite(number)) return null;

    // Raw relational writes retain JSON number tokens as number_string. Make
    // sure the shortest JSON spelling of the physical f64 still denotes the
    // same mathematical number; otherwise authoritative-column reads would
    // silently return a different value (including non-zero underflow to 0).
    var physical_buf: [128]u8 = undefined;
    const physical_text = std.fmt.bufPrint(&physical_buf, "{d}", .{number}) catch return null;
    return if (normalizedJsonDecimalsEqual(text, physical_text)) number else null;
}

pub fn documentPropertyAllowsNull(property: DocumentProperty) bool {
    return documentPropertyAllowsNullInternal(property, false);
}

fn documentPropertyAllowsNullInternal(property: DocumentProperty, json_literal_null: bool) bool {
    // JSON Schema keywords at the same schema location are conjunctive. Work
    // out whether the literal null satisfies each applicable keyword instead
    // of returning as soon as one composition happens to admit it.
    if (property.field_type) |field_type| {
        if (!property.allows_null and !std.mem.eql(u8, field_type, "null") and
            !(json_literal_null and std.mem.eql(u8, field_type, "json"))) return false;
    }

    for (property.all_of) |variant| {
        if (!documentPropertyAllowsNullInternal(variant, json_literal_null)) return false;
    }

    if (property.any_of.len > 0) {
        var matches = false;
        for (property.any_of) |variant| {
            if (documentPropertyAllowsNullInternal(variant, json_literal_null)) {
                matches = true;
                break;
            }
        }
        if (!matches) return false;
    }

    if (property.one_of.len > 0) {
        var matches: usize = 0;
        for (property.one_of) |variant| {
            if (documentPropertyAllowsNullInternal(variant, json_literal_null)) matches += 1;
        }
        if (matches != 1) return false;
    }

    if (property.not_schema) |not_schema| {
        if (documentPropertyAllowsNullInternal(not_schema.*, json_literal_null)) return false;
    }

    if (property.if_schema) |if_schema| {
        if (documentPropertyAllowsNullInternal(if_schema.*, json_literal_null)) {
            if (property.then_schema) |then_schema| {
                if (!documentPropertyAllowsNullInternal(then_schema.*, json_literal_null)) return false;
            }
        } else if (property.else_schema) |else_schema| {
            if (!documentPropertyAllowsNullInternal(else_schema.*, json_literal_null)) return false;
        }
    }

    if (property.const_value) |const_value| {
        if (!std.mem.eql(u8, const_value, "null")) return false;
    }

    if (property.enum_values.len > 0) {
        var matches = false;
        for (property.enum_values) |enum_value| {
            if (std.mem.eql(u8, enum_value, "null")) {
                matches = true;
                break;
            }
        }
        if (!matches) return false;
    }

    // With no explicit type, null is admitted unless another keyword above
    // excludes it, matching an unconstrained JSON Schema.
    return true;
}

fn propertyIsSqlArray(property: DocumentProperty) bool {
    return if (property.field_type) |kind| std.mem.eql(u8, kind, "sql_array") else false;
}

/// Whether relational storage represents this property as one lossless JSON
/// byte column rather than encoding its descendants as physical scalar cells.
pub fn documentPropertyUsesJsonEncoding(property: DocumentProperty) bool {
    if (property.field_type) |field_type| {
        return std.mem.eql(u8, field_type, "json") or
            std.mem.eql(u8, field_type, "object") or
            std.mem.eql(u8, field_type, "array");
    }
    return property.properties.len > 0 or
        property.item != null or
        (property.additional_properties_allowed orelse false) or
        property.additional_properties_schema != null or
        property.pattern_properties.len > 0 or
        property.dynamic_infer_types;
}

fn validateMappedFieldValue(mapping: DynamicTemplate, value: std.json.Value) !void {
    const field_type = storage_schema.parseAntflyType(mapping.field_type orelse "text") orelse return error.InvalidBatchRequest;
    if (value == .array and field_type != .embedding) {
        for (value.array.items) |item| {
            if (!storage_schema.fieldTypeAcceptsRuntimeValue(field_type, item)) return error.InvalidBatchRequest;
        }
    } else if (!storage_schema.fieldTypeAcceptsRuntimeValue(field_type, value)) {
        return error.InvalidBatchRequest;
    }
    for (mapping.fields) |subfield| try validateMappedFieldValue(subfield, value);
}

fn validateNullValueWithContext(
    context: *RuntimeValidationContext,
    property: DocumentProperty,
    value: *const std.json.Value,
    enforce_types: bool,
) !void {
    _ = context;
    _ = value;
    _ = enforce_types;
    if (!documentPropertyAllowsNull(property)) return error.InvalidBatchRequest;
}

fn validateTtlFieldValue(value: std.json.Value) !void {
    if (value == .null) return;
    _ = try parseTtlTimestampNs(value);
}

fn validateRequiredFieldsPresent(object: std.json.ObjectMap, required_fields: []const []const u8) !void {
    for (required_fields) |field_name| {
        if (!object.contains(field_name)) return error.InvalidBatchRequest;
    }
}

fn validateObjectCardinality(
    context: *const RuntimeValidationContext,
    object: std.json.ObjectMap,
    properties: []const DocumentProperty,
    min_properties: ?u64,
    max_properties: ?u64,
) !void {
    if (min_properties == null and max_properties == null) return;

    var count: u64 = 0;
    var it = object.iterator();
    while (it.next()) |entry| {
        if (shouldIgnoreSchemaValidationField(entry.key_ptr.*) and context.findProperty(properties, entry.key_ptr.*) == null) continue;
        count += 1;
    }

    if (min_properties) |min_value| {
        if (count < min_value) return error.InvalidBatchRequest;
    }
    if (max_properties) |max_value| {
        if (count > max_value) return error.InvalidBatchRequest;
    }
}

fn makeRootDocumentProperty(document_schema: DocumentSchema) DocumentProperty {
    return .{
        .name = "",
        .field_type = "object",
        .min_properties = document_schema.min_properties,
        .max_properties = document_schema.max_properties,
        .required_fields = document_schema.required_fields,
        .properties = document_schema.properties,
        .pattern_properties = document_schema.pattern_properties,
        .additional_properties_allowed = document_schema.additional_properties_allowed,
        .additional_properties_schema = document_schema.additional_properties_schema,
        .dynamic_infer_types = document_schema.dynamic_infer_types,
        .unevaluated_properties_allowed = document_schema.unevaluated_properties_allowed,
        .unevaluated_properties_schema = document_schema.unevaluated_properties_schema,
        .property_names = document_schema.property_names,
        .dependent_required = document_schema.dependent_required,
        .dependent_schemas = document_schema.dependent_schemas,
        .any_of = document_schema.any_of,
        .one_of = document_schema.one_of,
        .all_of = document_schema.all_of,
        .not_schema = document_schema.not_schema,
        .if_schema = document_schema.if_schema,
        .then_schema = document_schema.then_schema,
        .else_schema = document_schema.else_schema,
    };
}

fn validatePropertyNames(
    context: *RuntimeValidationContext,
    object: std.json.ObjectMap,
    properties: []const DocumentProperty,
    property_names: DocumentProperty,
    enforce_types: bool,
) anyerror!void {
    var it = object.iterator();
    while (it.next()) |entry| {
        if (shouldIgnoreSchemaValidationField(entry.key_ptr.*) and context.findProperty(properties, entry.key_ptr.*) == null) continue;
        const key_value: std.json.Value = .{ .string = entry.key_ptr.* };
        try validateDocumentFieldValueWithContext(context, property_names, &key_value, enforce_types);
    }
}

fn validatePatternProperties(
    context: *RuntimeValidationContext,
    field_name: []const u8,
    value: *const std.json.Value,
    pattern_properties: []const PatternProperty,
    enforce_types: bool,
) anyerror!bool {
    var matched = false;
    for (pattern_properties) |pattern_property| {
        if (!try context.matchPattern(pattern_property.pattern, field_name)) continue;
        try validateDocumentFieldValueWithContext(context, pattern_property.property.*, value, enforce_types);
        matched = true;
    }
    return matched;
}

fn validateDependentRequired(object: std.json.ObjectMap, dependent_required: []const DependentRequired) !void {
    for (dependent_required) |dependency| {
        if (!object.contains(dependency.name)) continue;
        try validateRequiredFieldsPresent(object, dependency.required_fields);
    }
}

fn validateDependentSchemas(
    context: *RuntimeValidationContext,
    object: std.json.ObjectMap,
    dependent_schemas: []const DependentSchema,
    enforce_types: bool,
) anyerror!void {
    for (dependent_schemas) |dependency| {
        if (!object.contains(dependency.name)) continue;
        const object_value: std.json.Value = .{ .object = object };
        try validateDocumentFieldValueWithContext(context, dependency.schema.*, &object_value, enforce_types);
    }
}

fn schemaMatchesValue(
    context: *RuntimeValidationContext,
    property: DocumentProperty,
    value: *const std.json.Value,
    enforce_types: bool,
) anyerror!bool {
    _ = enforce_types;
    validateDocumentFieldValueWithContext(context, property, value, false) catch |err| switch (err) {
        error.InvalidBatchRequest => return false,
        else => return err,
    };
    return true;
}

fn markAllObjectFieldsEvaluated(
    alloc: std.mem.Allocator,
    object: std.json.ObjectMap,
    evaluated_fields: *std.StringHashMapUnmanaged(void),
) anyerror!void {
    var it = object.iterator();
    while (it.next()) |entry| {
        if (shouldIgnoreSchemaValidationField(entry.key_ptr.*)) continue;
        try evaluated_fields.put(alloc, entry.key_ptr.*, {});
    }
}

fn markDirectObjectFieldCoverage(
    context: *RuntimeValidationContext,
    property: DocumentProperty,
    object: std.json.ObjectMap,
    enforce_types: bool,
    evaluated_fields: *std.StringHashMapUnmanaged(void),
) anyerror!void {
    if (property.root_ref) {
        const root_property = context.root_property orelse return error.InvalidBatchRequest;
        const object_value: std.json.Value = .{ .object = object };
        if (try context.rootRefGuard(&object_value)) |*guard| {
            defer guard.release();
            try markDirectObjectFieldCoverage(context, root_property.*, object, enforce_types, evaluated_fields);
        }
        return;
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        if (context.findProperty(property.properties, entry.key_ptr.*) != null) {
            try evaluated_fields.put(context.alloc, entry.key_ptr.*, {});
            continue;
        }
        if (shouldIgnoreSchemaValidationField(entry.key_ptr.*)) continue;
        if (try validatePatternProperties(context, entry.key_ptr.*, entry.value_ptr, property.pattern_properties, enforce_types)) {
            try evaluated_fields.put(context.alloc, entry.key_ptr.*, {});
            continue;
        }
    }

    if (property.additional_properties_schema != null or (property.additional_properties_allowed orelse false)) {
        var remaining = std.StringHashMapUnmanaged(void).empty;
        defer remaining.deinit(context.alloc);
        var object_it = object.iterator();
        while (object_it.next()) |entry| {
            if (shouldIgnoreSchemaValidationField(entry.key_ptr.*)) continue;
            if (evaluated_fields.contains(entry.key_ptr.*)) continue;
            if (property.additional_properties_schema) |schema| {
                try validateDocumentFieldValueWithContext(context, schema.*, entry.value_ptr, enforce_types);
            }
            try remaining.put(context.alloc, entry.key_ptr.*, {});
        }
        var remaining_it = remaining.iterator();
        while (remaining_it.next()) |entry| {
            try evaluated_fields.put(context.alloc, entry.key_ptr.*, {});
        }
    }
}

fn hasComposedObjectCoverage(property: DocumentProperty) bool {
    return property.root_ref or property.all_of.len > 0 or property.any_of.len > 0 or
        property.one_of.len > 0 or property.if_schema != null or property.dependent_schemas.len > 0;
}

fn collectComposedObjectFieldCoverage(
    context: *RuntimeValidationContext,
    property: DocumentProperty,
    object: std.json.ObjectMap,
    enforce_types: bool,
    evaluated_fields: *std.StringHashMapUnmanaged(void),
    include_local_unevaluated: bool,
) anyerror!void {
    if (property.root_ref) {
        const root_property = context.root_property orelse return error.InvalidBatchRequest;
        const object_value: std.json.Value = .{ .object = object };
        if (try context.rootRefGuard(&object_value)) |*guard| {
            defer guard.release();
            try collectComposedObjectFieldCoverage(context, root_property.*, object, enforce_types, evaluated_fields, include_local_unevaluated);
        }
        return;
    }

    try markDirectObjectFieldCoverage(context, property, object, enforce_types, evaluated_fields);

    const object_value: std.json.Value = .{ .object = object };
    for (property.all_of) |variant| {
        if (!try schemaMatchesValue(context, variant, &object_value, enforce_types)) continue;
        try collectComposedObjectFieldCoverage(context, variant, object, enforce_types, evaluated_fields, true);
    }
    for (property.any_of) |variant| {
        if (!try schemaMatchesValue(context, variant, &object_value, enforce_types)) continue;
        try collectComposedObjectFieldCoverage(context, variant, object, enforce_types, evaluated_fields, true);
    }
    for (property.one_of) |variant| {
        if (!try schemaMatchesValue(context, variant, &object_value, enforce_types)) continue;
        try collectComposedObjectFieldCoverage(context, variant, object, enforce_types, evaluated_fields, true);
    }
    if (property.if_schema) |if_schema| {
        if (try schemaMatchesValue(context, if_schema.*, &object_value, enforce_types)) {
            try collectComposedObjectFieldCoverage(context, if_schema.*, object, enforce_types, evaluated_fields, true);
            if (property.then_schema) |then_schema| {
                if (try schemaMatchesValue(context, then_schema.*, &object_value, enforce_types)) {
                    try collectComposedObjectFieldCoverage(context, then_schema.*, object, enforce_types, evaluated_fields, true);
                }
            }
        } else if (property.else_schema) |else_schema| {
            if (try schemaMatchesValue(context, else_schema.*, &object_value, enforce_types)) {
                try collectComposedObjectFieldCoverage(context, else_schema.*, object, enforce_types, evaluated_fields, true);
            }
        }
    }
    for (property.dependent_schemas) |dependency| {
        if (!object.contains(dependency.name)) continue;
        if (!try schemaMatchesValue(context, dependency.schema.*, &object_value, enforce_types)) continue;
        try collectComposedObjectFieldCoverage(context, dependency.schema.*, object, enforce_types, evaluated_fields, true);
    }

    if (!include_local_unevaluated) return;

    if (property.unevaluated_properties_schema != null) {
        try markAllObjectFieldsEvaluated(context.alloc, object, evaluated_fields);
        return;
    }
    if (property.unevaluated_properties_allowed) |allowed| {
        if (allowed) try markAllObjectFieldsEvaluated(context.alloc, object, evaluated_fields);
    }
}

fn markDirectArrayIndicesEvaluated(
    alloc: std.mem.Allocator,
    property: DocumentProperty,
    array: std.json.Array,
    evaluated_indices: *std.AutoHashMapUnmanaged(usize, void),
) anyerror!void {
    const prefix_len = @min(property.prefix_items.len, array.items.len);
    for (0..prefix_len) |index| try evaluated_indices.put(alloc, index, {});
    if (property.item != null) {
        for (prefix_len..array.items.len) |index| try evaluated_indices.put(alloc, index, {});
    }
}

fn collectEvaluatedArrayIndices(
    context: *RuntimeValidationContext,
    property: DocumentProperty,
    value: *const std.json.Value,
    enforce_types: bool,
    evaluated_indices: *std.AutoHashMapUnmanaged(usize, void),
    include_local_unevaluated: bool,
) anyerror!void {
    if (property.root_ref) {
        const root_property = context.root_property orelse return error.InvalidBatchRequest;
        if (try context.rootRefGuard(value)) |*guard| {
            defer guard.release();
            try collectEvaluatedArrayIndices(context, root_property.*, value, enforce_types, evaluated_indices, include_local_unevaluated);
        }
        return;
    }

    const array = switch (value.*) {
        .array => |array| array,
        else => return error.InvalidBatchRequest,
    };

    try markDirectArrayIndicesEvaluated(context.alloc, property, array, evaluated_indices);

    if (property.contains_schema) |contains_schema| {
        for (array.items, 0..) |item_value, index| {
            if (!try schemaMatchesValue(context, contains_schema.*, &item_value, enforce_types)) continue;
            try evaluated_indices.put(context.alloc, index, {});
        }
    }

    for (property.all_of) |variant| {
        if (!try schemaMatchesValue(context, variant, value, enforce_types)) continue;
        try collectEvaluatedArrayIndices(context, variant, value, enforce_types, evaluated_indices, true);
    }
    for (property.any_of) |variant| {
        if (!try schemaMatchesValue(context, variant, value, enforce_types)) continue;
        try collectEvaluatedArrayIndices(context, variant, value, enforce_types, evaluated_indices, true);
    }
    for (property.one_of) |variant| {
        if (!try schemaMatchesValue(context, variant, value, enforce_types)) continue;
        try collectEvaluatedArrayIndices(context, variant, value, enforce_types, evaluated_indices, true);
    }
    if (property.if_schema) |if_schema| {
        if (try schemaMatchesValue(context, if_schema.*, value, enforce_types)) {
            try collectEvaluatedArrayIndices(context, if_schema.*, value, enforce_types, evaluated_indices, true);
            if (property.then_schema) |then_schema| {
                if (try schemaMatchesValue(context, then_schema.*, value, enforce_types)) {
                    try collectEvaluatedArrayIndices(context, then_schema.*, value, enforce_types, evaluated_indices, true);
                }
            }
        } else if (property.else_schema) |else_schema| {
            if (try schemaMatchesValue(context, else_schema.*, value, enforce_types)) {
                try collectEvaluatedArrayIndices(context, else_schema.*, value, enforce_types, evaluated_indices, true);
            }
        }
    }

    if (!include_local_unevaluated) return;

    if (property.unevaluated_items_schema != null) {
        for (0..array.items.len) |index| try evaluated_indices.put(context.alloc, index, {});
        return;
    }
    if (property.unevaluated_items_allowed) |allowed| {
        if (allowed) {
            for (0..array.items.len) |index| try evaluated_indices.put(context.alloc, index, {});
        }
    }
}

fn jsonLiteralEqualsValue(alloc: std.mem.Allocator, literal: []const u8, value: std.json.Value) !bool {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, literal, .{ .parse_numbers = false });
    defer parsed.deinit();
    return jsonValueEqual(parsed.value, value);
}

fn isJsonNumber(value: std.json.Value) bool {
    return switch (value) {
        .integer, .float, .number_string => true,
        else => false,
    };
}

fn jsonValueEqual(left: std.json.Value, right: std.json.Value) bool {
    if (isJsonNumber(left) and isJsonNumber(right)) return jsonNumberEqual(left, right);
    if (std.meta.activeTag(left) != std.meta.activeTag(right)) return false;

    return switch (left) {
        .null => true,
        .bool => |bool_value| bool_value == right.bool,
        .integer => |integer| integer == right.integer,
        .float => |float_value| float_value == right.float,
        .number_string => |number_string| std.mem.eql(u8, number_string, right.number_string),
        .string => |string_value| std.mem.eql(u8, string_value, right.string),
        .array => |array| blk: {
            if (array.items.len != right.array.items.len) break :blk false;
            for (array.items, right.array.items) |left_item, right_item| {
                if (!jsonValueEqual(left_item, right_item)) break :blk false;
            }
            break :blk true;
        },
        .object => |object| blk: {
            if (object.count() != right.object.count()) break :blk false;
            var it = object.iterator();
            while (it.next()) |entry| {
                const right_value = right.object.get(entry.key_ptr.*) orelse break :blk false;
                if (!jsonValueEqual(entry.value_ptr.*, right_value)) break :blk false;
            }
            break :blk true;
        },
    };
}

fn jsonNumberEqual(left: std.json.Value, right: std.json.Value) bool {
    if (left == .number_string and right == .number_string) {
        return normalizedJsonDecimalsEqual(left.number_string, right.number_string);
    }
    if (left == .number_string and right == .integer) return jsonNumberStringEqualsInteger(left.number_string, right.integer);
    if (left == .integer and right == .number_string) return jsonNumberStringEqualsInteger(right.number_string, left.integer);

    const left_number = parseJsonNumber(left) catch return false;
    const right_number = parseJsonNumber(right) catch return false;
    return left_number == right_number;
}

fn jsonNumberStringEqualsInteger(text: []const u8, integer: i64) bool {
    const exact = parseExactJsonInteger(text) orelse return false;
    if (integer < 0) {
        if (!exact.negative) return false;
        const magnitude: u64 = if (integer == std.math.minInt(i64))
            @as(u64, @intCast(std.math.maxInt(i64))) + 1
        else
            @intCast(-integer);
        return exact.magnitude == magnitude;
    }
    return !exact.negative and exact.magnitude == @as(u64, @intCast(integer));
}

const NormalizedJsonDecimal = struct {
    text: []const u8,
    negative: bool,
    first_significant: usize,
    significant_digits: usize,
    exponent: SignedJsonExponent,
    scale_adjustment: i128,
    zero: bool,
};

const SignedJsonExponent = struct {
    negative: bool = false,
    /// Canonical unsigned magnitude: no leading zeroes, or empty for zero.
    digits: []const u8 = "",
};

fn normalizedJsonDecimalsEqual(left_text: []const u8, right_text: []const u8) bool {
    const left = normalizeJsonDecimal(left_text) orelse return std.mem.eql(u8, left_text, right_text);
    const right = normalizeJsonDecimal(right_text) orelse return std.mem.eql(u8, left_text, right_text);
    if (left.zero or right.zero) return left.zero and right.zero;
    if (left.negative != right.negative or
        !normalizedJsonScalesEqual(left, right) or
        left.significant_digits != right.significant_digits) return false;

    var left_index = left.first_significant;
    var right_index = right.first_significant;
    var compared: usize = 0;
    while (compared < left.significant_digits) : (compared += 1) {
        while (left.text[left_index] == '.') left_index += 1;
        while (right.text[right_index] == '.') right_index += 1;
        if (left.text[left_index] != right.text[right_index]) return false;
        left_index += 1;
        right_index += 1;
    }
    return true;
}

fn normalizedJsonScalesEqual(left: NormalizedJsonDecimal, right: NormalizedJsonDecimal) bool {
    // exponent_left + adjustment_left == exponent_right + adjustment_right
    return signedJsonExponentDifferenceEquals(
        left.exponent,
        right.exponent,
        right.scale_adjustment - left.scale_adjustment,
    );
}

fn compareUnsignedDecimalDigits(left: []const u8, right: []const u8) std.math.Order {
    if (left.len < right.len) return .lt;
    if (left.len > right.len) return .gt;
    return std.mem.order(u8, left, right);
}

fn unsignedDecimalDifferenceEquals(larger: []const u8, smaller: []const u8, expected: u128) bool {
    var larger_index = larger.len;
    var smaller_index = smaller.len;
    var borrow: u8 = 0;
    var remaining = expected;
    while (larger_index > 0 or smaller_index > 0) {
        const larger_digit: u8 = if (larger_index > 0) blk: {
            larger_index -= 1;
            break :blk larger[larger_index] - '0';
        } else 0;
        const smaller_digit: u8 = if (smaller_index > 0) blk: {
            smaller_index -= 1;
            break :blk smaller[smaller_index] - '0';
        } else 0;
        var difference = @as(i16, larger_digit) - @as(i16, smaller_digit) - @as(i16, borrow);
        if (difference < 0) {
            difference += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        if (remaining % 10 != @as(u128, @intCast(difference))) return false;
        remaining /= 10;
    }
    return borrow == 0 and remaining == 0;
}

fn unsignedDecimalSumEquals(left: []const u8, right: []const u8, expected: u128) bool {
    var left_index = left.len;
    var right_index = right.len;
    var carry: u8 = 0;
    var remaining = expected;
    while (left_index > 0 or right_index > 0 or carry != 0) {
        const left_digit: u8 = if (left_index > 0) blk: {
            left_index -= 1;
            break :blk left[left_index] - '0';
        } else 0;
        const right_digit: u8 = if (right_index > 0) blk: {
            right_index -= 1;
            break :blk right[right_index] - '0';
        } else 0;
        const sum = left_digit + right_digit + carry;
        if (remaining % 10 != sum % 10) return false;
        remaining /= 10;
        carry = sum / 10;
    }
    return remaining == 0;
}

fn i128Magnitude(value: i128) u128 {
    if (value == std.math.minInt(i128)) return @as(u128, std.math.maxInt(i128)) + 1;
    return @intCast(if (value < 0) -value else value);
}

/// Compare an arbitrary-width signed decimal difference to a bounded delta
/// without allocating or parsing either exponent into a machine integer.
fn signedJsonExponentDifferenceEquals(left: SignedJsonExponent, right: SignedJsonExponent, expected: i128) bool {
    const expected_negative = expected < 0;
    const expected_magnitude = i128Magnitude(expected);
    if (left.negative != right.negative) {
        if (expected_magnitude == 0 or left.negative != expected_negative) return false;
        return unsignedDecimalSumEquals(left.digits, right.digits, expected_magnitude);
    }

    const order = compareUnsignedDecimalDigits(left.digits, right.digits);
    if (order == .eq) return expected_magnitude == 0;
    const actual_negative = if (left.negative) order == .gt else order == .lt;
    if (expected_magnitude == 0 or actual_negative != expected_negative) return false;
    return if (order == .gt)
        unsignedDecimalDifferenceEquals(left.digits, right.digits, expected_magnitude)
    else
        unsignedDecimalDifferenceEquals(right.digits, left.digits, expected_magnitude);
}

fn signedJsonExponentToI128(exponent: SignedJsonExponent) ?i128 {
    var magnitude: u128 = 0;
    for (exponent.digits) |byte| {
        magnitude = std.math.mul(u128, magnitude, 10) catch return null;
        magnitude = std.math.add(u128, magnitude, @as(u128, byte - '0')) catch return null;
    }
    if (!exponent.negative) return std.math.cast(i128, magnitude);

    const minimum_magnitude = @as(u128, std.math.maxInt(i128)) + 1;
    if (magnitude > minimum_magnitude) return null;
    if (magnitude == minimum_magnitude) return std.math.minInt(i128);
    return -@as(i128, @intCast(magnitude));
}

fn normalizedJsonScaleToI128(normalized: NormalizedJsonDecimal) ?i128 {
    const exponent = signedJsonExponentToI128(normalized.exponent) orelse return null;
    return std.math.add(i128, exponent, normalized.scale_adjustment) catch return null;
}

fn normalizedJsonScaleIsNonNegative(normalized: NormalizedJsonDecimal) bool {
    const scale = normalizedJsonScaleToI128(normalized) orelse return !normalized.exponent.negative;
    return scale >= 0;
}

fn normalizeJsonDecimal(text: []const u8) ?NormalizedJsonDecimal {
    if (text.len == 0) return null;
    var index: usize = 0;
    const negative = text[index] == '-';
    if (negative) index += 1;
    if (index == text.len) return null;

    const mantissa_start = index;
    var decimal_index: ?usize = null;
    var first_significant: ?usize = null;
    var last_significant: ?usize = null;
    var fractional_digits: usize = 0;
    while (index < text.len and text[index] != 'e' and text[index] != 'E') : (index += 1) {
        const byte = text[index];
        if (byte == '.') {
            if (decimal_index != null) return null;
            decimal_index = index;
            continue;
        }
        if (byte < '0' or byte > '9') return null;
        if (decimal_index != null) fractional_digits += 1;
        if (byte != '0') {
            if (first_significant == null) first_significant = index;
            last_significant = index;
        }
    }
    const mantissa_end = index;
    if (mantissa_end == mantissa_start or (mantissa_end == mantissa_start + 1 and decimal_index != null)) return null;

    var exponent = SignedJsonExponent{};
    if (index < text.len) {
        index += 1;
        var exponent_negative = false;
        if (index < text.len and (text[index] == '+' or text[index] == '-')) {
            exponent_negative = text[index] == '-';
            index += 1;
        }
        if (index == text.len) return null;
        const exponent_start = index;
        while (index < text.len) : (index += 1) {
            const byte = text[index];
            if (byte < '0' or byte > '9') return null;
        }
        var first_exponent_digit = exponent_start;
        while (first_exponent_digit < text.len and text[first_exponent_digit] == '0') first_exponent_digit += 1;
        if (first_exponent_digit < text.len) {
            exponent = .{
                .negative = exponent_negative,
                .digits = text[first_exponent_digit..],
            };
        }
    }

    const first = first_significant orelse return .{
        .text = text,
        .negative = false,
        .first_significant = mantissa_start,
        .significant_digits = 0,
        .exponent = .{},
        .scale_adjustment = 0,
        .zero = true,
    };
    const last = last_significant.?;
    var significant_digits = last - first + 1;
    if (decimal_index) |dot| {
        if (dot > first and dot < last) significant_digits -= 1;
    }

    var trailing_zeros: usize = 0;
    var reverse = mantissa_end;
    while (reverse > mantissa_start) {
        reverse -= 1;
        if (text[reverse] == '.') continue;
        if (text[reverse] != '0') break;
        trailing_zeros += 1;
    }
    const fractional_i128: i128 = @intCast(fractional_digits);
    const trailing_i128: i128 = @intCast(trailing_zeros);
    return .{
        .text = text,
        .negative = negative,
        .first_significant = first,
        .significant_digits = significant_digits,
        .exponent = exponent,
        .scale_adjustment = trailing_i128 - fractional_i128,
        .zero = false,
    };
}

test "relational schemas imply type enforcement and require a closed typed shape" {
    const alloc = std.testing.allocator;
    var schema = try parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"additionalProperties":false}}}}
    );
    defer schema.deinit(alloc);
    try std.testing.expect(schema.storage_mode == .relational);
    try std.testing.expect(schema.enforce_types);
    try std.testing.expectEqual(@as(usize, 1), schema.document_schemas.len);

    var typed_enum = try parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"status":{"type":"integer","enum":[1,2]}},"additionalProperties":false}}}}
    );
    defer typed_enum.deinit(alloc);

    var metadata_ttl = try parseSchema(alloc,
        \\{"storage_mode":"relational","ttl_duration_ns":1,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"_timestamp":{"type":"datetime"}},"additionalProperties":false}}}}
    );
    defer metadata_ttl.deinit(alloc);

    var declared_ttl = try parseSchema(alloc,
        \\{"storage_mode":"relational","ttl_duration_ns":1,"ttl_field":"expires_at","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"expires_at":{"type":"datetime"}},"additionalProperties":false}}}}
    );
    defer declared_ttl.deinit(alloc);

    var declared_custom_metadata_ttl = try parseSchema(alloc,
        \\{"storage_mode":"relational","ttl_duration_ns":1,"ttl_field":"_expires_at","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"_expires_at":{"type":"datetime"}},"additionalProperties":false}}}}
    );
    defer declared_custom_metadata_ttl.deinit(alloc);
}

test "relational schemas reject contracts the row codec cannot represent" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","enforce_types":false,"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}}}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational"}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"additionalProperties":true}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","dynamic_templates":[{"name":"all","match":"*","mapping":{"type":"keyword"}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}}}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","document_schemas":{"first":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}}}},"second":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}}}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"status":{"const":1}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"status":{"enum":[1,2]}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"allOf":[{"type":"object","properties":{"tenant":{"type":"keyword"}}}],"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"tenant":{"type":"keyword"}},"dependentRequired":{"id":["tenant"]},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchemaUpdateRequest(alloc,
        \\{"storage_mode":"relational","document_schemas":{}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchemaUpdateRequest(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"if":{"required":["id"]},"then":{"required":["tenant"]},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"parent":{"$ref":"#","type":["object","null"]}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","ttl_duration_ns":1,"ttl_field":"expires_at","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}}}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","ttl_duration_ns":1,"ttl_field":"_expires_at","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","ttl_duration_ns":1,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","ttl_duration_ns":1,"ttl_field":"expires_at","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"expires_at":{"type":"numeric"}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"required":["id","tenant"],"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"qty":{"type":"integer","minimum":0.5}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"attrs":{"properties":{"id":{"type":"keyword"}}}},"additionalProperties":false}}}}
    ));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"tags":{"items":{"type":"keyword"}}},"additionalProperties":false}}}}
    ));
}

test "relational schemas validate declared underscore properties and reject undeclared metadata" {
    const alloc = std.testing.allocator;
    var schema = try parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","minProperties":1,"maxProperties":1,"propertyNames":{"pattern":"^_rank$"},"properties":{"_rank":{"type":"integer","maximum":0}},"required":["_rank"],"additionalProperties":false}}}}
    );
    defer schema.deinit(alloc);

    try validateWritesAgainstSchema(alloc, schema, &.{.{ .value = "{\"_rank\":0}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(alloc, schema, &.{.{ .value = "{\"_rank\":1}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(alloc, schema, &.{.{ .value = "{\"_rank\":\"0\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(alloc, schema, &.{.{ .value = "{\"_rank\":0,\"_id\":\"row-a\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(alloc, schema, &.{.{ .value = "{\"_rank\":0,\"_private\":true}" }}),
    );
}

test "relational number schemas require lossless physical constraints" {
    const alloc = std.testing.allocator;

    var accepted = try parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"score":{"type":"number","minimum":0.1,"maximum":10.5,"multipleOf":0.1,"const":0.3,"enum":[0.3,0.4]}},"additionalProperties":false}}}}
    );
    defer accepted.deinit(alloc);

    const rejected_schemas = [_][]const u8{
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"score":{"type":"number","minimum":0.10000000000000001}},"additionalProperties":false}}}}
        ,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"score":{"type":"number","multipleOf":0.10000000000000001}},"additionalProperties":false}}}}
        ,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"score":{"type":"number","const":0.10000000000000001}},"additionalProperties":false}}}}
        ,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"score":{"type":"number","enum":[0.1,0.10000000000000001]}},"additionalProperties":false}}}}
        ,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"qty":{"type":"integer","const":9223372036854775808}},"additionalProperties":false}}}}
        ,
    };
    for (rejected_schemas) |schema_json| {
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc, schema_json));
    }
}

test "relational multipleOf validation uses exact decimal arithmetic" {
    const alloc = std.testing.allocator;
    var schema = try parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"score":{"type":"number","multipleOf":1}},"required":["score"],"additionalProperties":false}}}}
    );
    defer schema.deinit(alloc);

    try validateWritesAgainstSchema(alloc, schema, &.{.{ .value = "{\"score\":2}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(alloc, schema, &.{.{ .value = "{\"score\":1.0000000001}" }}),
    );
    try std.testing.expect(exactF64MultipleOf(0.3, 0.1));
    try std.testing.expect(exactF64MultipleOf(0.5, 0.25));
    try std.testing.expect(!exactF64MultipleOf(0.5, 2));
}

test "relational composed numeric constraints inherit physical type" {
    const alloc = std.testing.allocator;
    var schema = try parseSchema(alloc,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"score":{"type":"number","allOf":[{"minimum":5},{"maximum":10}]},"quantity":{"type":"integer","anyOf":[{"maximum":0},{"minimum":10}]},"overlap":{"type":"number","oneOf":[{"maximum":10},{"minimum":0}]},"blocked":{"type":"integer","not":{"minimum":5}},"conditional":{"type":"number","if":{"minimum":0},"then":{"maximum":10},"else":{"minimum":-10}}},"additionalProperties":false}}}}
    );
    defer schema.deinit(alloc);

    try validateWritesAgainstSchema(alloc, schema, &.{
        .{ .value = "{\"score\":5,\"quantity\":-1,\"overlap\":-1,\"blocked\":4,\"conditional\":5}" },
        .{ .value = "{\"score\":10,\"quantity\":10,\"overlap\":11,\"conditional\":-5}" },
    });

    const rejected_values = [_][]const u8{
        "{\"score\":4}",
        "{\"score\":11}",
        "{\"quantity\":5}",
        "{\"overlap\":5}",
        "{\"blocked\":5}",
        "{\"conditional\":11}",
        "{\"conditional\":-11}",
    };
    for (rejected_values) |value| {
        try std.testing.expectError(
            error.InvalidBatchRequest,
            validateWritesAgainstSchema(alloc, schema, &.{.{ .value = value }}),
        );
    }
}

test "numeric const and enum comparison preserves exact JSON semantics" {
    const alloc = std.testing.allocator;
    try validateJsonSchemaJson(alloc, "{\"const\":1.0}", "1");
    try validateJsonSchemaJson(alloc, "{\"enum\":[1.00,2e0]}", "2.000");
    try validateJsonSchemaJson(alloc, "{\"const\":9007199254740993.0}", "9007199254740993");
    try validateJsonSchemaJson(alloc, "{\"const\":1e1}", "1000e-2");
    try validateJsonSchemaJson(alloc, "{\"const\":0e99999999999999999999}", "0");
    try validateJsonSchemaJson(alloc, "{\"const\":1e99999999999999999999}", "10e99999999999999999998");
    try validateJsonSchemaJson(alloc, "{\"const\":1e-99999999999999999999}", "10e-100000000000000000000");
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateJsonSchemaJson(alloc, "{\"const\":9007199254740993.0}", "9007199254740992.0"),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateJsonSchemaJson(alloc, "{\"const\":1e99999999999999999999}", "1e99999999999999999998"),
    );
}

test "schema.composed numeric keywords apply without a local type" {
    const alloc = std.testing.allocator;
    try validateJsonSchemaJson(alloc, "{\"type\":\"number\",\"allOf\":[{\"minimum\":5}]}", "5");
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateJsonSchemaJson(alloc, "{\"type\":\"number\",\"allOf\":[{\"minimum\":5}]}", "1"),
    );
    try validateJsonSchemaJson(alloc, "{\"allOf\":[{\"minimum\":5}]}", "\"not-a-number\"");
}

test "schema keywords ignore unrelated instance types" {
    const alloc = std.testing.allocator;
    try validateJsonSchemaJson(
        alloc,
        "{\"type\":\"number\",\"allOf\":[{\"pattern\":\"^x$\",\"format\":\"email\",\"minLength\":3}]}",
        "5",
    );
    try validateJsonSchemaJson(
        alloc,
        "{\"type\":\"string\",\"allOf\":[{\"minItems\":2,\"prefixItems\":[{\"const\":0}],\"uniqueItems\":true,\"contains\":{\"const\":0},\"unevaluatedItems\":false}]}",
        "\"ok\"",
    );
    try validateJsonSchemaJson(
        alloc,
        "{\"type\":\"boolean\",\"allOf\":[{\"properties\":{\"x\":{\"const\":1}},\"required\":[\"x\"],\"additionalProperties\":false,\"unevaluatedProperties\":false,\"minProperties\":2}]}",
        "true",
    );

    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateJsonSchemaJson(alloc, "{\"type\":\"string\",\"pattern\":\"^x$\"}", "\"y\""),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateJsonSchemaJson(alloc, "{\"type\":\"array\",\"minItems\":1}", "[]"),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateJsonSchemaJson(alloc, "{\"type\":\"object\",\"required\":[\"x\"]}", "{}"),
    );
}

test "schema composition propagates operational validation errors" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        validateJsonSchemaJson(alloc, "{\"not\":{\"pattern\":\"[\"}}", "\"value\""),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        validateJsonSchemaJson(alloc, "{\"type\":\"array\",\"contains\":{\"pattern\":\"[\"},\"maxContains\":0}", "[\"value\"]"),
    );

    var forbidden = DocumentProperty{ .name = "", .const_value = "1" };
    const schema = DocumentProperty{ .name = "", .not_schema = &forbidden };
    const value: std.json.Value = .{ .integer = 1 };
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    var context = RuntimeValidationContext{ .alloc = failing.allocator() };
    defer context.deinit();
    try std.testing.expectError(
        error.OutOfMemory,
        validateDocumentFieldValueWithContext(&context, schema, &value, false),
    );
}

test "schema rejects invalid patterns before instance evaluation" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        validateJsonSchemaJson(alloc, "{\"pattern\":\"[\"}", "5"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(alloc,
            \\{"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"name":{"type":"string","pattern":"["}}}}}}
        ),
    );
}

test "public schema requests refuse private partition metadata before decoding it" {
    const body = "{\"sql_partition\":null}";
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseCreateSchemaRequest(std.testing.allocator, body));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchemaUpdateRequest(std.testing.allocator, body));
}

test "public schema mutations admit wired relational storage" {
    const normalized = try parseSchemaUpdateRequest(std.testing.allocator,
        \\{"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"required":["id"],"additionalProperties":false}}}}
    );
    defer std.testing.allocator.free(normalized);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"storage_mode\":\"relational\"") != null);
}

fn parseJsonNumber(value: std.json.Value) !f64 {
    return switch (value) {
        .integer => |integer| @floatFromInt(integer),
        .float => |float| float,
        .number_string => |num| std.fmt.parseFloat(f64, num),
        else => error.InvalidNumber,
    };
}

fn exactI64JsonNumber(value: std.json.Value) ?i64 {
    return switch (value) {
        .integer => |integer| integer,
        .number_string => |text| blk: {
            const exact = parseExactJsonInteger(text) orelse break :blk null;
            if (exact.negative) {
                if (exact.magnitude > @as(u64, @intCast(std.math.maxInt(i64))) + 1) break :blk null;
                if (exact.magnitude == @as(u64, @intCast(std.math.maxInt(i64))) + 1) break :blk std.math.minInt(i64);
                break :blk -@as(i64, @intCast(exact.magnitude));
            }
            break :blk std.math.cast(i64, exact.magnitude);
        },
        else => null,
    };
}

fn exactU64JsonNumber(value: std.json.Value) ?u64 {
    return switch (value) {
        .integer => |integer| if (integer >= 0) @intCast(integer) else null,
        .number_string => |text| blk: {
            const exact = parseExactJsonInteger(text) orelse break :blk null;
            break :blk if (exact.negative and exact.magnitude != 0) null else exact.magnitude;
        },
        else => null,
    };
}

const ExactJsonInteger = struct {
    negative: bool,
    magnitude: u64,
};

/// Parse a JSON number lexeme as an exact mathematical integer without first
/// passing through floating point. Decimal and exponent spellings are accepted
/// when their value is integral and representable as a u64 magnitude.
fn parseExactJsonInteger(text: []const u8) ?ExactJsonInteger {
    const normalized = normalizeJsonDecimal(text) orelse return null;
    if (normalized.zero) return .{ .negative = false, .magnitude = 0 };
    if (!normalizedJsonScaleIsNonNegative(normalized)) return null;

    var magnitude: u64 = 0;
    var index = normalized.first_significant;
    var consumed: usize = 0;
    while (consumed < normalized.significant_digits) : (consumed += 1) {
        while (text[index] == '.') index += 1;
        const byte = text[index];
        magnitude = std.math.mul(u64, magnitude, 10) catch return null;
        magnitude = std.math.add(u64, magnitude, @as(u64, byte - '0')) catch return null;
        index += 1;
    }
    const scale = normalizedJsonScaleToI128(normalized) orelse return null;
    const appended_zeros = std.math.cast(usize, scale) orelse return null;
    for (0..appended_zeros) |_| {
        magnitude = std.math.mul(u64, magnitude, 10) catch return null;
    }
    return .{ .negative = normalized.negative, .magnitude = magnitude };
}

fn exactPositiveI64JsonNumber(value: std.json.Value) ?i64 {
    const integer = exactI64JsonNumber(value) orelse return null;
    return if (integer > 0) integer else null;
}

fn isIntegralJsonNumber(value: std.json.Value, numeric_value: f64) bool {
    return switch (value) {
        .integer => true,
        .number_string => |text| blk: {
            const normalized = normalizeJsonDecimal(text) orelse break :blk false;
            break :blk normalized.zero or normalizedJsonScaleIsNonNegative(normalized);
        },
        .float => std.math.floor(numeric_value) == numeric_value,
        else => false,
    };
}

fn isMultipleOf(value: f64, divisor: f64) bool {
    const quotient = value / divisor;
    return std.math.approxEqAbs(f64, quotient, @round(quotient), 1e-9);
}

/// Relational numbers are persisted as f64 and reconstructed using Zig's
/// shortest round-trippable decimal. Check `multipleOf` in that exact decimal
/// domain instead of applying a tolerance to the quotient: a tolerance admits
/// nearby non-multiples and becomes increasingly permissive for small values.
fn exactF64MultipleOf(value: f64, divisor: f64) bool {
    if (!std.math.isFinite(value) or !std.math.isFinite(divisor) or divisor <= 0) return false;
    if (value == 0) return true;

    var value_buf: [128]u8 = undefined;
    const value_text = std.fmt.bufPrint(&value_buf, "{d}", .{value}) catch return false;
    var divisor_buf: [128]u8 = undefined;
    const divisor_text = std.fmt.bufPrint(&divisor_buf, "{d}", .{divisor}) catch return false;
    const normalized_value = normalizeJsonDecimal(value_text) orelse return false;
    const normalized_divisor = normalizeJsonDecimal(divisor_text) orelse return false;
    if (normalized_divisor.zero) return false;

    const numerator = normalizedJsonSignificandToU128(normalized_value) orelse return false;
    var denominator = normalizedJsonSignificandToU128(normalized_divisor) orelse return false;
    const value_scale = normalizedJsonScaleToI128(normalized_value) orelse return false;
    const divisor_scale = normalizedJsonScaleToI128(normalized_divisor) orelse return false;
    const decimal_zeros = std.math.sub(i128, value_scale, divisor_scale) catch return false;
    if (decimal_zeros < 0) return false;

    const common = unsignedGreatestCommonDivisor(numerator, denominator);
    denominator /= common;

    var twos: i128 = 0;
    while (denominator % 2 == 0) {
        denominator /= 2;
        twos += 1;
    }
    var fives: i128 = 0;
    while (denominator % 5 == 0) {
        denominator /= 5;
        fives += 1;
    }
    return denominator == 1 and twos <= decimal_zeros and fives <= decimal_zeros;
}

fn normalizedJsonSignificandToU128(normalized: NormalizedJsonDecimal) ?u128 {
    if (normalized.zero) return 0;
    var value: u128 = 0;
    var index = normalized.first_significant;
    var consumed: usize = 0;
    while (consumed < normalized.significant_digits) : (consumed += 1) {
        while (normalized.text[index] == '.') index += 1;
        value = std.math.mul(u128, value, 10) catch return null;
        value = std.math.add(u128, value, normalized.text[index] - '0') catch return null;
        index += 1;
    }
    return value;
}

fn unsignedGreatestCommonDivisor(left: u128, right: u128) u128 {
    var a = left;
    var b = right;
    while (b != 0) {
        const remainder = a % b;
        a = b;
        b = remainder;
    }
    return a;
}

fn regexMatch(pattern: []const u8, text: []const u8) !bool {
    return schema_regex.matches(std.heap.page_allocator, pattern, text) catch |err| switch (err) {
        error.InvalidRegex => error.InvalidSchemaUpdateRequest,
        else => err,
    };
}

fn validateRegexPattern(pattern: []const u8) !void {
    _ = try regexMatch(pattern, "");
}

pub fn parseTtlTimestampNs(value: std.json.Value) !i128 {
    return @import("../storage/ttl.zig").parseSourceTimestamp(value) catch return error.InvalidBatchRequest;
}

fn parseRfc3339ToNs(text: []const u8) ?u64 {
    return storage_schema.parseRfc3339ToNs(text);
}

fn validateStringFormat(format: []const u8, string_value: []const u8) !void {
    if (std.mem.eql(u8, format, "email")) {
        if (!isValidEmail(string_value)) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "date-time")) {
        if (storage_schema.parseRfc3339ToSignedNs(string_value) == null) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "date")) {
        if (!isValidDate(string_value)) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "uuid")) {
        if (!isValidUuid(string_value)) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "ipv4")) {
        _ = std.Io.net.Ip4Address.parse(string_value, 0) catch return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "ipv6")) {
        _ = std.Io.net.Ip6Address.parse(string_value, 0) catch return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "hostname")) {
        if (!isValidHostname(string_value)) return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "uri")) {
        _ = std.Uri.parse(string_value) catch return error.InvalidBatchRequest;
        return;
    }
    if (std.mem.eql(u8, format, "uri-reference")) {
        if (!isValidUriReference(string_value)) return error.InvalidBatchRequest;
        return;
    }
}

fn isValidEmail(value: []const u8) bool {
    if (value.len < 3 or std.mem.indexOfScalar(u8, value, ' ') != null) return false;
    const at_index = std.mem.indexOfScalar(u8, value, '@') orelse return false;
    if (at_index == 0 or at_index == value.len - 1) return false;
    if (std.mem.lastIndexOfScalar(u8, value, '@') != at_index) return false;
    const domain = value[at_index + 1 ..];
    const dot_index = std.mem.indexOfScalar(u8, domain, '.') orelse return false;
    if (dot_index == 0 or dot_index == domain.len - 1) return false;
    return true;
}

fn isValidDate(value: []const u8) bool {
    return storage_schema.parseDateToNs(value) != null;
}

fn isValidHostname(value: []const u8) bool {
    if (value.len == 0 or value.len > 253) return false;
    var labels = std.mem.splitScalar(u8, value, '.');
    while (labels.next()) |label| {
        if (label.len == 0 or label.len > 63) return false;
        if (label[0] == '-' or label[label.len - 1] == '-') return false;
        for (label) |ch| {
            if (std.ascii.isAlphanumeric(ch) or ch == '-') continue;
            return false;
        }
    }
    return true;
}

fn isValidUriReference(value: []const u8) bool {
    if (value.len == 0) return true;
    if (std.Uri.parse(value)) |_| return true else |_| {}
    for (value) |ch| {
        if (std.ascii.isWhitespace(ch) or std.ascii.isControl(ch)) return false;
    }
    return true;
}

fn isValidUuid(value: []const u8) bool {
    if (value.len != 36) return false;
    for (value, 0..) |ch, i| {
        switch (i) {
            8, 13, 18, 23 => if (ch != '-') return false,
            else => if (!std.ascii.isHex(ch)) return false,
        }
    }
    return true;
}

test "parse schema and validate document writes" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"dynamic_templates\":{\"meta\":{\"match\":\"meta_*\",\"mapping\":{\"type\":\"keyword\"}}},\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\"},\"published\":{\"type\":\"boolean\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"published\":true,\"meta_status\":\"draft\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"body\":\"unexpected\"}" }}),
    );
}

test "document storage preserves legacy unmapped value validation" {
    const alloc = std.testing.allocator;
    var parsed = try parseSchema(alloc,
        \\{"default_type":"doc","enforce_types":true,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"large_integer":{"type":"integer"},"legacy_date":{"type":"datetime"},"legacy_payload":{"type":"string"}},"required":["large_integer","legacy_date","legacy_payload"],"additionalProperties":false}}}}
    );
    defer parsed.deinit(alloc);

    try validateWritesAgainstSchema(alloc, parsed, &.{.{ .value =
        \\{"large_integer":1e100,"legacy_date":"not-a-date","legacy_payload":"still-a-document-string"}
    }});
}

test "document storage rejects relational-only raw schema types" {
    const alloc = std.testing.allocator;
    const invalid_schemas = [_][]const u8{
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"value\":{\"type\":\"geopoint\"}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"value\":{\"type\":\"geoshape\"}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"$defs\":{\"payload\":{\"type\":\"json\"}},\"properties\":{\"value\":{\"$ref\":\"#/$defs/payload\"}}}}}}",
    };
    for (invalid_schemas) |schema_json| {
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(alloc, schema_json));
    }
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        validateJsonSchemaJson(alloc, "{\"type\":\"geopoint\"}", "\"legacy\""),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(alloc, "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"value\":{\"type\":\"geopoint\"}}}}}}"),
    );
}

test "parse dynamic template contract and validate selectors" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"dynamic_templates\":[{\"name\":\"dates\",\"match\":\"*_at\",\"unmatch\":\"skip_*\",\"path_match\":\"meta.*\",\"path_unmatch\":\"meta.private.*\",\"match_mapping_type\":\"date\",\"mapping\":{\"type\":\"datetime\",\"analyzer\":\"keyword\",\"index\":false,\"store\":false,\"sortable\":true,\"missing_null_policy\":\"missing_rejected\",\"include_in_all\":false}}],\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), parsed.dynamic_templates.len);
    try std.testing.expectEqualStrings("dates", parsed.dynamic_templates[0].name);
    try std.testing.expectEqualStrings("*_at", parsed.dynamic_templates[0].match_pattern.?);
    try std.testing.expectEqualStrings("skip_*", parsed.dynamic_templates[0].unmatch_pattern.?);
    try std.testing.expectEqualStrings("meta.*", parsed.dynamic_templates[0].path_match.?);
    try std.testing.expectEqualStrings("meta.private.*", parsed.dynamic_templates[0].path_unmatch.?);
    try std.testing.expectEqualStrings("date", parsed.dynamic_templates[0].match_mapping_type.?);
    try std.testing.expectEqualStrings("datetime", parsed.dynamic_templates[0].field_type.?);
    try std.testing.expectEqualStrings("keyword", parsed.dynamic_templates[0].analyzer.?);
    try std.testing.expectEqual(false, parsed.dynamic_templates[0].do_index.?);
    try std.testing.expectEqual(false, parsed.dynamic_templates[0].store.?);
    try std.testing.expectEqual(true, parsed.dynamic_templates[0].sortable.?);
    try std.testing.expectEqualStrings("missing_rejected", parsed.dynamic_templates[0].missing_null_policy.?);
    try std.testing.expectEqual(false, parsed.dynamic_templates[0].include_in_all.?);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta.created_at\":\"2026-01-03T00:00:00Z\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta.skip_created_at\":\"2026-01-03T00:00:00Z\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta.created_at\":\"not-a-date\"}" }}),
    );
}

test "parse document field mapping contract" {
    var parsed = try parseSchema(std.testing.allocator,
        \\{
        \\  "default_type": "doc",
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "created_at": {
        \\            "type": "string",
        \\            "format": "date-time",
        \\            "x-antfly-field": {"type":"date","sortable":true,"missing_null_policy":"missing_rejected"}
        \\          },
        \\          "rank": {
        \\            "type": "number",
        \\            "x-antfly-field": {"type":"number","sortable":true}
        \\          },
        \\          "title": {
        \\            "type": "string",
        \\            "x-antfly-field": {
        \\              "type": "text",
        \\              "fields": {
        \\                "keyword": {"type":"keyword","sortable":true}
        \\              }
        \\            }
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    );
    defer parsed.deinit(std.testing.allocator);

    const created_at = findDocumentProperty(parsed.document_schemas[0].properties, "created_at") orelse return error.TestExpectedEqual;
    const created_mapping = created_at.antfly_field orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("date", created_mapping.field_type.?);
    try std.testing.expectEqual(true, created_mapping.sortable.?);
    try std.testing.expectEqualStrings("missing_rejected", created_mapping.missing_null_policy.?);

    const rank = findDocumentProperty(parsed.document_schemas[0].properties, "rank") orelse return error.TestExpectedEqual;
    const rank_mapping = rank.antfly_field orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("number", rank_mapping.field_type.?);
    try std.testing.expectEqual(true, rank_mapping.sortable.?);

    const title = findDocumentProperty(parsed.document_schemas[0].properties, "title") orelse return error.TestExpectedEqual;
    const title_mapping = title.antfly_field orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("text", title_mapping.field_type.?);
    try std.testing.expectEqual(@as(usize, 1), title_mapping.fields.len);
    try std.testing.expectEqualStrings("keyword", title_mapping.fields[0].name);
    try std.testing.expectEqualStrings("keyword", title_mapping.fields[0].field_type.?);
    try std.testing.expectEqual(true, title_mapping.fields[0].sortable.?);
}

test "parse accepts sortable without public doc values and rejects unsupported sortable mappings" {
    var sortable = try parseSchema(
        std.testing.allocator,
        "{\"dynamic_templates\":[{\"name\":\"rank\",\"path_match\":\"rank\",\"mapping\":{\"type\":\"numeric\",\"sortable\":true}}]}",
    );
    defer sortable.deinit(std.testing.allocator);
    try std.testing.expectEqual(true, sortable.dynamic_templates[0].sortable.?);

    var sortable_document_field = try parseSchema(
        std.testing.allocator,
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"rank\":{\"type\":\"number\",\"x-antfly-field\":{\"type\":\"number\",\"sortable\":true}}}}}}}",
    );
    defer sortable_document_field.deinit(std.testing.allocator);
    const rank = sortable_document_field.document_schemas[0].properties[0].antfly_field orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(true, rank.sortable.?);

    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"body\",\"path_match\":\"body\",\"mapping\":{\"type\":\"text\",\"sortable\":true}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"rank\",\"path_match\":\"rank\",\"mapping\":{\"type\":\"numeric\",\"doc_values\":false,\"sortable\":true}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"mystery\",\"path_match\":\"mystery\",\"mapping\":{\"type\":\"unknown\"}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"mystery\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"unknown\"}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"rank\",\"path_match\":\"rank\",\"unknown\":true,\"mapping\":{\"type\":\"numeric\",\"sortable\":true}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"rank\",\"match_pattern\":\"rank_*\",\"mapping\":{\"type\":\"numeric\",\"sortable\":true}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"rank\",\"path_match\":\"rank\",\"mapping\":{\"type\":\"numeric\",\"sortable\":true,\"unknown\":true}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"rank\",\"path_match\":\"rank\",\"mapping\":{\"type\":\"numeric\",\"sortable\":true,\"missing_null_policy\":\"missing_last\"}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"body\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"text\",\"sortable\":true}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"rank\":{\"type\":\"number\",\"x-antfly-field\":{\"type\":\"number\",\"doc_values\":false,\"sortable\":true}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"title\",\"path_match\":\"title\",\"mapping\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"sortable\":true}}}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"text\",\"fields\":{\"bad.name\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"tags\":{\"type\":\"array\",\"items\":{\"type\":\"string\"},\"x-antfly-field\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"tags\":{\"type\":\"array\",\"items\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"events\":{\"type\":\"array\",\"items\":{\"type\":\"object\",\"properties\":{\"created_at\":{\"type\":\"string\",\"format\":\"date-time\",\"x-antfly-field\":{\"type\":\"date\",\"sortable\":true}}}}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"_id\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"id\",\"path_match\":\"_id\",\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"id\",\"match\":\"_id\",\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"all_keywords\",\"match\":\"*\",\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}",
        ),
    );
    var wildcard_excluding_reserved_id = try parseSchema(
        std.testing.allocator,
        "{\"dynamic_templates\":[{\"name\":\"all_keywords\",\"match\":\"*\",\"unmatch\":\"_id\",\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}",
    );
    defer wildcard_excluding_reserved_id.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("all_keywords", wildcard_excluding_reserved_id.dynamic_templates[0].name);
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"dynamic_templates\":[{\"name\":\"meta_keywords\",\"path_match\":\"meta.*\",\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}",
        ),
    );
    var nested_wildcard_excluding_reserved_id = try parseSchema(
        std.testing.allocator,
        "{\"dynamic_templates\":[{\"name\":\"meta_keywords\",\"match\":\"*\",\"unmatch\":\"_id\",\"path_match\":\"meta.*\",\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}",
    );
    defer nested_wildcard_excluding_reserved_id.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("meta_keywords", nested_wildcard_excluding_reserved_id.dynamic_templates[0].name);
    var nested_non_reserved_wildcard = try parseSchema(
        std.testing.allocator,
        "{\"dynamic_templates\":[{\"name\":\"timestamps\",\"path_match\":\"meta.*_at\",\"mapping\":{\"type\":\"datetime\",\"sortable\":true}}]}",
    );
    defer nested_non_reserved_wildcard.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("timestamps", nested_non_reserved_wildcard.dynamic_templates[0].name);
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"patternProperties\":{\"^_id$\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"patternProperties\":{\"^_.*$\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}}}",
        ),
    );
}

test "parse rejects document field mappings incompatible with their schema value domain" {
    const incompatible_schemas = [_][]const u8{
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"payload\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"json\"}}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"price\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"number\",\"sortable\":true}}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"price\":{\"type\":\"number\",\"x-antfly-field\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"active\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"boolean\",\"sortable\":true}}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"text\",\"fields\":{\"numeric\":{\"type\":\"number\",\"sortable\":true}}}}}}}}}",
    };
    for (incompatible_schemas) |schema_json| {
        try std.testing.expectError(
            error.InvalidSchemaUpdateRequest,
            parseSchema(std.testing.allocator, schema_json),
        );
    }

    const compatible_schemas = [_][]const u8{
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"price\":{\"type\":\"integer\",\"x-antfly-field\":{\"type\":\"numeric\",\"sortable\":true}}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"created_at\":{\"type\":\"string\",\"format\":\"date-time\",\"x-antfly-field\":{\"type\":\"date\",\"sortable\":true}}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"sortable\":true}}}}}}}}}",
    };
    for (compatible_schemas) |schema_json| {
        var parsed = try parseSchema(std.testing.allocator, schema_json);
        parsed.deinit(std.testing.allocator);
    }
}

test "write validation rejects values that cannot populate explicit physical mappings" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"created_at\":{\"type\":\"string\",\"x-antfly-field\":{\"type\":\"date\",\"sortable\":true}},\"created_ns\":{\"type\":\"integer\",\"x-antfly-field\":{\"type\":\"date\",\"sortable\":true}},\"location\":{\"type\":\"object\",\"x-antfly-field\":{\"type\":\"geo_point\"}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"created_at\":\"2026-08-20T12:00:00Z\",\"created_ns\":0,\"location\":{\"lat\":37.7,\"lon\":-122.4}}" }});
    // Physical datetime columns use signed nanoseconds, including dates
    // before the Unix epoch. Fractional nanoseconds cannot populate them.
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"created_at\":\"1969-12-31T23:59:59Z\",\"created_ns\":-1,\"location\":{\"lat\":0,\"lon\":0}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"created_at\":\"not-a-date\",\"created_ns\":0,\"location\":{\"lat\":0,\"lon\":0}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"created_at\":\"2026-08-20\",\"created_ns\":0.5,\"location\":{\"lat\":0,\"lon\":0}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"created_at\":\"2026-08-20\",\"created_ns\":0,\"location\":{\"lat\":91,\"lon\":0}}" }}),
    );
}

test "parse explicit field analyzer override" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\",\"x-antfly-types\":[\"text\",\"keyword\"],\"x-antfly-analyzer\":\"french\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), parsed.document_schemas.len);
    const title = findDocumentProperty(parsed.document_schemas[0].properties, "title") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(usize, 2), title.antfly_types.len);
    try std.testing.expectEqualStrings("french", title.analyzer.?);
}

test "parse schema-present infer_types dynamic indexing opt-in" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"meta\":{\"type\":\"object\",\"additionalProperties\":true,\"x-antfly-dynamic-indexing\":{\"mode\":\"infer_types\"}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    const meta = findDocumentProperty(parsed.document_schemas[0].properties, "meta") orelse return error.TestExpectedEqual;
    try std.testing.expect(meta.additional_properties_allowed.?);
    try std.testing.expect(meta.dynamic_infer_types);
}

test "reject infer_types dynamic indexing without open additionalProperties" {
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"meta\":{\"type\":\"object\",\"additionalProperties\":{\"type\":\"number\"},\"x-antfly-dynamic-indexing\":{\"mode\":\"infer_types\"}}}}}}}",
        ),
    );
}

test "validate nested required fields and array items" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"required\":[\"author\",\"tags\"],\"properties\":{\"author\":{\"type\":\"object\",\"required\":[\"name\"],\"properties\":{\"name\":{\"type\":\"text\"},\"active\":{\"type\":\"boolean\"}}},\"tags\":{\"type\":\"array\",\"items\":{\"type\":\"keyword\"}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"author\":{\"name\":\"ann\",\"active\":true},\"tags\":[\"a\",\"b\"]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"author\":{\"active\":true},\"tags\":[\"a\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"author\":{\"name\":\"ann\"},\"tags\":[1]}" }}),
    );
}

test "validate enums numeric bounds and anyOf" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"status\":{\"type\":\"keyword\",\"enum\":[\"draft\",\"published\"]},\"score\":{\"type\":\"numeric\",\"minimum\":0,\"maximum\":10},\"metric\":{\"anyOf\":[{\"type\":\"numeric\",\"minimum\":0},{\"type\":\"keyword\",\"enum\":[\"n/a\"]}]}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"status\":\"draft\",\"score\":8,\"metric\":\"n/a\"}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"status\":\"published\",\"score\":0,\"metric\":3}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"status\":\"archived\",\"score\":8,\"metric\":\"n/a\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"status\":\"draft\",\"score\":11,\"metric\":\"n/a\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"status\":\"draft\",\"score\":8,\"metric\":\"bad\"}" }}),
    );
}

test "validate exclusive numeric bounds and multipleOf" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"score\":{\"type\":\"numeric\",\"exclusiveMinimum\":0,\"exclusiveMaximum\":10,\"multipleOf\":0.5}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"score\":5.5}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"score\":0}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"score\":10}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"score\":5.25}" }}),
    );
}

test "validate nullable and type-array fields" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\"},\"subtitle\":{\"type\":[\"text\",\"null\"]},\"score\":{\"type\":\"numeric\",\"nullable\":true},\"flag\":{\"type\":[\"boolean\"]}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"subtitle\":null,\"score\":null,\"flag\":true}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"subtitle\":\"beta\",\"score\":1,\"flag\":false}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":null,\"subtitle\":\"beta\",\"score\":1,\"flag\":true}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"subtitle\":\"beta\",\"score\":1,\"flag\":null}" }}),
    );
}

test "validate local defs and refs" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"$defs\":{\"titleField\":{\"type\":\"text\"},\"metaField\":{\"type\":\"object\",\"properties\":{\"status\":{\"type\":\"keyword\"}}},\"scoreField\":{\"type\":\"numeric\",\"nullable\":true}},\"properties\":{\"title\":{\"$ref\":\"#/$defs/titleField\"},\"meta\":{\"$ref\":\"#/$defs/metaField\"},\"score\":{\"$ref\":\"#/$defs/scoreField\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"status\":\"ready\"},\"score\":null}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":1,\"meta\":{\"status\":\"ready\"},\"score\":null}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"status\":1},\"score\":null}" }}),
    );
}

test "validate ref siblings and nested local defs" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"$defs\":{\"titleField\":{\"type\":\"text\"},\"sharedText\":{\"type\":\"text\",\"minLength\":8}},\"properties\":{\"title\":{\"$ref\":\"#/$defs/titleField\",\"minLength\":3},\"meta\":{\"type\":\"object\",\"$defs\":{\"sharedText\":{\"type\":\"text\",\"minLength\":4}},\"properties\":{\"note\":{\"$ref\":\"#/$defs/sharedText\",\"maxLength\":6}}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"note\":\"short\"}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"ab\",\"meta\":{\"note\":\"short\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"note\":\"abc\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"note\":\"toolong\"}}" }}),
    );
}

test "validate recursive root refs" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"node\",\"enforce_types\":true,\"document_schemas\":{\"node\":{\"schema\":{\"type\":\"object\",\"required\":[\"name\"],\"properties\":{\"name\":{\"type\":\"text\"},\"children\":{\"type\":\"array\",\"items\":{\"$ref\":\"#\"}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"name\":\"root\",\"children\":[{\"name\":\"leaf\",\"children\":[]},{\"name\":\"branch\",\"children\":[{\"name\":\"twig\"}]}]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"name\":\"root\",\"children\":[{\"name\":1}]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"name\":\"root\",\"children\":[null]}" }}),
    );
}

test "validate recursive root refs with closure semantics" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"node\",\"enforce_types\":true,\"document_schemas\":{\"node\":{\"schema\":{\"type\":\"object\",\"required\":[\"name\"],\"properties\":{\"name\":{\"type\":\"text\"},\"meta\":{\"type\":\"object\",\"allOf\":[{\"patternProperties\":{\"^tag_[a-z]+$\":{\"type\":\"keyword\"}}},{\"properties\":{\"count\":{\"type\":\"numeric\"}}}],\"unevaluatedProperties\":false},\"children\":{\"type\":\"array\",\"items\":{\"$ref\":\"#\"}}},\"unevaluatedProperties\":false}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"name\":\"root\",\"meta\":{\"tag_kind\":\"oak\",\"count\":2},\"children\":[{\"name\":\"leaf\",\"meta\":{\"tag_kind\":\"leaf\"},\"children\":[]},{\"name\":\"branch\",\"meta\":{\"tag_kind\":\"branch\",\"count\":1},\"children\":[{\"name\":\"twig\",\"meta\":{\"tag_kind\":\"twig\"}}]}]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"name\":\"root\",\"meta\":{\"tag_kind\":\"oak\",\"count\":2},\"children\":[{\"name\":\"leaf\",\"extra\":\"bad\"}]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"name\":\"root\",\"meta\":{\"tag_kind\":\"oak\",\"other\":\"bad\"},\"children\":[]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"name\":\"root\",\"meta\":{\"tag_kind\":\"oak\",\"count\":2},\"children\":[{\"name\":\"leaf\",\"meta\":{\"tag_kind\":1}}]}" }}),
    );
}

test "validate format and additionalItems" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"email\":{\"type\":\"keyword\",\"format\":\"email\"},\"site\":{\"type\":\"keyword\",\"format\":\"uri\"},\"id\":{\"type\":\"keyword\",\"format\":\"uuid\"},\"coords\":{\"type\":\"array\",\"prefixItems\":[{\"type\":\"keyword\",\"const\":\"point\"},{\"type\":\"numeric\"}],\"additionalItems\":false},\"labels\":{\"type\":\"array\",\"prefixItems\":[{\"type\":\"keyword\"}],\"additionalItems\":{\"type\":\"keyword\",\"pattern\":\"^[a-z]+$\"}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"email\":\"a@example.com\",\"site\":\"https://example.com/docs\",\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"coords\":[\"point\",1],\"labels\":[\"seed\",\"alpha\",\"beta\"]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"email\":\"bad\",\"site\":\"https://example.com/docs\",\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"coords\":[\"point\",1],\"labels\":[\"seed\",\"alpha\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"email\":\"a@example.com\",\"site\":\"not a uri\",\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"coords\":[\"point\",1],\"labels\":[\"seed\",\"alpha\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"email\":\"a@example.com\",\"site\":\"https://example.com/docs\",\"id\":\"bad-uuid\",\"coords\":[\"point\",1],\"labels\":[\"seed\",\"alpha\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"email\":\"a@example.com\",\"site\":\"https://example.com/docs\",\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"coords\":[\"point\",1,2],\"labels\":[\"seed\",\"alpha\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"email\":\"a@example.com\",\"site\":\"https://example.com/docs\",\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"coords\":[\"point\",1],\"labels\":[\"seed\",1]}" }}),
    );
}

test "validate broader string formats" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"published_at\":{\"type\":\"keyword\",\"format\":\"date-time\"},\"birthday\":{\"type\":\"keyword\",\"format\":\"date\"},\"v4\":{\"type\":\"keyword\",\"format\":\"ipv4\"},\"v6\":{\"type\":\"keyword\",\"format\":\"ipv6\"},\"host\":{\"type\":\"keyword\",\"format\":\"hostname\"},\"ref\":{\"type\":\"keyword\",\"format\":\"uri-reference\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"published_at\":\"2024-01-02T03:04:05Z\",\"birthday\":\"2024-01-02\",\"v4\":\"192.168.1.10\",\"v6\":\"2001:db8::1\",\"host\":\"api.example.com\",\"ref\":\"/docs/intro\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"published_at\":\"2024-01-02\",\"birthday\":\"2024-01-02\",\"v4\":\"192.168.1.10\",\"v6\":\"2001:db8::1\",\"host\":\"api.example.com\",\"ref\":\"/docs/intro\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"published_at\":\"2024-01-02T03:04:05Z\",\"birthday\":\"2024-13-02\",\"v4\":\"192.168.1.10\",\"v6\":\"2001:db8::1\",\"host\":\"api.example.com\",\"ref\":\"/docs/intro\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"published_at\":\"2024-01-02T03:04:05Z\",\"birthday\":\"2024-01-02\",\"v4\":\"999.1.1.1\",\"v6\":\"2001:db8::1\",\"host\":\"api.example.com\",\"ref\":\"/docs/intro\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"published_at\":\"2024-01-02T03:04:05Z\",\"birthday\":\"2024-01-02\",\"v4\":\"192.168.1.10\",\"v6\":\"invalid\",\"host\":\"api.example.com\",\"ref\":\"/docs/intro\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"published_at\":\"2024-01-02T03:04:05Z\",\"birthday\":\"2024-01-02\",\"v4\":\"192.168.1.10\",\"v6\":\"2001:db8::1\",\"host\":\"-bad-host\",\"ref\":\"/docs/intro\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"published_at\":\"2024-01-02T03:04:05Z\",\"birthday\":\"2024-01-02\",\"v4\":\"192.168.1.10\",\"v6\":\"2001:db8::1\",\"host\":\"api.example.com\",\"ref\":\"/docs bad\"}" }}),
    );
}

test "validate unevaluated properties and items" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"kind\":{\"type\":\"keyword\"},\"meta\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\"}},\"unevaluatedProperties\":{\"type\":\"keyword\"}},\"coords\":{\"type\":\"array\",\"prefixItems\":[{\"type\":\"keyword\",\"const\":\"point\"}],\"unevaluatedItems\":{\"type\":\"numeric\"}}},\"unevaluatedProperties\":false}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"title\":\"alpha\",\"slug\":\"ok\"},\"coords\":[\"point\",1,2]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"extra\":\"bad\",\"meta\":{\"title\":\"alpha\"},\"coords\":[\"point\",1]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"title\":\"alpha\",\"slug\":1},\"coords\":[\"point\",1]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"title\":\"alpha\",\"slug\":\"ok\"},\"coords\":[\"point\",\"bad\"]}" }}),
    );
}

test "validate unevaluated composition coverage" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"allOf\":[{\"properties\":{\"kind\":{\"type\":\"keyword\"}}},{\"properties\":{\"meta\":{\"type\":\"object\",\"allOf\":[{\"properties\":{\"title\":{\"type\":\"text\"}}}],\"unevaluatedProperties\":false}}},{\"properties\":{\"coords\":{\"type\":\"array\",\"anyOf\":[{\"prefixItems\":[{\"const\":\"point\"},{\"type\":\"numeric\"}],\"unevaluatedItems\":false},{\"prefixItems\":[{\"const\":\"line\"},{\"type\":\"numeric\"},{\"type\":\"numeric\"}],\"unevaluatedItems\":false}]}}}],\"unevaluatedProperties\":false}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"title\":\"alpha\"},\"coords\":[\"point\",1]}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"title\":\"alpha\"},\"coords\":[\"line\",1,2]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"extra\":\"bad\",\"meta\":{\"title\":\"alpha\"},\"coords\":[\"point\",1]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"title\":\"alpha\",\"slug\":\"bad\"},\"coords\":[\"point\",1]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"title\":\"alpha\"},\"coords\":[\"point\",1,2]}" }}),
    );
}

test "validate root unevaluated properties in write loop" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"kind\":{\"type\":\"keyword\"}},\"unevaluatedProperties\":{\"type\":\"keyword\"}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"ok\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":1}" }}),
    );
}

test "validate conditional and dependency unevaluated coverage" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"kind\":{\"type\":\"keyword\"}},\"if\":{\"properties\":{\"kind\":{\"const\":\"story\"}}},\"then\":{\"required\":[\"slug\"],\"properties\":{\"slug\":{\"type\":\"keyword\"}}},\"else\":{\"required\":[\"rating\"],\"properties\":{\"rating\":{\"type\":\"numeric\"}}},\"dependentSchemas\":{\"kind\":{\"properties\":{\"details\":{\"type\":\"text\"}}}},\"unevaluatedProperties\":false}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"alpha\",\"details\":\"body\"}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"score\",\"rating\":5,\"details\":\"body\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"details\":\"body\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"score\",\"details\":\"body\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"alpha\",\"details\":\"body\",\"extra\":\"bad\"}" }}),
    );
}

test "validate anyOf and oneOf branch evaluation coverage" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"kind\":{\"type\":\"keyword\"}},\"allOf\":[{\"properties\":{\"meta\":{\"type\":\"object\",\"anyOf\":[{\"properties\":{\"mode\":{\"const\":\"alpha\"},\"a\":{\"type\":\"keyword\"}}},{\"properties\":{\"mode\":{\"const\":\"beta\"},\"b\":{\"type\":\"numeric\"}}}],\"unevaluatedProperties\":false}}},{\"properties\":{\"choice\":{\"type\":\"object\",\"oneOf\":[{\"properties\":{\"mode\":{\"const\":\"left\"},\"left\":{\"type\":\"keyword\"}},\"required\":[\"mode\",\"left\"]},{\"properties\":{\"mode\":{\"const\":\"right\"},\"right\":{\"type\":\"numeric\"}},\"required\":[\"mode\",\"right\"]}],\"unevaluatedProperties\":false}}}],\"unevaluatedProperties\":false}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"mode\":\"alpha\",\"a\":\"ok\"},\"choice\":{\"mode\":\"left\",\"left\":\"x\"}}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"mode\":\"beta\",\"b\":3},\"choice\":{\"mode\":\"right\",\"right\":9}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"mode\":\"alpha\",\"b\":3},\"choice\":{\"mode\":\"left\",\"left\":\"x\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"mode\":\"beta\",\"a\":\"oops\"},\"choice\":{\"mode\":\"right\",\"right\":9}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"mode\":\"alpha\",\"a\":\"ok\"},\"choice\":{\"mode\":\"left\",\"right\":9}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"meta\":{\"mode\":\"alpha\",\"a\":\"ok\",\"extra\":\"bad\"},\"choice\":{\"mode\":\"left\",\"left\":\"x\"}}" }}),
    );
}

test "validate anyOf and oneOf array evaluation coverage" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"coords\":{\"type\":\"array\",\"anyOf\":[{\"minItems\":2,\"prefixItems\":[{\"const\":\"point\"},{\"type\":\"numeric\"}],\"unevaluatedItems\":false},{\"minItems\":3,\"prefixItems\":[{\"const\":\"line\"},{\"type\":\"numeric\"},{\"type\":\"numeric\"}],\"unevaluatedItems\":false}]},\"choice\":{\"type\":\"array\",\"oneOf\":[{\"minItems\":2,\"prefixItems\":[{\"const\":\"left\"},{\"type\":\"keyword\"}],\"unevaluatedItems\":false},{\"minItems\":2,\"prefixItems\":[{\"const\":\"right\"},{\"type\":\"numeric\"}],\"unevaluatedItems\":false}]}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",1],\"choice\":[\"left\",\"ok\"]}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"line\",1,2],\"choice\":[\"right\",9]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",1,2],\"choice\":[\"left\",\"ok\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"line\",1],\"choice\":[\"right\",9]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",1],\"choice\":[\"left\",9]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",1],\"choice\":[\"right\",9,10]}" }}),
    );
}

test "validate composed contains-driven array evaluation coverage" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"series\":{\"type\":\"array\",\"allOf\":[{\"minItems\":2,\"prefixItems\":[{\"const\":\"set\"}]},{\"contains\":{\"type\":\"numeric\",\"minimum\":10},\"minContains\":1}],\"unevaluatedItems\":false},\"selector\":{\"type\":\"array\",\"anyOf\":[{\"contains\":{\"const\":\"hot\"},\"minContains\":1,\"unevaluatedItems\":false},{\"contains\":{\"const\":\"cold\"},\"minContains\":1,\"unevaluatedItems\":false}]},\"exclusive\":{\"type\":\"array\",\"oneOf\":[{\"contains\":{\"const\":\"left\"},\"minContains\":1,\"unevaluatedItems\":false},{\"contains\":{\"const\":\"right\"},\"minContains\":1,\"unevaluatedItems\":false}]}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"series\":[\"set\",10,11],\"selector\":[\"hot\"],\"exclusive\":[\"left\"]}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"series\":[\"set\",12],\"selector\":[\"cold\"],\"exclusive\":[\"right\"]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"series\":[\"set\",10,1],\"selector\":[\"hot\"],\"exclusive\":[\"left\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"series\":[\"set\",12],\"selector\":[\"warm\"],\"exclusive\":[\"left\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"series\":[\"set\",12],\"selector\":[\"hot\",\"cold\"],\"exclusive\":[\"left\"]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"series\":[\"set\",12],\"selector\":[\"hot\"],\"exclusive\":[\"left\",\"right\"]}" }}),
    );
}

test "validate composed pattern and additional properties evaluation coverage" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"meta\":{\"type\":\"object\",\"allOf\":[{\"patternProperties\":{\"^meta_[a-z]+$\":{\"type\":\"keyword\"}}},{\"properties\":{\"count\":{\"type\":\"numeric\"}}}],\"unevaluatedProperties\":false},\"choice\":{\"type\":\"object\",\"anyOf\":[{\"patternProperties\":{\"^flag_[a-z]+$\":{\"type\":\"boolean\"}}},{\"additionalProperties\":{\"type\":\"numeric\"}}],\"unevaluatedProperties\":false},\"exclusive\":{\"type\":\"object\",\"oneOf\":[{\"patternProperties\":{\"^name_[a-z]+$\":{\"type\":\"text\"}},\"unevaluatedProperties\":false},{\"additionalProperties\":{\"type\":\"numeric\"},\"unevaluatedProperties\":false}],\"unevaluatedProperties\":false}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"flag_enabled\":true},\"exclusive\":{\"name_primary\":\"alpha\"}}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"score\":7},\"exclusive\":{\"score\":9}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"other\":\"bad\"},\"choice\":{\"flag_enabled\":true},\"exclusive\":{\"name_primary\":\"alpha\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"flag_enabled\":\"bad\"},\"exclusive\":{\"name_primary\":\"alpha\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"flag_enabled\":true,\"score\":7},\"exclusive\":{\"name_primary\":\"alpha\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"score\":7},\"exclusive\":{\"name_primary\":\"alpha\",\"score\":9}}" }}),
    );
}

test "validate composed ref closure evaluation coverage" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"$defs\":{\"meta_patterns\":{\"patternProperties\":{\"^meta_[a-z]+$\":{\"type\":\"keyword\"}}},\"meta_count\":{\"properties\":{\"count\":{\"type\":\"numeric\"}}},\"choice_flags\":{\"patternProperties\":{\"^flag_[a-z]+$\":{\"type\":\"boolean\"}}},\"choice_numbers\":{\"additionalProperties\":{\"type\":\"numeric\"}},\"exclusive_names\":{\"patternProperties\":{\"^name_[a-z]+$\":{\"type\":\"text\"}},\"unevaluatedProperties\":false},\"exclusive_numbers\":{\"additionalProperties\":{\"type\":\"numeric\"},\"unevaluatedProperties\":false}},\"properties\":{\"meta\":{\"type\":\"object\",\"allOf\":[{\"$ref\":\"#/$defs/meta_patterns\"},{\"$ref\":\"#/$defs/meta_count\"}],\"unevaluatedProperties\":false},\"choice\":{\"type\":\"object\",\"anyOf\":[{\"$ref\":\"#/$defs/choice_flags\"},{\"$ref\":\"#/$defs/choice_numbers\"}],\"unevaluatedProperties\":false},\"exclusive\":{\"type\":\"object\",\"oneOf\":[{\"$ref\":\"#/$defs/exclusive_names\"},{\"$ref\":\"#/$defs/exclusive_numbers\"}],\"unevaluatedProperties\":false}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"flag_enabled\":true},\"exclusive\":{\"name_primary\":\"alpha\"}}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"score\":7},\"exclusive\":{\"score\":9}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"other\":\"bad\"},\"choice\":{\"flag_enabled\":true},\"exclusive\":{\"name_primary\":\"alpha\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"meta\":{\"meta_title\":\"ok\",\"count\":2},\"choice\":{\"flag_enabled\":\"bad\"},\"exclusive\":{\"name_primary\":\"alpha\"}}" }}),
    );
}

test "validate nullable composed refs" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"$defs\":{\"nullable_keyword\":{\"type\":[\"keyword\",\"null\"]},\"null_or_x\":{\"anyOf\":[{\"const\":null},{\"type\":\"keyword\",\"enum\":[\"x\"]}]}} ,\"properties\":{\"maybe\":{\"allOf\":[{\"$ref\":\"#/$defs/nullable_keyword\"},{\"$ref\":\"#/$defs/null_or_x\"}]}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"maybe\":null}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"maybe\":\"x\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"maybe\":\"y\"}" }}),
    );
}

test "validate ttl field values and schema bindings" {
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(std.testing.allocator, "{\"ttl_duration_ns\":1,\"ttl_field\":\"\"}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchema(
            std.testing.allocator,
            "{\"ttl_duration_ns\":1,\"ttl_field\":\"expires_at\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"expires_at\":{\"type\":\"keyword\"}}}}}}",
        ),
    );

    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"ttl_duration_ns\":1,\"ttl_field\":\"expires_at\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"expires_at\":{\"type\":\"datetime\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"expires_at\":1700000000000000000}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"expires_at\":\"2024-01-02T03:04:05Z\"}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"expires_at\":\" 15 \"}" }});
    try std.testing.expectEqual(
        @as(?i128, 1_700_000_000_000_000_000),
        try documentTtlTimestampNs(std.testing.allocator, parsed, "{\"expires_at\":1700000000000000000}"),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"expires_at\":\"1970-01-01\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"expires_at\":\"not-a-time\"}" }}),
    );
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"expires_at\":-1}" }});

    var numeric_ttl = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"ttl_duration_ns\":1,\"ttl_field\":\"expires_at\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"expires_at\":{\"type\":\"numeric\"}}}}}}",
    );
    defer numeric_ttl.deinit(std.testing.allocator);
}

test "table schema parses public ttl duration strings" {
    var compound = try parseSchema(std.testing.allocator, "{\"ttl_duration\":\"1h30m\"}");
    defer compound.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 90 * 60 * std.time.ns_per_s), compound.ttl_duration_ns);
    try std.testing.expectEqualStrings("_timestamp", compound.ttl_field);

    var days = try parseSchema(std.testing.allocator, "{\"ttl_duration\":\"7d\"}");
    defer days.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 7 * 24 * 60 * 60 * std.time.ns_per_s), days.ttl_duration_ns);

    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(std.testing.allocator, "{\"ttl_duration\":\"1h\",\"ttl_duration_ns\":1}"));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(std.testing.allocator, "{\"ttl_duration\":\"1.5h\"}"));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(std.testing.allocator, "{\"ttl_duration\":\"forever\"}"));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(std.testing.allocator, "{\"ttl_duration\":\"18446744073709551615h\"}"));
}

test "table schema parses canonical ttl policy and explicit removal" {
    var canonical = try parseSchema(std.testing.allocator, "{\"ttl\":{\"duration\":\"1h30m\",\"field\":\"created_at\"}}");
    defer canonical.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 90 * 60 * std.time.ns_per_s), canonical.ttl_duration_ns);
    try std.testing.expectEqualStrings("created_at", canonical.ttl_field);

    var removed = try parseSchema(std.testing.allocator, "{\"ttl\":null}");
    defer removed.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 0), removed.ttl_duration_ns);
    try std.testing.expectEqualStrings("_timestamp", removed.ttl_field);

    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(std.testing.allocator, "{\"ttl\":{\"duration\":\"0s\"}}"));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(std.testing.allocator, "{\"ttl\":{\"duration\":\"1h\",\"unknown\":true}}"));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(std.testing.allocator, "{\"ttl\":{\"duration\":\"1h\"},\"ttl_duration\":\"1h\"}"));
}

test "validate escaped ref tokens and direct fragment refs" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"$defs\":{\"slash/name\":{\"type\":\"text\"},\"tilde~name\":{\"type\":\"keyword\"}},\"properties\":{\"title\":{\"$ref\":\"#/$defs/slash~1name\"},\"kind\":{\"$ref\":\"#/$defs/tilde~0name\"},\"meta\":{\"type\":\"object\",\"$defs\":{\"local/name\":{\"type\":\"text\"}},\"properties\":{\"note\":{\"$ref\":\"#/properties/meta/$defs/local~1name\"},\"shadow\":{\"$ref\":\"#/properties/title\"}},\"required\":[\"note\",\"shadow\"]}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"kind\":\"ready\",\"meta\":{\"note\":\"short\",\"shadow\":\"again\"}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":1,\"kind\":\"ready\",\"meta\":{\"note\":\"short\",\"shadow\":\"again\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"kind\":true,\"meta\":{\"note\":\"short\",\"shadow\":\"again\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"kind\":\"ready\",\"meta\":{\"note\":\"short\",\"shadow\":1}}" }}),
    );
}

test "validate oneOf allOf pattern and item cardinality" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"sku\":{\"type\":\"keyword\",\"pattern\":\"^[A-Z]{3}-[0-9]{2}$\"},\"tags\":{\"type\":\"array\",\"minItems\":1,\"maxItems\":2,\"items\":{\"type\":\"keyword\"}},\"code\":{\"oneOf\":[{\"type\":\"keyword\",\"enum\":[\"A\"]},{\"type\":\"keyword\",\"enum\":[\"B\"]}]},\"score\":{\"allOf\":[{\"type\":\"numeric\",\"minimum\":0},{\"type\":\"numeric\",\"maximum\":5}]}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"sku\":\"ABC-12\",\"tags\":[\"x\"],\"code\":\"A\",\"score\":4}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"sku\":\"bad\",\"tags\":[\"x\"],\"code\":\"A\",\"score\":4}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"sku\":\"ABC-12\",\"tags\":[],\"code\":\"A\",\"score\":4}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"sku\":\"ABC-12\",\"tags\":[\"x\",\"y\",\"z\"],\"code\":\"A\",\"score\":4}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"sku\":\"ABC-12\",\"tags\":[\"x\"],\"code\":\"C\",\"score\":4}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"sku\":\"ABC-12\",\"tags\":[\"x\"],\"code\":\"A\",\"score\":8}" }}),
    );
}

test "validate string length and object cardinality" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"minProperties\":2,\"maxProperties\":3,\"properties\":{\"title\":{\"type\":\"text\",\"minLength\":3,\"maxLength\":5},\"meta\":{\"type\":\"object\",\"minProperties\":1,\"maxProperties\":2,\"properties\":{\"a\":{\"type\":\"keyword\"},\"b\":{\"type\":\"keyword\"},\"c\":{\"type\":\"keyword\"}}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"a\":\"x\"}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"hi\",\"meta\":{\"a\":\"x\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alphabet\",\"meta\":{\"a\":\"x\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"a\":\"x\",\"b\":\"y\",\"c\":\"z\"}}" }}),
    );
}

test "validate min and max properties without other nested object rules" {
    var open = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":false,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"meta\":{\"type\":\"object\",\"minProperties\":1,\"maxProperties\":1}}}}}}",
    );
    defer open.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, open, &.{.{ .value = "{\"meta\":{\"a\":1}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, open, &.{.{ .value = "{\"meta\":{}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, open, &.{.{ .value = "{\"meta\":{\"a\":1,\"b\":2}}" }}),
    );

    var closed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"meta\":{\"type\":\"object\",\"minProperties\":0}}}}}}",
    );
    defer closed.deinit(std.testing.allocator);
    try validateWritesAgainstSchema(std.testing.allocator, closed, &.{.{ .value = "{\"meta\":{}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, closed, &.{.{ .value = "{\"meta\":{\"unknown\":1}}" }}),
    );
}

test "validate root conditionals not and unique items" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"if\":{\"required\":[\"kind\"],\"properties\":{\"kind\":{\"enum\":[\"story\"]}}},\"then\":{\"required\":[\"headline\"]},\"else\":{\"required\":[\"slug\"]},\"properties\":{\"kind\":{\"type\":\"keyword\",\"enum\":[\"story\",\"note\"]},\"headline\":{\"type\":\"text\"},\"slug\":{\"type\":\"keyword\"},\"tags\":{\"type\":\"array\",\"uniqueItems\":true,\"items\":{\"type\":\"keyword\"}},\"status\":{\"type\":\"keyword\",\"not\":{\"enum\":[\"archived\"]}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"headline\":\"alpha\",\"tags\":[\"a\",\"b\"],\"status\":\"draft\"}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"note\",\"slug\":\"alpha\",\"tags\":[\"a\",\"b\"],\"status\":\"draft\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"tags\":[\"a\",\"b\"],\"status\":\"draft\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"note\",\"tags\":[\"a\",\"b\"],\"status\":\"draft\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"headline\":\"alpha\",\"tags\":[\"a\",\"a\"],\"status\":\"draft\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"headline\":\"alpha\",\"tags\":[\"a\",\"b\"],\"status\":\"archived\"}" }}),
    );
}

test "validate property names and dependent required" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":false,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"dependentRequired\":{\"kind\":[\"slug\"]},\"properties\":{\"kind\":{\"type\":\"keyword\"},\"slug\":{\"type\":\"keyword\"},\"attrs\":{\"type\":\"object\",\"propertyNames\":{\"pattern\":\"^meta_[a-z]+$\"}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"alpha\",\"attrs\":{\"meta_color\":\"red\"}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"attrs\":{\"meta_color\":\"red\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"slug\":\"alpha\",\"attrs\":{\"bad\":\"red\"}}" }}),
    );
}

test "validate dependent schemas" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":false,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"kind\":{\"type\":\"keyword\"},\"slug\":{\"type\":\"keyword\"},\"details\":{\"type\":\"text\"}},\"dependentSchemas\":{\"kind\":{\"required\":[\"slug\"],\"properties\":{\"kind\":{\"const\":\"story\"},\"slug\":{\"type\":\"keyword\"}}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"alpha\",\"details\":\"ok\"}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"details\":\"ok\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"details\":\"ok\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"note\",\"slug\":\"alpha\",\"details\":\"ok\"}" }}),
    );
}

test "validate legacy dependencies keyword" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":false,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"kind\":{\"type\":\"keyword\"},\"slug\":{\"type\":\"keyword\"},\"mode\":{\"type\":\"keyword\"},\"details\":{\"type\":\"text\"}},\"dependencies\":{\"kind\":[\"slug\"],\"mode\":{\"required\":[\"details\"],\"properties\":{\"mode\":{\"const\":\"long\"},\"details\":{\"type\":\"text\"}}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"alpha\",\"mode\":\"long\",\"details\":\"ok\"}" }});
    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"details\":\"ok\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"mode\":\"long\",\"details\":\"ok\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"alpha\",\"mode\":\"long\"}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"kind\":\"story\",\"slug\":\"alpha\",\"mode\":\"short\",\"details\":\"ok\"}" }}),
    );
}

test "validate additional properties" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":false,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"additionalProperties\":false,\"properties\":{\"title\":{\"type\":\"text\"},\"meta\":{\"type\":\"object\",\"additionalProperties\":{\"type\":\"keyword\"}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"a\":\"x\",\"b\":\"y\"}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"body\":\"unexpected\",\"meta\":{\"a\":\"x\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"title\":\"alpha\",\"meta\":{\"a\":1}}" }}),
    );
}

test "validate contains and contains cardinality" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"tags\":{\"type\":\"array\",\"contains\":{\"type\":\"keyword\",\"const\":\"hot\"},\"minContains\":1,\"maxContains\":2},\"scores\":{\"type\":\"array\",\"contains\":{\"type\":\"numeric\",\"minimum\":10}}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"tags\":[\"hot\",\"warm\"],\"scores\":[1,10,20]}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"tags\":[\"warm\"],\"scores\":[10]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"tags\":[\"hot\",\"hot\",\"hot\"],\"scores\":[10]}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"tags\":[\"hot\"],\"scores\":[1,2,3]}" }}),
    );
}

test "validate prefix items and pattern properties" {
    var parsed = try parseSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":false,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"additionalProperties\":false,\"properties\":{\"coords\":{\"type\":\"array\",\"prefixItems\":[{\"type\":\"keyword\",\"const\":\"point\"},{\"type\":\"numeric\"}],\"items\":{\"type\":\"numeric\"}},\"meta\":{\"type\":\"object\",\"patternProperties\":{\"^meta_[a-z]+$\":{\"type\":\"keyword\"},\"^flag_[a-z]+$\":{\"type\":\"boolean\"}},\"additionalProperties\":false}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",1,2,3],\"meta\":{\"meta_color\":\"red\",\"flag_ready\":true}}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[1,1,2],\"meta\":{\"meta_color\":\"red\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",\"bad\"],\"meta\":{\"meta_color\":\"red\"}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",1],\"meta\":{\"meta_color\":1}}" }}),
    );
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateWritesAgainstSchema(std.testing.allocator, parsed, &.{.{ .value = "{\"coords\":[\"point\",1],\"meta\":{\"other\":\"x\"}}" }}),
    );
}

test "validate generic json schema object" {
    try validateJsonSchemaJson(std.testing.allocator,
        \\{
        \\  "type": "object",
        \\  "required": ["name", "count"],
        \\  "properties": {
        \\    "name": { "type": "string", "pattern": "^[a-z]+$" },
        \\    "count": { "type": "integer", "minimum": 1 }
        \\  },
        \\  "additionalProperties": false
        \\}
    ,
        \\{"name":"alpha","count":2}
    );
}

test "validate generic json schema rejects integer mismatch" {
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateJsonSchemaJson(std.testing.allocator,
            \\{
            \\  "type": "object",
            \\  "properties": {
            \\    "count": { "type": "integer" }
            \\  }
            \\}
        ,
            \\{"count":2.5}
        ),
    );
}

test "time series retention accepts standard date-time strings and rejects untyped strings" {
    const a = std.testing.allocator;
    var schema = try parseSchema(a,
        \\{"ttl":{"field":"observed_at","duration":"7d"},"default_type":"reading","document_schemas":{"reading":{"schema":{"type":"object","properties":{"observed_at":{"type":"string","format":"date-time","x-antfly-field":{"type":"date","sortable":true}}}}}}}
    );
    defer schema.deinit(a);
    try validateWritesAgainstSchema(a, schema, &.{.{ .value = "{\"observed_at\":\"2026-11-06T12:00:00Z\"}" }});
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchema(a,
        \\{"ttl":{"field":"observed_at","duration":"7d"},"document_schemas":{"reading":{"schema":{"type":"object","properties":{"observed_at":{"type":"string"}}}}}}
    ));
}

test "time series date-time validation accepts signed instants" {
    try validateStringFormat("date-time", "1969-12-31T23:51:00Z");
    try validateStringFormat("date-time", "1970-01-01T00:00:00+01:00");
    try std.testing.expectError(error.InvalidBatchRequest, validateStringFormat("date-time", "1969-02-30T00:00:00Z"));
}
