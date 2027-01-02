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
const wire = @import("antfly_schema_openapi");
const schema = @import("../storage/schema.zig");
const codec = @import("../storage/db/algebraic/relational_row_codec.zig");
const tuples = @import("../storage/db/relational/indexes/keys.zig");
const impl = @import("table_schema_impl.zig");
const expressions = @import("relational_expression.zig");
const Allocator = std.mem.Allocator;

pub const validation_required_message = "validating a NOT VALID CHECK requires an asynchronous cohort rewrite; retry the schema update with ?rewrite=true and an Idempotency-Key, then poll the returned restore job";

/// A declaration update is not a proof about historical rows. Compare typed
/// predicates, not declaration names: renaming or replacing an equivalent
/// NOT VALID rule must not bypass the shared staged-publication boundary.
pub fn validateSchemaUpdate(alloc: Allocator, previous_json: []const u8, next_json: []const u8) !void {
    const schema_api = @import("mod.zig");
    var previous_schema = try schema_api.parseValidatedTableSchema(alloc, if (previous_json.len == 0) "{}" else previous_json);
    defer previous_schema.deinit(alloc);
    const definitions = if (previous_schema.checks) |list| list.value else return;
    for (definitions) |definition| {
        if (definition.not_valid orelse false) break;
    } else return;
    var previous = try schema_api.CompiledTableValidator.initParsed(alloc, previous_schema);
    defer previous.deinit(alloc);
    const prior = previous.execution.checks orelse return;
    var next = try schema_api.CompiledTableValidator.init(alloc, next_json);
    defer next.deinit(alloc);
    const candidate = next.execution.checks orelse return;
    for (candidate.definitions, candidate.plans) |definition, plan| {
        if (definition.not_valid orelse false) continue;
        for (prior.definitions, prior.plans) |old_definition, old_plan| {
            if (!(old_definition.not_valid orelse false) and std.mem.eql(u8, &old_plan.fingerprint, &plan.fingerprint)) break;
        } else return error.CheckConstraintValidationRequired;
    }
}

pub fn valueFromJson(alloc: Allocator, kind: schema.RelationalColumnType, value: std.json.Value, literal: bool) !tuples.Value {
    if (value == .null) return .null;
    return switch (kind) {
        // Enum labels remain unbound only until predicate/bound preparation
        // resolves their physical column's immutable symbol directory.
        .string, .enumeration => if (value == .string) .{ .string = value.string } else error.InvalidBatchRequest,
        .integer => .{ .integer = if (literal and value == .string)
            std.fmt.parseInt(i64, value.string, 10) catch return error.InvalidBatchRequest
        else
            impl.documentIntegerToI64(value) orelse return error.InvalidBatchRequest },
        .number => .{ .number = impl.documentNumberToF64(value) orelse return error.InvalidBatchRequest },
        .numeric => .{ .numeric = try @import("../sql/numeric/storage.zig").encodeJsonAlloc(alloc, value) },
        .boolean => if (value == .bool) .{ .boolean = value.bool } else error.InvalidBatchRequest,
        .datetime => .{ .datetime = signedDateTime(value) orelse return error.InvalidBatchRequest },
        .blob => blk: {
            if (value != .string) return error.InvalidBatchRequest;
            const decoder = std.base64.standard.Decoder;
            const size = decoder.calcSizeForSlice(value.string) catch return error.InvalidBatchRequest;
            const decoded = try alloc.alloc(u8, size);
            errdefer alloc.free(decoded);
            decoder.decode(decoded, value.string) catch return error.InvalidBatchRequest;
            break :blk .{ .blob = decoded };
        },
        else => error.UnsupportedRelationalIndexColumn,
    };
}

fn compile(alloc: Allocator, table: schema.TableSchema, layout: *const codec.PhysicalLayout, definition: wire.RelationalCheckConstraint) !expressions.Plan {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    if (definition.expression) |expression| {
        if (definition.column != null or definition.op != null or definition.value.isPresent() or definition.collation != null) return error.InvalidSchemaUpdateRequest;
        const json = try std.json.Stringify.valueAlloc(arena.allocator(), expression, .{});
        const value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), json, .{ .parse_numbers = false });
        return expressions.Plan.init(alloc, table, value, .boolean);
    }
    const column = definition.column orelse return error.InvalidSchemaUpdateRequest;
    const operation = definition.op orelse return error.InvalidSchemaUpdateRequest;
    const unary = operation == .is_null or operation == .is_not_null;
    const literal = definition.value.valueOrNull() orelse .null;
    if (unary and literal != .null) return error.InvalidRelationalPredicate;
    // CHECK operands live in the logical row domain, not the independently
    // versioned ordered-key domain. Resolve once against the pinned layout;
    // arrays and wide logical values need no synthetic key allocation.
    if (table.storage_mode != .relational) return error.InvalidRelationalIndexDefinition;
    if (layout.schema_version != table.version or layout.column_count != table.relational_columns.len) return error.RelationalRowSchemaMismatch;
    const ordinal = layout.ordinalForName(table.relational_columns, column) orelse return error.RelationalIndexColumnNotFound;
    const bound = table.relational_columns[ordinal];
    if (definition.collation) |collation| _ = try expressions.foldAsciiCollation(bound.column_type, collation);
    const a = arena.allocator();
    var reference: std.json.Value = .{ .object = .empty };
    try reference.object.put(a, "op", .{ .string = "column" });
    try reference.object.put(a, "column", .{ .string = column });
    var args: std.json.Value = .{ .array = .init(a) };
    try args.array.append(reference);
    if (!unary) {
        var operand: std.json.Value = .{ .object = .empty };
        try operand.object.put(a, "op", .{ .string = "literal" });
        try operand.object.put(a, "type", .{ .string = @tagName(bound.column_type) });
        if (bound.column_type == .sql_array) try operand.object.put(a, "sql_type", .{ .string = @tagName(bound.sql_element_type orelse return error.InvalidRelationalExpressionType) });
        try operand.object.put(a, "value", literal);
        try args.array.append(operand);
    }
    var expression: std.json.Value = .{ .object = .empty };
    try expression.object.put(a, "op", .{ .string = @tagName(operation) });
    try expression.object.put(a, "args", args);
    if (!unary) if (definition.collation) |collation| try expression.object.put(a, "collation", .{ .string = collation });
    return expressions.Plan.init(alloc, table, expression, .boolean);
}

pub fn validateDefinitions(alloc: Allocator, table: schema.TableSchema, definitions: []const wire.RelationalCheckConstraint) !void {
    if (definitions.len == 0) return;
    var layout = try codec.PhysicalLayout.init(alloc, table);
    defer layout.deinit();
    var nodes: usize = 0;
    var literals: usize = 0;
    for (definitions) |definition| {
        var plan = try compile(alloc, table, &layout, definition);
        defer plan.deinit();
        nodes += plan.nodes.len;
        literals += plan.literal_bytes;
        if (nodes > 4096 or literals > expressions.max_allocated_bytes) return error.RelationalExpressionBudgetExceeded;
    }
}

/// Heap-stable compiled data owned by a public-schema epoch. The wire schema
/// supplies names; the reduced runtime schema supplies exact physical types.
pub const Set = struct {
    alloc: Allocator,
    table: schema.TableSchema,
    layout: codec.PhysicalLayout,
    definitions: []const wire.RelationalCheckConstraint,
    plans: []expressions.Plan,
    /// Borrowed immutable schema names, deduplicated across every CHECK form.
    dependency_fields: []const []const u8 = &.{},
    /// Cold validation must not hydrate columns used only by NOT VALID rules.
    /// Aliases dependency_fields when every declaration requires validation.
    validation_dependency_fields: []const []const u8 = &.{},
    identity: [32]u8 = undefined,
    validation_identity: [32]u8 = undefined,

    /// Logical CHECK identity excludes schema epochs, column ordinals and
    /// declaration order. Operands already have canonical typed encodings.
    pub fn fingerprint(self: *const Set) [32]u8 {
        return self.identity;
    }

    /// Historical coverage excludes NOT VALID declarations, never write-time
    /// enforcement. An empty historical set has no activation phase at all.
    pub fn validationFingerprint(self: *const Set) [32]u8 {
        return self.validation_identity;
    }

    fn computeFingerprint(self: *const Set, alloc: Allocator, historical: bool) ![32]u8 {
        const entries = try alloc.alloc([32]u8, self.plans.len);
        defer alloc.free(entries);
        var count: usize = 0;
        for (self.definitions, self.plans) |definition, plan| {
            const not_valid = definition.not_valid orelse false;
            if (historical and not_valid) continue;
            var state = std.crypto.hash.Blake3.init(.{});
            state.update("antfly check definition v1");
            var size: [8]u8 = undefined;
            std.mem.writeInt(u64, &size, definition.name.len, .little);
            state.update(&size);
            state.update(definition.name);
            state.update("immutable boolean expression v1");
            state.update(&plan.fingerprint);
            if (not_valid) state.update("not valid declaration v1");
            state.final(&entries[count]);
            count += 1;
        }
        if (historical and count == 0) return @splat(0);
        stable_sort.sort([32]u8, entries[0..count], {}, struct {
            fn less(_: void, a: [32]u8, b: [32]u8) bool {
                return std.mem.order(u8, &a, &b) == .lt;
            }
        }.less);
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly check coverage v1");
        for (entries[0..count]) |entry| state.update(&entry);
        var result: [32]u8 = undefined;
        state.final(&result);
        return result;
    }

    /// Takes the runtime schema only on success. Definitions remain borrowed
    /// from the same public validator and are released after this set.
    pub fn createOwned(alloc: Allocator, table: schema.TableSchema, definitions: []const wire.RelationalCheckConstraint) !*Set {
        const set = try alloc.create(Set);
        errdefer alloc.destroy(set);
        set.* = .{ .alloc = alloc, .table = table, .layout = try codec.PhysicalLayout.init(alloc, table), .definitions = definitions, .plans = undefined };
        errdefer set.layout.deinit();
        set.plans = try alloc.alloc(expressions.Plan, definitions.len);
        errdefer alloc.free(set.plans);
        var initialized: usize = 0;
        errdefer for (set.plans[0..initialized]) |*plan| plan.deinit();
        var node_count: usize = 0;
        var literal_bytes: usize = 0;
        for (definitions, set.plans) |definition, *plan| {
            plan.* = try compile(alloc, table, &set.layout, definition);
            initialized += 1;
            node_count += plan.nodes.len;
            literal_bytes += plan.literal_bytes;
            if (node_count > 4096 or literal_bytes > expressions.max_allocated_bytes) return error.RelationalExpressionBudgetExceeded;
        }
        var needed = try alloc.alloc(bool, table.relational_columns.len);
        defer alloc.free(needed);
        @memset(needed, false);
        for (set.plans) |plan| {
            for (plan.dependencies) |ordinal| needed[ordinal] = true;
        }
        var field_count: usize = 0;
        for (needed) |selected| if (selected) {
            field_count += 1;
        };
        const fields = try alloc.alloc([]const u8, field_count);
        errdefer alloc.free(fields);
        var field_index: usize = 0;
        for (needed, table.relational_columns) |selected, column| if (selected) {
            fields[field_index] = column.name;
            field_index += 1;
        };
        set.dependency_fields = fields;
        set.validation_dependency_fields = fields;
        set.identity = try set.computeFingerprint(alloc, false);
        set.validation_identity = set.identity;
        for (definitions) |definition| if (definition.not_valid orelse false) {
            set.validation_identity = try set.computeFingerprint(alloc, true);
            @memset(needed, false);
            for (definitions, set.plans) |rule, plan| {
                if (rule.not_valid orelse false) continue;
                for (plan.dependencies) |ordinal| needed[ordinal] = true;
            }
            field_count = 0;
            for (needed) |selected| if (selected) {
                field_count += 1;
            };
            const historical_fields = try alloc.alloc([]const u8, field_count);
            field_index = 0;
            for (needed, table.relational_columns) |selected, column| if (selected) {
                historical_fields[field_index] = column.name;
                field_index += 1;
            };
            set.validation_dependency_fields = historical_fields;
            break;
        };
        return set;
    }

    pub fn deinit(self: *Set) void {
        for (self.plans) |*plan| plan.deinit();
        self.alloc.free(self.plans);
        if (self.validation_dependency_fields.ptr != self.dependency_fields.ptr)
            self.alloc.free(self.validation_dependency_fields);
        self.alloc.free(self.dependency_fields);
        self.layout.deinit();
        schema.freeSchema(self.alloc, self.table);
        self.alloc.destroy(self);
    }

    pub fn firstViolationJson(self: *const Set, alloc: Allocator, value: std.json.Value) !?usize {
        if (try self.firstJson(alloc, value, false)) |failure| return failure.index;
        return null;
    }

    pub fn firstViolationJsonWithExecution(self: *const Set, execution: *expressions.Execution, value: std.json.Value) !?usize {
        if (try self.firstJsonWithExecution(execution, value, null, false)) |failure| return failure.index;
        return null;
    }

    /// The typed preparation boundary authenticates names against the pinned
    /// schema and retains this owner through validation. A JSON document alone
    /// has no authority to distinguish a present JSON null from SQL NULL.
    pub fn firstViolationTypedJsonWithExecution(self: *const Set, execution: *expressions.Execution, value: std.json.Value, nulls: *@import("../sql/row_value.zig").JsonNulls) !?usize {
        if (try self.firstJsonWithExecution(execution, value, nulls, false)) |failure| return failure.index;
        return null;
    }

    pub const Failure = struct { index: usize, reason: anyerror = error.RelationalCheckViolation };

    /// Invalid deterministic expression results become durable invalid-row
    /// diagnostics during activation, not indefinitely retried transient jobs.
    pub fn firstFailureJson(self: *const Set, alloc: Allocator, value: std.json.Value) !?Failure {
        return self.firstJson(alloc, value, true);
    }

    pub fn firstFailureJsonWithExecution(self: *const Set, execution: *expressions.Execution, value: std.json.Value) !?Failure {
        return self.firstJsonWithExecution(execution, value, null, true);
    }

    pub fn firstFailureTypedJsonWithExecution(self: *const Set, execution: *expressions.Execution, value: std.json.Value, nulls: *@import("../sql/row_value.zig").JsonNulls) !?Failure {
        return self.firstJsonWithExecution(execution, value, nulls, true);
    }

    fn firstJson(self: *const Set, alloc: Allocator, value: std.json.Value, activation: bool) !?Failure {
        var budget: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(alloc, &budget);
        return self.firstJsonWithExecution(&execution, value, null, activation);
    }

    fn firstJsonWithExecution(self: *const Set, execution: *expressions.Execution, value: std.json.Value, nulls: ?*@import("../sql/row_value.zig").JsonNulls, activation: bool) !?Failure {
        try execution.charge(0);
        var owner: expressions.ExecutionScratch = undefined;
        owner.init(execution);
        defer owner.deinit();
        return self.firstJsonInner(execution, value, nulls, activation) catch |err| return owner.failure(err);
    }

    fn firstJsonInner(self: *const Set, execution: *expressions.Execution, value: std.json.Value, nulls: ?*@import("../sql/row_value.zig").JsonNulls, activation: bool) !?Failure {
        if (value != .object) return error.InvalidBatchRequest;
        var input: expressions.PreparedInput = undefined;
        try input.initJson(execution, value, nulls);
        defer input.deinit();
        for (self.plans, 0..) |*plan, i| {
            if (activation and (self.definitions[i].not_valid orelse false)) continue;
            try execution.charge(1);
            const result = plan.evaluatePreparedWithExecution(execution, &input) catch |err| {
                if (activation and isDeterministicFailure(err)) return .{ .index = i, .reason = err };
                return err;
            };
            if (result != .null and !result.boolean) return .{ .index = i };
        }
        return null;
    }

    /// Cold validation reads selected ordinal cells only. No complete JSON
    /// materialization, reparse, or re-encoding of unrelated columns.
    pub fn firstViolationRow(self: *const Set, alloc: Allocator, row: codec.OrdinalRowView) !?usize {
        if (try self.firstRow(alloc, row, false)) |failure| return failure.index;
        return null;
    }

    pub fn firstViolationRowWithExecution(self: *const Set, execution: *expressions.Execution, row: codec.OrdinalRowView) !?usize {
        if (try self.firstRowWithExecution(execution, row, false)) |failure| return failure.index;
        return null;
    }

    pub fn firstFailureRow(self: *const Set, alloc: Allocator, row: codec.OrdinalRowView) !?Failure {
        return self.firstRow(alloc, row, true);
    }

    pub fn firstFailureRowWithExecution(self: *const Set, execution: *expressions.Execution, row: codec.OrdinalRowView) !?Failure {
        return self.firstRowWithExecution(execution, row, true);
    }

    fn firstRow(self: *const Set, alloc: Allocator, row: codec.OrdinalRowView, activation: bool) !?Failure {
        var budget: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(alloc, &budget);
        return self.firstRowWithExecution(&execution, row, activation);
    }

    fn firstRowWithExecution(self: *const Set, execution: *expressions.Execution, row: codec.OrdinalRowView, activation: bool) !?Failure {
        try execution.charge(0);
        var owner: expressions.ExecutionScratch = undefined;
        owner.init(execution);
        defer owner.deinit();
        return self.firstRowInner(execution, row, activation) catch |err| return owner.failure(err);
    }

    fn firstRowInner(self: *const Set, execution: *expressions.Execution, row: codec.OrdinalRowView, activation: bool) !?Failure {
        var input: expressions.PreparedInput = undefined;
        try input.initRow(execution, row);
        defer input.deinit();
        for (self.plans, 0..) |*plan, i| {
            if (activation and (self.definitions[i].not_valid orelse false)) continue;
            try execution.charge(1);
            const result = plan.evaluatePreparedWithExecution(execution, &input) catch |err| {
                if (activation and isDeterministicFailure(err)) return .{ .index = i, .reason = err };
                return err;
            };
            if (result != .null and !result.boolean) return .{ .index = i };
        }
        return null;
    }
};

fn isDeterministicFailure(err: anyerror) bool {
    // A shared invocation can exhaust admission because of earlier plans,
    // not this row's contents. Never persist that as a CHECK violation.
    if (err == error.RelationalExpressionBudgetExceeded) return false;
    return @import("relational_expression_errors.zig").isInvalidInput(err) or err == error.RelationalIndexColumnTypeMismatch or err == error.InvalidBatchRequest;
}

pub fn signedDateTime(value: std.json.Value) ?i128 {
    return switch (value) {
        .integer => |n| n,
        .string => |text| std.fmt.parseInt(i128, text, 10) catch @import("../datetime.zig").parseDateTimeToSignedNs(text),
        .number_string => |text| std.fmt.parseInt(i128, text, 10) catch null,
        else => if (impl.documentDateTimeToNs(value)) |n| n else null,
    };
}
