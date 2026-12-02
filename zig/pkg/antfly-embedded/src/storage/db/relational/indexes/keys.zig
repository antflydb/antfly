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

//! Ordered keys over AROW v2, adapted from the mega branch's tuple semantics.
//! Bind names once against an immutable epoch; row preparation addresses only
//! the selected ordinals. No JSON reconstruction, float coercion of integers,
//! or per-component temporary allocations occur on the write path.

const std = @import("std");
const schema = @import("../../../schema.zig");
const indexes = @import("../../../relational_index.zig");
const rows = @import("../../algebraic/relational_row_codec.zig");
const expressions = @import("../../../../schema/relational_expression.zig");

const Allocator = std.mem.Allocator;

/// Index generations bind this format along with their schema/key definition.
/// There is no compatibility decoder for the mega branch's unpublished format.
pub const encoding_version: u32 = 2;

/// Transport-neutral typed bounds and constraint operands. In particular an
/// integer operand never crosses a floating-point/JSON-number conversion.
pub const Value = union(enum) {
    null,
    string: []const u8,
    blob: []const u8,
    boolean: bool,
    datetime: i128,
    integer: i64,
    number: f64,
    /// Borrowed canonical NUMERIC row bytes; display scale is not identity.
    numeric: []const u8,
    range: @import("../../../../sql/range/value.zig").Encoded,
    enumeration: *const @import("../../../../common/sql_enum_value.zig").Value,
};

const NumericKeys = @import("../../../../common/sql_numeric_key_layout.zig");
const NumericContext = @import("../../../../sql/numeric/value.zig").Context;
const NumericBudget = struct {
    remaining: u64 = @import("limits.zig").max_stored_key_bytes,
    shared: ?*NumericContext = null,
    pub fn charge(self: *@This(), count: u64) !void {
        if (count > self.remaining) return self.limit();
        if (self.shared) |context| try context.charge(count);
        self.remaining -= count;
    }
    pub fn limit(_: *@This()) anyerror {
        return error.RelationalIndexKeyTooLarge;
    }
};

fn numericSource(bytes: []const u8, budget: *NumericBudget) !NumericKeys.Source {
    const view = try @import("../../../../common/sql_numeric_layout.zig").View.openWithBudget(bytes, .{ .bytes = @import("limits.zig").max_stored_key_bytes }, budget);
    return NumericKeys.Source.fromCanonicalRow(view);
}

const BoundKey = struct {
    ordinal: u32,
    expression: ?*CompiledExpression = null,
    column_type: schema.RelationalColumnType,
    descending: bool,
    nulls_first: bool,
    fold_ascii: bool,
    enum_record: ?*const @import("../../../../system_catalog/named_types.zig").Record = null,
};

const CompiledExpression = struct {
    plan: expressions.Plan,
    json: []u8,
    fingerprint: [32]u8,

    fn init(alloc: Allocator, table: schema.TableSchema, json: []const u8, result_type: schema.RelationalColumnType) !*CompiledExpression {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, json, .{ .parse_numbers = false });
        defer parsed.deinit();
        var plan = try expressions.Plan.init(alloc, table, parsed.value, result_type);
        errdefer plan.deinit();
        const canonical = try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
        errdefer alloc.free(canonical);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly:index-expression:v1\x00");
        hash.update(&plan.fingerprint);
        for (plan.dependencies) |ordinal| {
            const column = table.relational_columns[ordinal];
            var length: [8]u8 = undefined;
            std.mem.writeInt(u64, &length, column.path.len, .little);
            hash.update(&length);
            hash.update(column.path);
        }
        const result = try alloc.create(CompiledExpression);
        result.* = .{ .plan = plan, .json = canonical, .fingerprint = undefined };
        hash.final(&result.fingerprint);
        return result;
    }

    pub fn deinit(self: *CompiledExpression, alloc: Allocator) void {
        self.plan.deinit();
        alloc.free(self.json);
        alloc.destroy(self);
    }
};

pub const EncodedTuple = struct {
    bytes: []u8,
    /// Null and absent values sort identically, but uniqueness enforcement
    /// must distinguish a nullable tuple from a tuple subject to exclusion.
    has_null: bool,

    pub fn deinit(self: *EncodedTuple, alloc: Allocator) void {
        alloc.free(self.bytes);
        self.* = undefined;
    }
};

pub const TuplePlan = struct {
    /// Stored index tuples retain the physical key limit. Residual predicates
    /// use the same ordering codec with a row-sized, allocation-bounded limit.
    encoded_bytes_limit: usize = @import("limits.zig").max_stored_key_bytes,
    alloc: Allocator,
    layout: *const rows.PhysicalLayout,
    columns: []const schema.RelationalColumn,
    keys: []const BoundKey,
    /// Physical definition identity, independent of layout ordinal placement
    /// and schema version. Generation publication must match this identity.
    fingerprint: [std.crypto.hash.Blake3.digest_length]u8,

    /// A range-only temporal key has one equality group. This constructor is
    /// internal to integrity binding; ordinary declared index tuples still
    /// reject an empty key list.
    pub fn emptyEqualityGroup(alloc: Allocator, table_schema: schema.TableSchema, layout: *const rows.PhysicalLayout) !TuplePlan {
        if (table_schema.storage_mode != .relational or layout.schema_version != table_schema.version or layout.column_count != table_schema.relational_columns.len) return error.RelationalRowSchemaMismatch;
        var fingerprint: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash("antfly empty temporal equality group v1", &fingerprint, .{});
        return .{ .alloc = alloc, .layout = layout, .columns = table_schema.relational_columns, .keys = try alloc.alloc(BoundKey, 0), .fingerprint = fingerprint };
    }

    /// The caller must retain the schema epoch through the plan's lifetime.
    /// Only addressing metadata is borrowed; key names/collations are resolved
    /// here and need not outlive this call. A row from a different epoch is
    /// rejected even when its numeric schema version happens to match.
    pub fn init(
        alloc: Allocator,
        table_schema: schema.TableSchema,
        layout: *const rows.PhysicalLayout,
        definitions: []const indexes.RelationalIndexKey,
    ) !TuplePlan {
        if (table_schema.storage_mode != .relational or definitions.len == 0 or definitions.len > 32)
            return error.InvalidRelationalIndexDefinition;
        if (layout.schema_version != table_schema.version or layout.column_count != table_schema.relational_columns.len)
            return error.RelationalRowSchemaMismatch;
        const keys = try alloc.alloc(BoundKey, definitions.len);
        var initialized: usize = 0;
        errdefer {
            for (keys[0..initialized]) |key| if (key.expression) |expression| expression.deinit(alloc);
            alloc.free(keys);
        }
        var expression_nodes: usize = 0;
        var expression_literal_bytes: usize = 0;
        for (definitions, keys) |definition, *key| {
            if ((definition.expression_json != null) != (definition.result_type != null) or
                (definition.expression_json != null) == (definition.column.len != 0)) return error.InvalidRelationalIndexDefinition;
            const expression = if (definition.expression_json) |json|
                try CompiledExpression.init(alloc, table_schema, json, definition.result_type.?)
            else
                null;
            errdefer if (expression) |compiled| compiled.deinit(alloc);
            if (expression) |compiled| {
                expression_nodes += compiled.plan.nodes.len;
                expression_literal_bytes += compiled.plan.literal_bytes;
                if (expression_nodes > 4096 or expression_literal_bytes > expressions.max_allocated_bytes) return error.RelationalExpressionBudgetExceeded;
            }
            const ordinal = if (expression == null) layout.ordinalForName(table_schema.relational_columns, definition.column) orelse
                return error.RelationalIndexColumnNotFound else 0;
            const column_type = if (expression) |compiled| compiled.plan.result_kind else table_schema.relational_columns[ordinal].column_type;
            switch (column_type) {
                .string, .blob, .boolean, .datetime, .integer, .number, .numeric, .numrange, .daterange, .tsrange, .tstzrange, .enumeration => {},
                .json, .geopoint, .geoshape, .dense_vector, .sql_array => return error.UnsupportedRelationalIndexColumn,
            }
            var fold_ascii = false;
            if (definition.collation) |collation| {
                fold_ascii = try expressions.foldAsciiCollation(column_type, collation);
            }
            key.* = .{
                .ordinal = @intCast(ordinal),
                .expression = expression,
                .column_type = column_type,
                .descending = definition.direction == .desc,
                .nulls_first = switch (definition.nulls) {
                    .first => true,
                    .last => false,
                    .default => definition.direction == .desc,
                },
                .fold_ascii = fold_ascii,
                .enum_record = if (column_type == .enumeration) &(layout.enumView(ordinal) orelse return error.InvalidRelationalIndexDefinition).record else null,
            };
            initialized += 1;
        }
        var hasher = std.crypto.hash.Blake3.init(.{});
        hasher.update("antfly:relational-ordered-tuple-definition\x00");
        var version: [4]u8 = undefined;
        std.mem.writeInt(u32, &version, encoding_version, .little);
        hasher.update(&version);
        var size: [8]u8 = undefined;
        std.mem.writeInt(u64, &size, keys.len, .little);
        hasher.update(&size);
        for (keys) |key| {
            const name = if (key.expression != null) "" else table_schema.relational_columns[key.ordinal].name;
            std.mem.writeInt(u64, &size, name.len, .little);
            hasher.update(&size);
            hasher.update(name);
            if (key.expression) |expression| hasher.update(&expression.fingerprint);
            hasher.update(&.{ @backingInt(key.column_type), @intFromBool(key.descending), @intFromBool(key.nulls_first), @intFromBool(key.fold_ascii) });
            if (key.enum_record) |record| {
                std.mem.writeInt(u64, &size, record.identity.id, .little);
                hasher.update(&size);
                hasher.update(&record.identity.origin_id);
            }
        }
        const has_sql_types = for (keys) |key| {
            if (key.expression == null and table_schema.relational_columns[key.ordinal].sql_element_type != null) break true;
        } else false;
        if (has_sql_types) {
            hasher.update("antfly:ordered-tuple:sql-types:v1\x00");
            for (keys) |key| {
                const kind = if (key.expression == null) table_schema.relational_columns[key.ordinal].sql_element_type else null;
                hasher.update(&.{if (kind) |value| @backingInt(value) + 1 else 0});
            }
        }
        var fingerprint: [std.crypto.hash.Blake3.digest_length]u8 = undefined;
        hasher.final(&fingerprint);
        return .{ .alloc = alloc, .layout = layout, .columns = table_schema.relational_columns, .keys = keys, .fingerprint = fingerprint };
    }

    pub fn deinit(self: *TuplePlan) void {
        for (self.keys) |key| if (key.expression) |expression| expression.deinit(self.alloc);
        self.alloc.free(self.keys);
        self.* = undefined;
    }

    /// Physical value-domain compatibility, independent of column spelling.
    /// FK planners bind their own ordered child and parent columns, so sharing
    /// an integer carrier is never enough to equate two named enum types.
    pub fn sameValueDomain(self: TuplePlan, left_index: usize, other: TuplePlan, right_index: usize) bool {
        const left = self.keys[left_index];
        const right = other.keys[right_index];
        if (left.column_type != right.column_type or self.columns[left.ordinal].sql_element_type != other.columns[right.ordinal].sql_element_type) return false;
        if (left.enum_record) |record| return if (right.enum_record) |rhs| record.sameValueDomain(rhs.*) else false;
        return right.enum_record == null;
    }

    /// Uniqueness inference ignores presentation order and sort direction,
    /// while retaining the exact typed expression/collation identity.
    pub fn sameEqualityKey(self: TuplePlan, left_index: usize, other: TuplePlan, right_index: usize) bool {
        const left = self.keys[left_index];
        const right = other.keys[right_index];
        if (left.column_type != right.column_type or left.fold_ascii != right.fold_ascii) return false;
        if (left.expression) |expression| {
            const rhs = right.expression orelse return false;
            return std.mem.eql(u8, &expression.fingerprint, &rhs.fingerprint);
        }
        if (right.expression != null or !self.sameValueDomain(left_index, other, right_index)) return false;
        return std.mem.eql(u8, self.columns[left.ordinal].name, other.columns[right.ordinal].name);
    }

    /// Bind this logical key to another immutable source layout for cold scans
    /// and restoration. Resolve names once per source epoch, never per row.
    /// Absent or differently typed source columns require an explicit migration;
    /// silently treating them as NULL would change index comparison semantics.
    /// Both the destination plan and source epoch must outlive the returned plan.
    pub fn projectSource(self: TuplePlan, alloc: Allocator, source: schema.TableSchema, layout: *const rows.PhysicalLayout) !TuplePlan {
        if (source.storage_mode != .relational or layout.schema_version != source.version or
            layout.column_count != source.relational_columns.len)
            return error.RelationalRowSchemaMismatch;
        const keys = try alloc.alloc(BoundKey, self.keys.len);
        var initialized: usize = 0;
        errdefer {
            for (keys[0..initialized]) |key| if (key.expression) |expression| expression.deinit(alloc);
            alloc.free(keys);
        }
        for (self.keys, keys) |original, *key| {
            key.* = original;
            key.expression = null;
            if (original.expression) |expression| {
                const projected = try CompiledExpression.init(alloc, source, expression.json, original.column_type);
                if (!std.mem.eql(u8, &projected.fingerprint, &expression.fingerprint)) {
                    projected.deinit(alloc);
                    return error.RelationalIndexColumnTypeMismatch;
                }
                key.expression = projected;
                initialized += 1;
                continue;
            }
            const name = self.columns[original.ordinal].name;
            const ordinal = layout.ordinalForName(source.relational_columns, name) orelse
                return error.RelationalIndexColumnNotFound;
            if (source.relational_columns[ordinal].column_type != original.column_type or
                source.relational_columns[ordinal].sql_element_type != self.columns[original.ordinal].sql_element_type)
                return error.RelationalIndexColumnTypeMismatch;
            if (original.enum_record) |record| {
                const candidate = &(layout.enumView(ordinal) orelse return error.RelationalIndexColumnTypeMismatch).record;
                if (!record.sameValueDomain(candidate.*)) return error.RelationalIndexColumnTypeMismatch;
                key.enum_record = candidate;
            }
            key.ordinal = @intCast(ordinal);
            initialized += 1;
        }
        return .{ .alloc = alloc, .layout = layout, .columns = source.relational_columns, .keys = keys, .fingerprint = self.fingerprint, .encoded_bytes_limit = self.encoded_bytes_limit };
    }

    pub fn encodeAlloc(self: TuplePlan, alloc: Allocator, row: rows.OrdinalRowView) !EncodedTuple {
        var out = std.ArrayList(u8).empty;
        errdefer out.deinit(alloc);
        const has_null = try self.append(alloc, &out, row);
        return .{ .bytes = try out.toOwnedSlice(alloc), .has_null = has_null };
    }

    /// Encode a left prefix using precisely the write-side comparison rules.
    /// Bounds are values, not a partially fabricated row or client-supplied
    /// physical bytes. This also supplies the equality representation for
    /// composite constraint claims and FK probes.
    pub fn appendValues(self: TuplePlan, alloc: Allocator, out: *std.ArrayList(u8), values: []const Value) !bool {
        return self.appendValuesWithContext(alloc, out, values, null);
    }

    /// Public JSON bounds/predicates use an enum's label representation.
    /// Resolve it once through the pinned epoch, retaining the cached atom.
    /// The ordinary typed encoder stays strict: SQL TEXT is not an enum.
    pub fn resolveLiteral(self: TuplePlan, index: usize, value: Value) !Value {
        if (index >= self.keys.len) return error.InvalidRelationalIndexBound;
        const key = self.keys[index];
        if (key.column_type != .enumeration or value != .string) return value;
        const view = self.layout.enumView(key.ordinal) orelse return error.InvalidRelationalIndexBound;
        return .{ .enumeration = view.input(value.string) catch return error.InvalidRelationalIndexBound };
    }

    /// Preparation-only JSON boundary. Conversion borrows the shared symbol
    /// directory and uses fixed stack storage, independent of result count.
    pub fn appendLiteralValues(self: TuplePlan, alloc: Allocator, out: *std.ArrayList(u8), values: []const Value) !bool {
        if (values.len > self.keys.len or values.len > 32) return error.InvalidRelationalIndexBound;
        var resolved: [32]Value = undefined;
        for (values, resolved[0..values.len], 0..) |value, *target, i| target.* = try self.resolveLiteral(i, value);
        return self.appendValues(alloc, out, resolved[0..values.len]);
    }

    /// Preserve per-key size limits while charging aggregate work to the row.
    /// Failure leaves the caller's previously encoded prefix unchanged.
    pub fn appendValuesWithContext(self: TuplePlan, alloc: Allocator, out: *std.ArrayList(u8), values: []const Value, context: ?*NumericContext) !bool {
        if (values.len > self.keys.len) return error.InvalidRelationalIndexBound;
        const start = out.items.len;
        errdefer out.shrinkRetainingCapacity(start);
        var has_null = false;
        for (values, self.keys[0..values.len]) |value, key| {
            if (value == .null) has_null = true;
            try appendValueWithContext(alloc, out, start, self.encoded_bytes_limit, key, value, context);
        }
        return has_null;
    }

    /// Physical column paths required by this immutable key program. Resolve
    /// them once per batch; dictionary IDs never become persistent keys.
    pub fn columnBindings(self: TuplePlan, alloc: Allocator) ![]const []const u8 {
        const used = try alloc.alloc(bool, self.columns.len);
        defer alloc.free(used);
        @memset(used, false);
        for (self.keys) |key| {
            if (key.expression) |expression| {
                for (expression.plan.dependencies) |ordinal| used[ordinal] = true;
            } else used[key.ordinal] = true;
        }
        var names: std.ArrayList([]const u8) = .empty;
        errdefer names.deinit(alloc);
        for (used, self.columns) |required, column| if (required) try names.append(alloc, column.path);
        return names.toOwnedSlice(alloc);
    }

    /// Reuses native expression bytecode and tuple encoding over typed scan
    /// vectors. Values borrow the retained Parquet batch, never JSON rows.
    pub fn bindBatch(self: TuplePlan, alloc: Allocator, batch: @import("../../../rowsource/types.zig").ColumnBatch) !BatchKeys {
        return self.bindBatchMode(alloc, batch, false);
    }

    /// External vectors carry exact physical integers/decimal strings rather
    /// than native NUMERIC storage bytes. Keep that conversion explicit so
    /// native restore continues to reject corrupt canonical payloads.
    pub fn bindExternalBatch(self: TuplePlan, alloc: Allocator, batch: @import("../../../rowsource/types.zig").ColumnBatch) !BatchKeys {
        return self.bindBatchMode(alloc, batch, true);
    }

    fn bindBatchMode(self: TuplePlan, alloc: Allocator, batch: @import("../../../rowsource/types.zig").ColumnBatch, external_values: bool) !BatchKeys {
        try batch.validate();
        const inputs = try alloc.alloc(?usize, self.columns.len);
        errdefer alloc.free(inputs);
        @memset(inputs, null);
        const values = try alloc.alloc(expressions.Value, self.columns.len);
        errdefer alloc.free(values);
        @memset(values, .null);
        const needed = try alloc.alloc(bool, self.columns.len);
        defer alloc.free(needed);
        @memset(needed, false);
        for (self.keys) |key| {
            if (key.expression) |expression| {
                for (expression.plan.dependencies) |ordinal| needed[ordinal] = true;
            } else needed[key.ordinal] = true;
        }
        for (self.columns, 0..) |column, ordinal| {
            if (!needed[ordinal]) continue;
            for (batch.columns, 0..) |vector, index| if (std.mem.eql(u8, vector.name, column.path)) {
                if (inputs[ordinal] != null) return error.RowSourceDuplicateColumn;
                inputs[ordinal] = index;
            };
        }
        for (self.keys) |key| {
            if (key.expression) |expression| {
                for (expression.plan.dependencies) |ordinal| if (inputs[ordinal] == null) return error.RowSourceMissingColumn;
            } else if (inputs[key.ordinal] == null) return error.RowSourceMissingColumn;
        }
        return .{ .alloc = alloc, .plan = self, .batch = batch, .inputs = inputs, .values = values, .scratch = .init(alloc), .external_values = external_values };
    }

    /// Shared UNIQUE equality encoding for mutations and private backfills.
    /// NULLS DISTINCT retains an exact row witness; it must not alias another
    /// NULL-containing row or silently disappear from MATCH PARTIAL coverage.
    pub fn appendUnique(self: TuplePlan, alloc: Allocator, out: *std.ArrayList(u8), row: rows.OrdinalRowView, nulls_not_distinct: bool, row_key: []const u8) !void {
        const start = out.items.len;
        errdefer out.shrinkRetainingCapacity(start);
        const has_null = try self.append(alloc, out, row);
        if (!has_null or nulls_not_distinct) return;
        try out.appendSlice(alloc, "partial-null-witness-v1");
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, std.math.cast(u32, row_key.len) orelse return error.TransactionTooLarge, .big);
        try out.appendSlice(alloc, &length);
        try out.appendSlice(alloc, row_key);
    }

    /// Append into the transaction's region or a reusable scratch buffer.
    /// Failure restores the original length, including on late corrupt cells.
    pub fn append(self: TuplePlan, alloc: Allocator, out: *std.ArrayList(u8), row: rows.OrdinalRowView) !bool {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        var budget: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(scratch.allocator(), &budget);
        return self.appendWithExecution(alloc, out, row, &execution);
    }

    /// All component expressions and encoding share the caller's work and
    /// cancellation identity. Results live in execution.alloc until encoded.
    pub fn appendWithExecution(self: TuplePlan, alloc: Allocator, out: *std.ArrayList(u8), row: rows.OrdinalRowView, execution: *expressions.Execution) !bool {
        try execution.charge(0);
        if (row.layout != self.layout or row.table_schema.relational_columns.ptr != self.columns.ptr or
            row.table_schema.relational_columns.len != self.columns.len)
            return error.RelationalRowSchemaMismatch;
        const start = out.items.len;
        errdefer out.shrinkRetainingCapacity(start);
        var has_null = false;
        var input: expressions.PreparedInput = undefined;
        try input.initBoundRow(execution, row);
        defer input.deinit();
        for (self.keys) |key| {
            if (key.expression) |expression| {
                // The tuple's layout/column-pointer fence above certifies the
                // expression compiler's ordinals, including cold projections.
                const value = (try expression.plan.evaluatePreparedWithExecution(execution, &input)).scalar(Value) catch return error.UnsupportedRelationalIndexColumn;
                has_null = has_null or value == .null;
                try appendExecutionValue(alloc, out, start, self.encoded_bytes_limit, key, value, execution, true);
                continue;
            }
            const cell = try row.findCell(key.ordinal);
            if (cell == null or cell.?.is_null) {
                has_null = true;
                try appendExecutionValue(alloc, out, start, self.encoded_bytes_limit, key, .null, execution, false);
                continue;
            }
            const value = cell.?.value;
            try appendExecutionValue(alloc, out, start, self.encoded_bytes_limit, key, switch (key.column_type) {
                .string => .{ .string = value.bytes_val },
                .blob => .{ .blob = value.bytes_val },
                .boolean => .{ .boolean = value.bool_val },
                .datetime => .{ .datetime = value.u64_val },
                .integer => .{ .integer = value.i64_val },
                .enumeration => .{ .enumeration = try (self.layout.enumView(key.ordinal) orelse return error.InvalidRelationalIndexBound).bySymbol(std.math.cast(u32, value.i64_val) orelse return error.InvalidSqlEnumSymbol) },
                .number => .{ .number = value.f64_val },
                .numeric => .{ .numeric = value.bytes_val },
                .numrange, .daterange, .tsrange, .tstzrange => .{ .range = .{ .kind = @import("../../../../sql/range/value.zig").kindFromType(key.column_type).?, .bytes = value.bytes_val } },
                else => unreachable,
            }, execution, false);
        }
        return has_null;
    }

    /// Validate component framing and return the tuple length before any
    /// document-identity suffix. Payload semantics remain schema-bound; this
    /// is not a replacement for row/generation integrity validation.
    pub fn prefixLen(self: TuplePlan, bytes: []const u8) !usize {
        var pos: usize = 0;
        for (self.keys) |key| {
            if (pos == bytes.len) return error.InvalidRelationalIndexKey;
            const tag = bytes[pos];
            pos += 1;
            if (tag == (if (key.nulls_first) @as(u8, 0) else 0xff)) continue;
            if (tag != 0x80) return error.InvalidRelationalIndexKey;
            if (@import("../../../../sql/range/value.zig").kindFromType(key.column_type)) |kind| {
                pos += try @import("../../../../sql/range/key.zig").prefixLen(kind, bytes[pos..], key.descending);
                continue;
            }
            if (key.column_type == .string or key.column_type == .blob or key.column_type == .enumeration) {
                const marker: u8 = if (key.descending) 0xff else 0;
                while (true) {
                    if (pos == bytes.len) return error.InvalidRelationalIndexKey;
                    const byte = bytes[pos];
                    pos += 1;
                    if (byte != marker) continue;
                    if (pos == bytes.len) return error.InvalidRelationalIndexKey;
                    const escaped = bytes[pos];
                    pos += 1;
                    if (escaped == marker) break;
                    if (escaped != ~marker) return error.InvalidRelationalIndexKey;
                }
            } else if (key.column_type == .numeric) {
                var budget: NumericBudget = .{};
                const shape = NumericKeys.parsePrefix(bytes[pos..], key.descending, .{ .bytes = @import("limits.zig").max_stored_key_bytes -| pos }, &budget) catch |err| return if (err == error.InvalidSqlNumericKey) error.InvalidRelationalIndexKey else err;
                pos += shape.consumed;
            } else {
                const width: usize = switch (key.column_type) {
                    .boolean => 1,
                    .datetime => 16,
                    else => 8,
                };
                if (width > bytes.len - pos) return error.InvalidRelationalIndexKey;
                pos += width;
            }
        }
        return pos;
    }
};

pub const BatchKeys = struct {
    alloc: Allocator,
    plan: TuplePlan,
    batch: @import("../../../rowsource/types.zig").ColumnBatch,
    inputs: []?usize,
    values: []expressions.Value,
    scratch: std.heap.ArenaAllocator,
    external_values: bool = false,

    pub fn deinit(self: *BatchKeys) void {
        self.alloc.free(self.inputs);
        self.alloc.free(self.values);
        self.scratch.deinit();
        self.* = undefined;
    }
    pub fn append(self: *BatchKeys, alloc: Allocator, out: *std.ArrayList(u8), row: usize) !bool {
        if (!self.scratch.reset(.retain_capacity)) return error.OutOfMemory;
        var budget: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(self.scratch.allocator(), &budget);
        return self.appendWithExecution(alloc, out, row, &execution);
    }

    /// The caller owns execution.alloc and retires its row-local results.
    /// Never reset that owner or mint a new CPU budget for another key.
    pub fn appendWithExecution(self: *BatchKeys, alloc: Allocator, out: *std.ArrayList(u8), row: usize, execution: *expressions.Execution) !bool {
        try execution.charge(0);
        if (row >= self.batch.rowCount()) return error.RowSourceColumnLengthMismatch;
        const start = out.items.len;
        errdefer out.shrinkRetainingCapacity(start);
        // Only bound dependencies are decoded; unrelated wide columns stay in
        // their physical vectors. NULL slots are checked before dictionary IDs.
        var roots: @import("../../../../sql/row_value.zig").JsonRow = undefined;
        var roots_initialized = false;
        defer if (roots_initialized) roots.deinit();
        for (self.inputs, self.plan.columns, self.values) |input, column, *value| {
            try execution.charge(1);
            value.* = if (input) |index| blk: {
                const vector = self.batch.columns[index];
                // Array dependencies are logical operands, not ordered keys.
                // The pinned schema owns element identity; payloads borrow the
                // retained batch. NULLs must precede dictionary addressing.
                if (vector.nulls.isNull(row)) break :blk .null;
                if (column.column_type == .json) {
                    // The schema supplies JSON identity, not the vector's
                    // byte shape. Decode only selected dependencies, once per
                    // row; all component programs borrow the same root owner.
                    const bytes = switch (vector.values) {
                        .json => |values| values[row],
                        .bytes, .dictionary_bytes => try vector.bytesAt(row),
                        else => return error.RowSourceColumnKindMismatch,
                    };
                    if (!roots_initialized) {
                        roots.initRegion(execution.alloc, execution.bytes.*, &execution.numeric);
                        roots_initialized = true;
                        try roots.bindAdmission(execution.bytes);
                    }
                    const root = roots.decodePinned(@intCast(index), bytes) catch |err| return switch (err) {
                        error.SqlProgramLimitExceeded => execution.limit(),
                        error.SqlInvalidTextRepresentation => error.InvalidRelationalExpressionInput,
                        error.InvalidSqlNumber, error.SqlNumericOutOfRange => error.RelationalExpressionOverflow,
                        else => err,
                    };
                    break :blk .{ .json = root };
                }
                if (column.column_type == .sql_array) break :blk .{ .sql_array = .{
                    .element_type = column.sql_element_type orelse return error.RelationalIndexColumnTypeMismatch,
                    .bytes = try vector.bytesAt(row),
                } };
                if (self.external_values and vector.values == .decimal128) {
                    const decimal = vector.values.decimal128;
                    if (column.column_type == .numeric) {
                        try @import("../../../../common/decimal128.zig").validateCoefficient(decimal.values[row], decimal.precision, decimal.scale);
                        var context: NumericContext = .{ .alloc = self.scratch.allocator() };
                        const number = try @import("../../../../sql/numeric/value.zig").ScaledInteger.init(decimal.values[row], @intCast(decimal.scale));
                        break :blk .{ .numeric = try @import("../../../../sql/numeric/binary.zig").encodeAlloc(&context, number.view()) };
                    }
                    if (column.column_type == .string or column.column_type == .blob) {
                        const text = try decimal.text(self.scratch.allocator(), row);
                        break :blk if (column.column_type == .string) .{ .string = text } else .{ .blob = text };
                    }
                }
                if (self.external_values and column.column_type == .numeric) {
                    const raw: std.json.Value = switch (vector.values) {
                        .i64, .dictionary_i64 => .{ .integer = try vector.integerAt(row) },
                        .bytes, .dictionary_bytes => .{ .string = try vector.bytesAt(row) },
                        else => return error.RowSourceColumnKindMismatch,
                    };
                    var memory: @import("../../../../sql/memory_budget.zig") = .{ .backing = execution.alloc, .limit = execution.bytes.*, .monotonic = true };
                    defer execution.bytes.* -|= memory.footprint();
                    var context: NumericContext = .{
                        .alloc = memory.allocator(),
                        .parent = &execution.numeric,
                        .max_input_bytes = execution.numeric.max_input_bytes,
                        .max_output_bytes = execution.numeric.max_output_bytes,
                        .max_groups = execution.numeric.max_groups,
                    };
                    const bytes = @import("../../../../sql/numeric/storage.zig").encodeJsonWithModifier(&context, raw, null) catch |err| {
                        if (err == error.SqlProgramLimitExceeded or (err == error.OutOfMemory and memory.isExhausted())) return execution.limit();
                        return err;
                    };
                    break :blk .{ .numeric = bytes };
                }
                if (column.column_type == .enumeration) break :blk .null;
                break :blk expressions.Value.fromScalar(try vectorValue(vector, column.column_type, row, null));
            } else .null;
        }
        var has_null = false;
        for (self.plan.keys) |key| {
            const value = if (key.expression) |expression|
                (try expression.plan.evaluateWithExecution(execution, self.values)).scalar(Value) catch return error.UnsupportedRelationalIndexColumn
            else if (key.column_type == .enumeration) enum_value: {
                const input = self.inputs[key.ordinal] orelse break :enum_value @as(Value, .null);
                const vector = self.batch.columns[input];
                if (vector.nulls.isNull(row)) break :enum_value @as(Value, .null);
                if (self.external_values) {
                    const view = self.plan.layout.enumView(key.ordinal) orelse return error.InvalidRelationalIndexBound;
                    break :enum_value Value{ .enumeration = try view.input(try vector.bytesAt(row)) };
                }
                break :enum_value try vectorValue(vector, .enumeration, row, self.plan.layout.enumView(key.ordinal));
            } else self.values[key.ordinal].scalar(Value) catch return error.UnsupportedRelationalIndexColumn;
            has_null = has_null or value == .null;
            try appendExecutionValue(alloc, out, start, self.plan.encoded_bytes_limit, key, value, execution, key.expression != null);
        }
        return has_null;
    }
};

fn vectorValue(vector: @import("../../../rowsource/types.zig").ColumnVector, kind: schema.RelationalColumnType, row: usize, enum_view: ?*const @import("../../../../common/sql_enum_value.zig").View) !Value {
    if (vector.nulls.isNull(row)) return .null;
    return switch (kind) {
        .enumeration => .{ .enumeration = try (enum_view orelse return error.InvalidRelationalIndexBound).bySymbol(std.math.cast(u32, try vector.integerAt(row)) orelse return error.InvalidSqlEnumSymbol) },
        .string => .{ .string = try vector.bytesAt(row) },
        .blob => .{ .blob = try vector.bytesAt(row) },
        .numeric => .{ .numeric = try vector.bytesAt(row) },
        .integer => .{ .integer = try vector.integerAt(row) },
        .datetime => blk: {
            const value = try vector.integerAt(row);
            break :blk .{ .datetime = value };
        },
        .number => .{ .number = switch (vector.values) {
            .f64 => |v| v[row],
            .dictionary_f64 => |v| v.at(row),
            else => return error.RowSourceColumnKindMismatch,
        } },
        .boolean => .{ .boolean = switch (vector.values) {
            .bool => |v| v[row],
            else => return error.RowSourceColumnKindMismatch,
        } },
        else => error.UnsupportedRelationalIndexColumn,
    };
}

/// The same self-delimiting scalar codec for SQL-owned homogeneous tuples.
/// Callers bind the SQL type separately; comparison domains are never mixed.
pub fn appendSqlScalar(a: std.mem.Allocator, out: *std.ArrayList(u8), datum: @import("../../../../sql/scalar.zig").Datum, nulls_first: bool) !void {
    if (datum.array != null or datum.patterns() != null) return error.InvalidRelationalIndexBound;
    if (!datum.sql_null) if (datum.range()) |range| {
        var context: @import("../../../../sql/range/value.zig").Context = .{ .alloc = a };
        const bytes = try @import("../../../../sql/range/key.zig").encodeAlloc(&context, range.*);
        defer a.free(bytes);
        try out.append(a, 0x80);
        try out.appendSlice(a, bytes);
        return;
    };
    if (!datum.sql_null) if (datum.numeric) |number| {
        var context: NumericContext = .{ .alloc = a };
        const bytes = try @import("../../../../sql/numeric/key.zig").encodeAlloc(&context, number.*);
        defer a.free(bytes);
        try out.append(a, 0x80);
        try out.appendSlice(a, bytes);
        return;
    };
    const value: Value = if (datum.sql_null) .null else switch (datum.value) {
        .integer => |v| .{ .integer = v },
        .float => |v| .{ .number = v },
        .string => |v| .{ .string = v },
        .bool => |v| .{ .boolean = v },
        else => return error.InvalidRelationalIndexBound,
    };
    const kind: schema.RelationalColumnType = switch (value) {
        .integer => .integer,
        .number => .number,
        .string => .string,
        .boolean => .boolean,
        .null => .string,
        else => unreachable,
    };
    try appendValue(a, out, 0, @import("limits.zig").max_stored_key_bytes, .{ .ordinal = 0, .column_type = kind, .descending = false, .nulls_first = nulls_first, .fold_ascii = false }, value);
}

fn appendValue(alloc: Allocator, out: *std.ArrayList(u8), tuple_start: usize, max_bytes: usize, key: BoundKey, value: Value) !void {
    return appendValueWithContext(alloc, out, tuple_start, max_bytes, key, value, null);
}

fn appendExecutionValue(alloc: Allocator, out: *std.ArrayList(u8), tuple_start: usize, max_bytes: usize, key: BoundKey, value: Value, execution: *expressions.Execution, expression: bool) !void {
    appendAdmittedValue(alloc, out, tuple_start, max_bytes, key, value, &execution.numeric, if (expression) execution.bytes else null) catch |err| {
        if (err == error.SqlProgramLimitExceeded) return execution.limit();
        return err;
    };
}

fn appendValueWithContext(alloc: Allocator, out: *std.ArrayList(u8), tuple_start: usize, max_bytes: usize, key: BoundKey, value: Value, context: ?*NumericContext) !void {
    return appendAdmittedValue(alloc, out, tuple_start, max_bytes, key, value, context, null);
}

fn appendAdmittedValue(alloc: Allocator, out: *std.ArrayList(u8), tuple_start: usize, max_bytes: usize, key: BoundKey, value: Value, context: ?*NumericContext, expression_bytes: ?*usize) !void {
    if (context) |work| try work.charge(1);
    var numeric_budget: NumericBudget = .{ .shared = context };
    var numeric_source: ?NumericKeys.Source = null;
    var range_scratch = std.heap.ArenaAllocator.init(alloc);
    defer range_scratch.deinit();
    var range_bytes: ?[]const u8 = null;
    var enum_bytes: ?[]const u8 = null;
    const encoded_size: usize = switch (value) {
        .enumeration => |atom| block: {
            const record = key.enum_record orelse return error.InvalidRelationalIndexBound;
            if (key.column_type != .enumeration or atom.type_id != record.identity.id or !std.mem.eql(u8, &atom.origin_id, &record.identity.origin_id)) return error.InvalidRelationalIndexBound;
            const label = try record.definition.byId(atom.symbol);
            enum_bytes = label.order_key;
            if (label.order_key.len > max_bytes) return error.RelationalIndexKeyTooLarge;
            break :block 3 + label.order_key.len + std.mem.count(u8, label.order_key, "\x00");
        },
        .range => |range| block: {
            const ranges = @import("../../../../sql/range/value.zig");
            var range_context: ranges.Context = .{ .alloc = range_scratch.allocator(), .parent = context, .max_output_bytes = max_bytes };
            const decoded = try ranges.decodeCanonicalLeaky(&range_context, range.kind, range.bytes);
            range_bytes = try @import("../../../../sql/range/key.zig").encodeAlloc(&range_context, decoded);
            break :block 1 + range_bytes.?.len;
        },
        .numeric => |bytes| blk: {
            numeric_source = try numericSource(bytes, &numeric_budget);
            break :blk 1 + numeric_source.?.encodedSize();
        },
        .null => 1,
        .boolean => 2,
        .string, .blob => |bytes| blk: {
            if (bytes.len > max_bytes) return error.RelationalIndexKeyTooLarge;
            if (context) |work| try work.charge(bytes.len);
            break :blk 3 + bytes.len + std.mem.count(u8, bytes, "\x00");
        },
        .datetime => 17,
        else => 9,
    };
    if (out.items.len - tuple_start +| encoded_size > max_bytes) return error.RelationalIndexKeyTooLarge;
    // Admit the actual physical size once, before allocating output. This
    // covers borrowed expression results and variable-size NUMERIC keys,
    // without decoding numeric coefficients again just to reserve space.
    if (expression_bytes) |budget| {
        if (encoded_size > budget.*) return context.?.limit();
        budget.* -= encoded_size;
    }
    if (value != .numeric) if (context) |work| try work.charge(encoded_size);
    if (value == .null) {
        try out.append(alloc, if (key.nulls_first) @as(u8, 0) else 0xff);
        return;
    }
    switch (value) {
        .null => unreachable,
        .range => |range| if (@import("../../../../sql/range/value.zig").kindFromType(key.column_type) != range.kind) return error.InvalidRelationalIndexBound,
        inline else => |_, tag| if (key.column_type != @field(schema.RelationalColumnType, @tagName(tag))) return error.InvalidRelationalIndexBound,
    }
    if (range_bytes) |bytes| {
        try out.ensureUnusedCapacity(alloc, encoded_size);
        out.appendAssumeCapacity(0x80);
        for (bytes) |byte| out.appendAssumeCapacity(if (key.descending) ~byte else byte);
        return;
    }
    if (numeric_source) |source| {
        try out.ensureUnusedCapacity(alloc, encoded_size);
        const start = out.items.len;
        out.items.len += encoded_size;
        errdefer out.shrinkRetainingCapacity(start);
        out.items[start] = 0x80;
        var writer: std.Io.Writer = .fixed(out.items[start + 1 ..]);
        try source.write(&writer, key.descending, &numeric_budget);
        return;
    }
    try out.append(alloc, 0x80);
    var scalar: [16]u8 = undefined;
    const bytes: []const u8 = switch (value) {
        .enumeration => enum_bytes.?,
        .string => |v| v,
        .blob => |v| v,
        .boolean => |v| blk: {
            scalar[0] = @intFromBool(v);
            break :blk scalar[0..1];
        },
        .datetime => |v| blk: {
            const bits: u128 = @bitCast(v);
            std.mem.writeInt(u128, &scalar, bits ^ (@as(u128, 1) << 127), .big);
            break :blk &scalar;
        },
        .integer => |v| blk: {
            const bits: u64 = @bitCast(v);
            std.mem.writeInt(u64, scalar[0..8], bits ^ (@as(u64, 1) << 63), .big);
            break :blk scalar[0..8];
        },
        .number => |v| blk: {
            if (!std.math.isFinite(v)) return error.InvalidColumnValue;
            const bits: u64 = @bitCast(if (v == 0) @as(f64, 0) else v);
            const ordered = if (bits >> 63 != 0) ~bits else bits ^ (@as(u64, 1) << 63);
            std.mem.writeInt(u64, scalar[0..8], ordered, .big);
            break :blk scalar[0..8];
        },
        .null, .numeric, .range => unreachable,
    };
    if (key.column_type == .string or key.column_type == .blob or key.column_type == .enumeration) {
        try appendVariableScalar(alloc, out, bytes, key.descending, key.fold_ascii);
    } else {
        try out.ensureUnusedCapacity(alloc, bytes.len);
        for (bytes) |byte| out.appendAssumeCapacity(if (key.descending) ~byte else byte);
    }
}

fn appendVariableScalar(alloc: Allocator, out: *std.ArrayList(u8), bytes: []const u8, descending: bool, fold_ascii: bool) !void {
    // Descending reverses the escaped scalar INCLUDING its terminator. Simply
    // complementing raw bytes would leave string prefixes in ascending order.
    const mask: u8 = if (descending) 0xff else 0;
    for (bytes) |raw| {
        const byte = if (fold_ascii) std.ascii.toLower(raw) else raw;
        try out.append(alloc, byte ^ mask);
        if (byte == 0) try out.append(alloc, 0xff ^ mask);
    }
    try out.appendSlice(alloc, &.{ mask, mask });
}

fn testTupleAlloc(alloc: Allocator, plan: TuplePlan, table_schema: schema.TableSchema, cells: []const rows.Cell) !EncodedTuple {
    const encoded_row = try rows.serializeOrdinal(alloc, table_schema.version, table_schema.relational_columns, cells, @splat(0));
    defer alloc.free(encoded_row);
    const view = try rows.ordinalRowView(encoded_row, table_schema, plan.layout);
    return plan.encodeAlloc(alloc, view);
}

test "relational tuple cold projections bind historical ordinals without changing comparison bytes" {
    const alloc = std.testing.allocator;
    const old_columns = [_]schema.RelationalColumn{
        .{ .name = "tenant", .path = "tenant", .column_type = .string },
        .{ .name = "id", .path = "id", .column_type = .integer },
    };
    const new_columns = [_]schema.RelationalColumn{ old_columns[1], old_columns[0] };
    const old = schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &old_columns };
    const current = schema.TableSchema{ .version = 2, .storage_mode = .relational, .relational_columns = &new_columns };
    var old_layout = try rows.PhysicalLayout.init(alloc, old);
    defer old_layout.deinit();
    var layout = try rows.PhysicalLayout.init(alloc, current);
    defer layout.deinit();
    var plan = try TuplePlan.init(alloc, current, &layout, &.{ .{ .column = "tenant", .collation = "ci" }, .{ .column = "id", .direction = .desc } });
    defer plan.deinit();
    var projected = try plan.projectSource(alloc, old, &old_layout);
    defer projected.deinit();
    const old_cells = [_]rows.Cell{
        .{ .ordinal = 0, .path = "tenant", .value_type = .bytes_val, .value = .{ .bytes_val = "Acme\x00" } },
        .{ .ordinal = 1, .path = "id", .value_type = .i64_val, .value = .{ .i64_val = 9007199254740993 } },
    };
    var current_cells = [_]rows.Cell{ old_cells[1], old_cells[0] };
    current_cells[0].ordinal = 0;
    current_cells[1].ordinal = 1;
    var before = try testTupleAlloc(alloc, projected, old, &old_cells);
    defer before.deinit(alloc);
    var after = try testTupleAlloc(alloc, plan, current, &current_cells);
    defer after.deinit(alloc);
    try std.testing.expectEqualSlices(u8, before.bytes, after.bytes);
    try std.testing.expectEqualSlices(u8, &plan.fingerprint, &projected.fingerprint);
    var incompatible_columns = old_columns;
    incompatible_columns[1].column_type = .number;
    var incompatible = old;
    incompatible.relational_columns = &incompatible_columns;
    var incompatible_layout = try rows.PhysicalLayout.init(alloc, incompatible);
    defer incompatible_layout.deinit();
    try std.testing.expectError(error.RelationalIndexColumnTypeMismatch, plan.projectSource(alloc, incompatible, &incompatible_layout));
}

test "relational tuple ordinals preserve exact integer ordering and descending prefixes" {
    const alloc = std.testing.allocator;
    const columns = [_]schema.RelationalColumn{
        .{ .name = "id", .path = "id", .column_type = .integer },
        .{ .name = "label", .path = "label", .column_type = .string },
    };
    const table_schema = schema.TableSchema{ .version = 7, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "id" }});
    defer plan.deinit();
    const values = [_]i64{ std.math.minInt(i64), -9007199254740993, -1, 0, 1, 9007199254740992, 9007199254740993, std.math.maxInt(i64) };
    var previous: ?EncodedTuple = null;
    defer if (previous) |*tuple| tuple.deinit(alloc);
    for (values) |value| {
        var tuple = try testTupleAlloc(alloc, plan, table_schema, &.{.{ .ordinal = 0, .path = "id", .value_type = .i64_val, .value = .{ .i64_val = value } }});
        errdefer tuple.deinit(alloc);
        try std.testing.expect(!tuple.has_null);
        try std.testing.expectEqual(@as(usize, 9), tuple.bytes.len);
        try std.testing.expectEqual(tuple.bytes.len, try plan.prefixLen(tuple.bytes));
        if (previous) |*old| {
            try std.testing.expect(std.mem.lessThan(u8, old.bytes, tuple.bytes));
            old.deinit(alloc);
        }
        previous = tuple;
    }

    var desc = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "label", .direction = .desc }});
    defer desc.deinit();
    var prefix = try testTupleAlloc(alloc, desc, table_schema, &.{.{ .ordinal = 1, .path = "label", .value_type = .bytes_val, .value = .{ .bytes_val = "a" } }});
    defer prefix.deinit(alloc);
    var longer = try testTupleAlloc(alloc, desc, table_schema, &.{.{ .ordinal = 1, .path = "label", .value_type = .bytes_val, .value = .{ .bytes_val = "a\x00b" } }});
    defer longer.deinit(alloc);
    try std.testing.expect(std.mem.lessThan(u8, longer.bytes, prefix.bytes));
}

test "relational tuple nulls and collation retain uniqueness semantics" {
    const alloc = std.testing.allocator;
    const columns = [_]schema.RelationalColumn{.{ .name = "name", .path = "name", .column_type = .string, .allows_null = true }};
    const table_schema = schema.TableSchema{ .version = 7, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    inline for (.{ indexes.RelationalIndexKeyDirection.asc, .desc }) |direction| {
        inline for (.{ indexes.RelationalIndexKeyNulls.default, .first, .last }) |nulls| {
            var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "name", .collation = "ci", .direction = direction, .nulls = nulls }});
            defer plan.deinit();
            var missing = try testTupleAlloc(alloc, plan, table_schema, &.{});
            defer missing.deinit(alloc);
            var explicit_null = try testTupleAlloc(alloc, plan, table_schema, &.{.{ .ordinal = 0, .path = "name", .is_null = true, .value_type = .bytes_val, .value = .{ .bytes_val = "" } }});
            defer explicit_null.deinit(alloc);
            var upper = try testTupleAlloc(alloc, plan, table_schema, &.{.{ .ordinal = 0, .path = "name", .value_type = .bytes_val, .value = .{ .bytes_val = "Alpha" } }});
            defer upper.deinit(alloc);
            var lower = try testTupleAlloc(alloc, plan, table_schema, &.{.{ .ordinal = 0, .path = "name", .value_type = .bytes_val, .value = .{ .bytes_val = "alpha" } }});
            defer lower.deinit(alloc);
            try std.testing.expect(missing.has_null and explicit_null.has_null and !upper.has_null);
            try std.testing.expectEqualSlices(u8, missing.bytes, explicit_null.bytes);
            try std.testing.expectEqualSlices(u8, upper.bytes, lower.bytes);
            const first = nulls == .first or (nulls == .default and direction == .desc);
            try std.testing.expectEqual(first, std.mem.lessThan(u8, missing.bytes, upper.bytes));
        }
    }
}

test "relational tuple composite keys preserve component order and leading prefixes" {
    const alloc = std.testing.allocator;
    // Physical column order deliberately differs from index component order.
    const columns = [_]schema.RelationalColumn{
        .{ .name = "created_at", .path = "created_at", .column_type = .datetime, .allows_null = true },
        .{ .name = "label", .path = "label", .column_type = .string },
        .{ .name = "tenant_id", .path = "tenant_id", .column_type = .integer },
    };
    const table_schema = schema.TableSchema{ .version = 7, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{
        .{ .column = "tenant_id" },
        .{ .column = "created_at", .direction = .desc, .nulls = .last },
        .{ .column = "label", .collation = "ci" },
    });
    defer plan.deinit();
    var leading = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "tenant_id" }});
    defer leading.deinit();
    const Fixture = struct { tenant: i64, timestamp: ?u64, label: []const u8 };
    const fixtures = [_]Fixture{
        .{ .tenant = 1, .timestamp = 30, .label = "A" },
        .{ .tenant = 1, .timestamp = 30, .label = "a" }, // Same composite equality key.
        .{ .tenant = 1, .timestamp = 30, .label = "a\x00b" },
        .{ .tenant = 1, .timestamp = 20, .label = "z" },
        .{ .tenant = 1, .timestamp = null, .label = "b" },
        .{ .tenant = 2, .timestamp = 50, .label = "a" },
    };
    var previous: ?EncodedTuple = null;
    defer if (previous) |*tuple| tuple.deinit(alloc);
    for (fixtures, 0..) |fixture, i| {
        const cells = [_]rows.Cell{
            .{ .ordinal = 0, .path = "created_at", .is_null = fixture.timestamp == null, .value_type = .u64_val, .value = .{ .u64_val = fixture.timestamp orelse 0 } },
            .{ .ordinal = 1, .path = "label", .value_type = .bytes_val, .value = .{ .bytes_val = fixture.label } },
            .{ .ordinal = 2, .path = "tenant_id", .value_type = .i64_val, .value = .{ .i64_val = fixture.tenant } },
        };
        var tuple = try testTupleAlloc(alloc, plan, table_schema, &cells);
        errdefer tuple.deinit(alloc);
        try std.testing.expectEqual(fixture.timestamp == null, tuple.has_null);
        var prefix = try testTupleAlloc(alloc, leading, table_schema, &cells);
        defer prefix.deinit(alloc);
        try std.testing.expect(std.mem.startsWith(u8, tuple.bytes, prefix.bytes));
        const suffixed = try std.mem.concat(alloc, u8, &.{ tuple.bytes, "document-identity" });
        defer alloc.free(suffixed);
        try std.testing.expectEqual(tuple.bytes.len, try plan.prefixLen(suffixed));
        for (0..tuple.bytes.len) |len| {
            try std.testing.expectError(error.InvalidRelationalIndexKey, plan.prefixLen(tuple.bytes[0..len]));
        }
        if (previous) |*old| {
            if (i == 1) {
                try std.testing.expectEqualSlices(u8, old.bytes, tuple.bytes);
            } else {
                try std.testing.expect(std.mem.lessThan(u8, old.bytes, tuple.bytes));
            }
            old.deinit(alloc);
        }
        previous = tuple;
    }
}

test "relational tuple composite variable keys do not alias across component boundaries" {
    const alloc = std.testing.allocator;
    const columns = [_]schema.RelationalColumn{
        .{ .name = "first", .path = "first", .column_type = .string },
        .{ .name = "second", .path = "second", .column_type = .string },
    };
    const table_schema = schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    inline for (.{ indexes.RelationalIndexKeyDirection.asc, .desc }) |direction| {
        var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{
            .{ .column = "first", .direction = direction },
            .{ .column = "second" },
        });
        defer plan.deinit();
        const pairs = [_][2][]const u8{ .{ "a", "bc" }, .{ "ab", "c" }, .{ "a\x00", "b" }, .{ "a", "\x00b" } };
        var tuples: [pairs.len]EncodedTuple = undefined;
        var initialized: usize = 0;
        defer for (tuples[0..initialized]) |*tuple| tuple.deinit(alloc);
        for (pairs, &tuples) |pair, *tuple| {
            tuple.* = try testTupleAlloc(alloc, plan, table_schema, &.{
                .{ .ordinal = 0, .path = "first", .value_type = .bytes_val, .value = .{ .bytes_val = pair[0] } },
                .{ .ordinal = 1, .path = "second", .value_type = .bytes_val, .value = .{ .bytes_val = pair[1] } },
            });
            initialized += 1;
        }
        for (tuples, 0..) |tuple, i| {
            try std.testing.expectEqual(tuple.bytes.len, try plan.prefixLen(tuple.bytes));
            for (tuples[i + 1 ..]) |other| {
                try std.testing.expect(!std.mem.eql(u8, tuple.bytes, other.bytes));
            }
        }
        try std.testing.expectEqual(direction == .asc, std.mem.lessThan(u8, tuples[0].bytes, tuples[1].bytes));
    }
}

test "relational tuple plans reject unsupported keys and foreign epochs" {
    const alloc = std.testing.allocator;
    const columns = [_]schema.RelationalColumn{.{ .name = "n", .path = "n", .column_type = .number }};
    const table_schema = schema.TableSchema{ .version = 7, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    try std.testing.expectError(error.RelationalIndexColumnNotFound, TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "missing" }}));
    try std.testing.expectError(error.UnsupportedRelationalIndexCollation, TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "n", .collation = "ci" }}));
    var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "n" }});
    defer plan.deinit();
    var positive_zero = try testTupleAlloc(alloc, plan, table_schema, &.{.{ .ordinal = 0, .path = "n", .value_type = .f64_val, .value = .{ .f64_val = 0.0 } }});
    defer positive_zero.deinit(alloc);
    var negative_zero = try testTupleAlloc(alloc, plan, table_schema, &.{.{ .ordinal = 0, .path = "n", .value_type = .f64_val, .value = .{ .f64_val = -0.0 } }});
    defer negative_zero.deinit(alloc);
    try std.testing.expectEqualSlices(u8, positive_zero.bytes, negative_zero.bytes);
    var other_layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer other_layout.deinit();
    const encoded_row = try rows.serializeOrdinal(alloc, table_schema.version, &columns, &.{}, @splat(0));
    defer alloc.free(encoded_row);
    const foreign = try rows.ordinalRowView(encoded_row, table_schema, &other_layout);
    var output = std.ArrayList(u8).empty;
    defer output.deinit(alloc);
    try output.appendSlice(alloc, "existing-prefix");
    try std.testing.expectError(error.RelationalRowSchemaMismatch, plan.append(alloc, &output, foreign));
    try std.testing.expectEqualStrings("existing-prefix", output.items);
}

test "relational tuple variable components frame arbitrary binary prefixes" {
    const alloc = std.testing.allocator;
    const columns = [_]schema.RelationalColumn{.{ .name = "b", .path = "b", .column_type = .blob }};
    const table_schema = schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    const values = [_][]const u8{ "", "\x00", "\x00\x00", "\x00a", "a", "a\x00", "a\xff", "\xff" };
    inline for (.{ indexes.RelationalIndexKeyDirection.asc, .desc }) |direction| {
        var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "b", .direction = direction }});
        defer plan.deinit();
        var previous: ?EncodedTuple = null;
        defer if (previous) |*tuple| tuple.deinit(alloc);
        for (values) |value| {
            // Exercise binary framing independently of the public row codec,
            // which currently requires UTF-8 for JSON-facing byte columns.
            var encoded = std.ArrayList(u8).empty;
            defer encoded.deinit(alloc);
            try encoded.append(alloc, 0x80);
            try appendVariableScalar(alloc, &encoded, value, direction == .desc, false);
            var tuple = EncodedTuple{ .bytes = try encoded.toOwnedSlice(alloc), .has_null = false };
            errdefer tuple.deinit(alloc);
            try std.testing.expectEqual(tuple.bytes.len, try plan.prefixLen(tuple.bytes));
            const suffixed = try std.mem.concat(alloc, u8, &.{ tuple.bytes, "document-identity" });
            defer alloc.free(suffixed);
            try std.testing.expectEqual(tuple.bytes.len, try plan.prefixLen(suffixed));
            for (0..tuple.bytes.len) |len| {
                try std.testing.expectError(error.InvalidRelationalIndexKey, plan.prefixLen(tuple.bytes[0..len]));
            }
            if (previous) |*old| {
                try std.testing.expectEqual(direction == .asc, std.mem.lessThan(u8, old.bytes, tuple.bytes));
                old.deinit(alloc);
            }
            previous = tuple;
        }
    }
}

fn testTupleAllocation(alloc: Allocator) !void {
    const columns = [_]schema.RelationalColumn{.{ .name = "n", .path = "n", .column_type = .integer }};
    const table_schema = schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "n" }});
    defer plan.deinit();
    var tuple = try testTupleAlloc(alloc, plan, table_schema, &.{.{ .ordinal = 0, .path = "n", .value_type = .i64_val, .value = .{ .i64_val = 9007199254740993 } }});
    defer tuple.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 9), tuple.bytes.len);
}

test "relational tuple preparation cleans up every allocation failure" {
    try testTupleAllocation(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testTupleAllocation, .{});
}

test "relational tuple wide row allocation benchmark and append rollback" {
    const alloc = std.testing.allocator;
    const columns = [_]schema.RelationalColumn{
        .{ .name = "id", .path = "id", .column_type = .integer },
        .{ .name = "payload", .path = "payload", .column_type = .string },
    };
    const table_schema = schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try rows.PhysicalLayout.init(alloc, table_schema);
    defer layout.deinit();
    var plan = try TuplePlan.init(alloc, table_schema, &layout, &.{.{ .column = "id" }});
    defer plan.deinit();
    const payload = try alloc.alloc(u8, 64 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    const encoded_row = try rows.serializeOrdinal(alloc, table_schema.version, &columns, &.{
        .{ .ordinal = 0, .path = "id", .value_type = .i64_val, .value = .{ .i64_val = 9007199254740993 } },
        .{ .ordinal = 1, .path = "payload", .value_type = .bytes_val, .value = .{ .bytes_val = payload } },
    }, @splat(0));
    defer alloc.free(encoded_row);
    const view = try rows.ordinalRowView(encoded_row, table_schema, &layout);
    var output = std.ArrayList(u8).empty;
    defer output.deinit(alloc);
    try output.ensureTotalCapacity(alloc, 32);
    var no_alloc = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0, .resize_fail_index = 0 });
    var materialization_alloc = std.testing.FailingAllocator.init(alloc, .{});
    const iterations: usize = 200;
    for (0..iterations) |_| {
        output.clearRetainingCapacity();
        try std.testing.expect(!(try plan.append(no_alloc.allocator(), &output, view)));
        try std.testing.expectEqual(@as(usize, 9), output.items.len);
        // A control for the full-row materialization/parsing that the old
        // extraction boundary would require. This is NOT an end-to-end write
        // benchmark, and no latency threshold is asserted in CI.
        const json = try view.reconstructValueAlloc(materialization_alloc.allocator());
        defer materialization_alloc.allocator().free(json);
        var parsed = try std.json.parseFromSlice(std.json.Value, materialization_alloc.allocator(), json, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(i64, 9007199254740993), parsed.value.object.get("id").?.integer);
    }
    try std.testing.expectEqual(@as(usize, 0), no_alloc.allocations);
    try std.testing.expectEqual(materialization_alloc.allocated_bytes, materialization_alloc.freed_bytes);
    std.debug.print("\nrelational tuple: rows={d} payload_bytes={d} key_bytes=9 ordinal_allocated_bytes=0 materialize_parse_allocated_bytes={d}\n", .{
        iterations, payload.len, materialization_alloc.allocated_bytes,
    });

    var wide_plan = try TuplePlan.init(alloc, table_schema, &layout, &.{ .{ .column = "id" }, .{ .column = "payload" } });
    defer wide_plan.deinit();
    output.clearRetainingCapacity();
    try output.appendSlice(alloc, "existing-prefix");
    try std.testing.expectError(error.OutOfMemory, wide_plan.append(no_alloc.allocator(), &output, view));
    try std.testing.expectEqualStrings("existing-prefix", output.items);
}

test "relational index system SQL tuples bind precise direct and expression domains across cold sources" {
    const alloc = std.testing.allocator;
    const old: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer, .sql_element_type = .int16 }} };
    const current: schema.TableSchema = .{ .version = 2, .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer, .sql_element_type = .int32 }} };
    var old_layout = try rows.PhysicalLayout.init(alloc, old);
    defer old_layout.deinit();
    var current_layout = try rows.PhysicalLayout.init(alloc, current);
    defer current_layout.deinit();
    for ([_]indexes.RelationalIndexKey{
        .{ .column = "n" },
        .{ .expression_json = "{\"op\":\"column\",\"column\":\"n\"}", .result_type = .integer },
    }) |definition| {
        var before = try TuplePlan.init(alloc, old, &old_layout, &.{definition});
        defer before.deinit();
        var after = try TuplePlan.init(alloc, current, &current_layout, &.{definition});
        defer after.deinit();
        try std.testing.expect(!std.mem.eql(u8, &before.fingerprint, &after.fingerprint));
        try std.testing.expect(!before.sameEqualityKey(0, after, 0));
        try std.testing.expectError(error.RelationalIndexColumnTypeMismatch, after.projectSource(alloc, old, &old_layout));
        var same = try after.projectSource(alloc, current, &current_layout);
        defer same.deinit();
        try std.testing.expectEqualSlices(u8, &same.fingerprint, &after.fingerprint);
        const cells = [_]rows.Cell{.{ .ordinal = 0, .path = "n", .value_type = .i64_val, .value = .{ .i64_val = 7 } }};
        var old_tuple = try testTupleAlloc(alloc, before, old, &cells);
        defer old_tuple.deinit(alloc);
        var new_tuple = try testTupleAlloc(alloc, after, current, &cells);
        defer new_tuple.deinit(alloc);
        try std.testing.expectEqualSlices(u8, old_tuple.bytes, new_tuple.bytes);
    }
}

test "relational index system array dependent scalar keys share cold dictionary and pinned row bytes" {
    const a = std.testing.allocator;
    const sources = @import("../../../rowsource/types.zig");
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_array_expressions = true, .relational_columns = &.{
        .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .int64 },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{.{ .expression_json = "{\"op\":\"is_null\",\"args\":[{\"op\":\"column\",\"column\":\"a\"}]}", .result_type = .boolean }});
    defer plan.deinit();
    try std.testing.expectError(error.UnsupportedRelationalIndexColumn, TuplePlan.init(a, table, &layout, &.{.{ .column = "a" }}));
    const empty: []const u8 = &.{ 1, 0, 0, 0, 0, 0, 0, 0 };
    const batch: sources.ColumnBatch = .{
        .snapshot = .{ .table_id = "arrays", .snapshot_id = "one" },
        .row_refs = &.{ .{ .relational_key = "one" }, .{ .relational_key = "two" } },
        .columns = &.{.{ .name = "a", .nulls = .{ .bytes = &.{ 0, 1 } }, .values = .{ .dictionary_bytes = .{
            .values = &.{empty},
            .indices = &.{ 0, std.math.maxInt(u32) },
        } } }},
    };
    var bound = try plan.bindBatch(a, batch);
    defer bound.deinit();
    var actual: std.ArrayList(u8) = .empty;
    defer actual.deinit(a);
    for (0..2) |i| {
        actual.clearRetainingCapacity();
        try std.testing.expect(!try bound.append(a, &actual, i));
        const cells = [_]rows.Cell{.{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = .int64, .is_null = i == 1, .value = .{ .bytes_val = empty } }};
        var expected = try testTupleAlloc(a, plan, table, &cells);
        defer expected.deinit(a);
        try std.testing.expectEqualSlices(u8, expected.bytes, actual.items);
    }
}

test "relational index system JSON dependent scalar keys share projected and pinned row semantics" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            const sources = @import("../../../rowsource/types.zig");
            const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_jsonb_display = true, .requires_json_expressions = true, .relational_columns = &.{
                .{ .name = "j", .path = "j", .column_type = .json, .is_json = true, .json_kind = .any },
                .{ .name = "unused", .path = "unused", .column_type = .json, .is_json = true, .json_kind = .any },
            } };
            var layout = try rows.PhysicalLayout.init(a, table);
            defer layout.deinit();
            var plan = try TuplePlan.init(a, table, &layout, &.{
                .{ .expression_json = "{\"op\":\"jsonb_extract_path_text\",\"args\":[{\"op\":\"column\",\"column\":\"j\"},{\"op\":\"literal\",\"type\":\"string\",\"value\":\"n\"}]}", .result_type = .string },
                .{ .expression_json = "{\"op\":\"jsonb_typeof\",\"args\":[{\"op\":\"column\",\"column\":\"j\"}]}", .result_type = .string },
                .{ .expression_json = "{\"op\":\"jsonb_array_length\",\"args\":[{\"op\":\"jsonb_extract_path\",\"args\":[{\"op\":\"column\",\"column\":\"j\"},{\"op\":\"literal\",\"type\":\"string\",\"value\":\"a\"}]}]}", .result_type = .integer },
            });
            defer plan.deinit();
            if (TuplePlan.init(a, table, &layout, &.{.{ .column = "j" }})) |result| {
                var unexpected = result;
                unexpected.deinit();
                return error.TestUnexpectedResult;
            } else |err| if (err != error.UnsupportedRelationalIndexColumn) return err;
            const payloads: []const []const u8 = &.{ "{\"n\":1.20,\"a\":[null,true]}", "null", "ignored SQL NULL", "{\"n\":-0.00,\"a\":[]}" };
            for (0..3) |representation| {
                const vector: sources.ColumnValues = switch (representation) {
                    0 => .{ .json = payloads },
                    1 => .{ .bytes = payloads },
                    else => .{ .dictionary_bytes = .{ .values = &.{ payloads[0], payloads[1], payloads[3] }, .indices = &.{ 0, 1, std.math.maxInt(u32), 2 } } },
                };
                const batch: sources.ColumnBatch = .{
                    .snapshot = .{ .table_id = "json", .snapshot_id = "one" },
                    .row_refs = &.{ .{ .relational_key = "one" }, .{ .relational_key = "two" }, .{ .relational_key = "three" }, .{ .relational_key = "four" } },
                    .columns = &.{
                        .{ .name = "unused", .values = .{ .json = &.{ "invalid", "invalid", "invalid", "invalid" } } },
                        .{ .name = "j", .nulls = .{ .bytes = &.{ 0, 0, 1, 0 } }, .values = vector },
                    },
                };
                inline for (.{ false, true }) |external| {
                    var bound = try if (external) plan.bindExternalBatch(a, batch) else plan.bindBatch(a, batch);
                    defer bound.deinit();
                    var out: std.ArrayList(u8) = .empty;
                    defer out.deinit(a);
                    for (0..4) |i| {
                        out.clearRetainingCapacity();
                        const actual_null = try bound.append(a, &out, i);
                        var parsed = try std.json.parseFromSlice(std.json.Value, a, if (i == 2) "null" else payloads[i], .{ .parse_numbers = false });
                        defer parsed.deinit();
                        const canonical = try @import("../../document_content_hash.zig").canonicalJsonStorageValueAlloc(a, parsed.value);
                        defer a.free(canonical);
                        const cells = [_]rows.Cell{.{ .ordinal = 0, .path = "j", .is_json = true, .value_type = .bytes_val, .is_null = i == 2, .value = .{ .bytes_val = canonical } }};
                        const encoded = try rows.serializePreparedOrdinalWithLayout(a, table.version, table.relational_columns, &cells, @splat(0), &layout);
                        defer a.free(encoded);
                        var expected = try plan.encodeAlloc(a, try rows.ordinalRowView(encoded, table, &layout));
                        defer expected.deinit(a);
                        try std.testing.expectEqual(expected.has_null, actual_null);
                        try std.testing.expectEqualSlices(u8, expected.bytes, out.items);
                    }
                }
            }
        }
    };
    try Fixture.run(std.testing.allocator);
    var stable = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Fixture.run, .{});
}

test "relational index system projected JSON keys share sticky work cancellation and memory admission" {
    const a = std.testing.allocator;
    const sources = @import("../../../rowsource/types.zig");
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_jsonb_display = true, .requires_json_expressions = true, .relational_columns = &.{
        .{ .name = "j", .path = "j", .column_type = .json, .is_json = true, .json_kind = .any },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{
        .{ .expression_json = "{\"op\":\"jsonb_extract_path_text\",\"args\":[{\"op\":\"column\",\"column\":\"j\"},{\"op\":\"literal\",\"type\":\"string\",\"value\":\"n\"}]}", .result_type = .string },
        .{ .expression_json = "{\"op\":\"jsonb_typeof\",\"args\":[{\"op\":\"column\",\"column\":\"j\"}]}", .result_type = .string },
    });
    defer plan.deinit();
    const text: [1024]u8 = @splat('x');
    const payload = "{\"n\":\"" ++ text ++ "\"}";
    const batch: sources.ColumnBatch = .{
        .snapshot = .{ .table_id = "json", .snapshot_id = "faults" },
        .row_refs = &.{ .{ .relational_key = "valid" }, .{ .relational_key = "invalid" } },
        .columns = &.{.{ .name = "j", .values = .{ .json = &.{ payload, "invalid" } } }},
    };
    var bound = try plan.bindBatch(a, batch);
    defer bound.deinit();
    const Control = struct {
        polls: usize = 0,
        fail_at: usize = std.math.maxInt(usize),
        fn poll(raw: ?*anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.polls += 1;
            if (self.polls == self.fail_at) return error.Canceled;
        }
    };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.ensureTotalCapacity(a, 4096);
    try out.appendSlice(a, "keep");
    var polls: usize = 0;
    var used: usize = 0;
    var work: u64 = 0;
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        var control: Control = .{};
        execution.numeric.checkpoint = Control.poll;
        execution.numeric.ptr = &control;
        try std.testing.expect(!try bound.appendWithExecution(a, &out, 0, &execution));
        polls = control.polls;
        used = expressions.max_allocated_bytes - bytes;
        work = 8 * 1024 * 1024 - execution.numeric.remaining;
        try std.testing.expect(polls > 2);
        try std.testing.expect(used > text.len);
    }
    out.shrinkRetainingCapacity(4);
    for (1..polls + 1) |cut| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        var control: Control = .{ .fail_at = cut };
        execution.numeric.checkpoint = Control.poll;
        execution.numeric.ptr = &control;
        try std.testing.expectError(error.Canceled, bound.appendWithExecution(a, &out, 0, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
        execution.numeric.checkpoint = null;
        try std.testing.expectError(error.Canceled, bound.appendWithExecution(a, &out, 1, &execution));
    }
    for ([_]bool{ false, true }) |memory| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = if (memory) used - 1 else expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        if (!memory) execution.numeric.remaining = work - 1;
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, bound.appendWithExecution(a, &out, 0, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, bound.appendWithExecution(a, &out, 1, &execution));
    }
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        try std.testing.expectError(error.InvalidRelationalExpressionInput, bound.appendWithExecution(a, &out, 1, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
    }
}

test "relational tuple definition identity tracks semantics instead of epoch placement" {
    const alloc = std.testing.allocator;
    const columns = [_]schema.RelationalColumn{
        .{ .name = "id", .path = "id", .column_type = .integer },
        .{ .name = "label", .path = "label", .column_type = .string },
    };
    const reordered = [_]schema.RelationalColumn{ columns[1], columns[0] };
    const a = schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    const b = schema.TableSchema{ .version = 2, .storage_mode = .relational, .relational_columns = &reordered };
    var layout_a = try rows.PhysicalLayout.init(alloc, a);
    defer layout_a.deinit();
    var layout_b = try rows.PhysicalLayout.init(alloc, b);
    defer layout_b.deinit();
    var left = try TuplePlan.init(alloc, a, &layout_a, &.{.{ .column = "label", .collation = "ci" }});
    defer left.deinit();
    var right = try TuplePlan.init(alloc, b, &layout_b, &.{.{ .column = "label", .collation = "antfly.case_insensitive", .nulls = .last }});
    defer right.deinit();
    try std.testing.expectEqualSlices(u8, &left.fingerprint, &right.fingerprint);
    var different = try TuplePlan.init(alloc, a, &layout_a, &.{.{ .column = "label", .collation = "C" }});
    defer different.deinit();
    try std.testing.expect(!std.mem.eql(u8, &left.fingerprint, &different.fingerprint));
    var descending = try TuplePlan.init(alloc, a, &layout_a, &.{.{ .column = "label", .collation = "ci", .direction = .desc }});
    defer descending.deinit();
    try std.testing.expect(!std.mem.eql(u8, &left.fingerprint, &descending.fingerprint));
    var nullable_first = try TuplePlan.init(alloc, a, &layout_a, &.{.{ .column = "label", .collation = "ci", .nulls = .first }});
    defer nullable_first.deinit();
    try std.testing.expect(!std.mem.eql(u8, &left.fingerprint, &nullable_first.fingerprint));
}

test "external lake relational index signed datetime bounds preserve epoch ordering and full local domain" {
    const a = std.testing.allocator;
    const definition = schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "ts", .path = "ts", .column_type = .datetime, .allows_null = true }} };
    var layout = try rows.PhysicalLayout.init(a, definition);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, definition, &layout, &.{.{ .column = "ts" }});
    defer plan.deinit();
    var previous: ?[]u8 = null;
    defer if (previous) |key| a.free(key);
    for ([_]i128{ -1000000000, -1, 0, 1, std.math.maxInt(u64) }) |ns| {
        var encoded: std.ArrayList(u8) = .empty;
        defer encoded.deinit(a);
        _ = try plan.appendValues(a, &encoded, &.{.{ .datetime = ns }});
        try std.testing.expectEqual(@as(usize, 17), encoded.items.len);
        try encoded.appendSlice(a, "document suffix");
        try std.testing.expectEqual(@as(usize, 17), try plan.prefixLen(encoded.items));
        encoded.shrinkRetainingCapacity(17);
        if (previous) |key| {
            try std.testing.expectEqual(std.math.Order.lt, std.mem.order(u8, key, encoded.items));
            a.free(key);
            previous = null;
        }
        previous = try a.dupe(u8, encoded.items);
    }
}

test "relational index system shared tuple admission preserves prefixes on late quota and cancellation" {
    const a = std.testing.allocator;
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{
        .{ .name = "tenant", .path = "tenant", .column_type = .integer },
        .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{ .{ .column = "tenant" }, .{ .column = "n" } });
    defer plan.deinit();
    const number = try @import("../../../../sql/numeric/storage.zig").encodeJsonAlloc(a, .{ .string = "12345.6789" });
    defer a.free(number);
    const values = [_]Value{ .{ .integer = 7 }, .{ .numeric = number } };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.appendSlice(a, "keep");
    var context: NumericContext = .{ .alloc = a };
    try std.testing.expect(!try plan.appendValuesWithContext(a, &out, &values, &context));
    const work = 8 * 1024 * 1024 - context.remaining;
    try std.testing.expect(work > 1);
    out.shrinkRetainingCapacity(4);
    context = .{ .alloc = a, .remaining = work - 1 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, plan.appendValuesWithContext(a, &out, &values, &context));
    try std.testing.expectEqualStrings("keep", out.items);
    context.remaining = 8 * 1024 * 1024;
    try std.testing.expectError(error.SqlProgramLimitExceeded, plan.appendValuesWithContext(a, &out, &values, &context));
    const Cancel = struct {
        fn poll(_: ?*anyopaque) anyerror!void {
            return error.Canceled;
        }
    };
    context = .{ .alloc = a, .checkpoint = Cancel.poll };
    try std.testing.expectError(error.Canceled, plan.appendValuesWithContext(a, &out, &values, &context));
    try std.testing.expectEqualStrings("keep", out.items);
    context.checkpoint = null;
    try std.testing.expectError(error.Canceled, plan.appendValuesWithContext(a, &out, &values, &context));
}

test "relational index system composite expressions share physical and batch execution admission" {
    const a = std.testing.allocator;
    const sources = @import("../../../rowsource/types.zig");
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{
        .{ .name = "n", .path = "n", .column_type = .integer },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{
        .{ .column = "n" },
        .{ .expression_json = "{\"op\":\"column\",\"column\":\"n\"}", .result_type = .integer },
        .{ .expression_json = "{\"op\":\"add\",\"args\":[{\"op\":\"column\",\"column\":\"n\"},{\"op\":\"literal\",\"type\":\"integer\",\"value\":1}]}", .result_type = .integer },
    });
    defer plan.deinit();
    const encoded = try rows.serializeOrdinal(a, table.version, table.relational_columns, &.{
        .{ .ordinal = 0, .path = "n", .value_type = .i64_val, .value = .{ .i64_val = 7 } },
    }, @splat(0));
    defer a.free(encoded);
    const physical = try rows.ordinalRowView(encoded, table, &layout);
    const batch: sources.ColumnBatch = .{
        .snapshot = .{ .table_id = "numbers", .snapshot_id = "one" },
        .row_refs = &.{.{ .relational_key = "one" }},
        .columns = &.{.{ .name = "n", .values = .{ .i64 = &.{7} } }},
    };
    var bound = try plan.bindBatch(a, batch);
    defer bound.deinit();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.ensureTotalCapacity(a, 64);
    var expected: ?[]u8 = null;
    defer if (expected) |bytes| a.free(bytes);
    inline for (.{ false, true }) |columnar| {
        out.clearRetainingCapacity();
        try out.appendSlice(a, "keep");
        var bytes: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(std.testing.failing_allocator, &bytes);
        try std.testing.expect(!try if (columnar)
            bound.appendWithExecution(a, &out, 0, &execution)
        else
            plan.appendWithExecution(a, &out, physical, &execution));
        const work = 8 * 1024 * 1024 - execution.numeric.remaining;
        try std.testing.expect(work > 20);
        if (expected) |key| {
            try std.testing.expectEqualSlices(u8, key, out.items);
        } else expected = try a.dupe(u8, out.items);
        // Every work cut, including a late component or output encoding, must
        // roll back the whole tuple and preserve the same sticky owner failure.
        for (0..work) |cut| {
            out.shrinkRetainingCapacity(4);
            bytes = expressions.max_allocated_bytes;
            execution = expressions.Execution.init(std.testing.failing_allocator, &bytes);
            execution.numeric.remaining = cut;
            try std.testing.expectError(error.RelationalExpressionBudgetExceeded, if (columnar)
                bound.appendWithExecution(a, &out, 0, &execution)
            else
                plan.appendWithExecution(a, &out, physical, &execution));
            try std.testing.expectEqualStrings("keep", out.items);
            execution.numeric.remaining = 8 * 1024 * 1024;
            try std.testing.expectError(error.RelationalExpressionBudgetExceeded, if (columnar)
                bound.appendWithExecution(a, &out, 0, &execution)
            else
                plan.appendWithExecution(a, &out, physical, &execution));
        }
        bytes = 17; // Two expression components require 18 output bytes.
        execution = expressions.Execution.init(std.testing.failing_allocator, &bytes);
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, if (columnar)
            bound.appendWithExecution(a, &out, 0, &execution)
        else
            plan.appendWithExecution(a, &out, physical, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
        bytes = expressions.max_allocated_bytes;
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, execution.charge(0));
    }
}

test "relational index system numeric expression keys admit exact physical size without coefficient allocation" {
    const a = std.testing.allocator;
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{
        .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{
        .{ .expression_json = "{\"op\":\"column\",\"column\":\"n\"}", .result_type = .numeric },
    });
    defer plan.deinit();
    const wire = try @import("../../../../sql/numeric/storage.zig").encodeJsonAlloc(a, .{ .string = "1234567890123456789012345678901234567890.2500" });
    defer a.free(wire);
    const encoded = try rows.serializeOrdinal(a, table.version, table.relational_columns, &.{
        .{ .ordinal = 0, .path = "n", .value_type = .bytes_val, .is_numeric = true, .value = .{ .bytes_val = wire } },
    }, @splat(0));
    defer a.free(encoded);
    const physical = try rows.ordinalRowView(encoded, table, &layout);
    const sources = @import("../../../rowsource/types.zig");
    const batch: sources.ColumnBatch = .{
        .snapshot = .{ .table_id = "numbers", .snapshot_id = "canonical" },
        .row_refs = &.{.{ .relational_key = "one" }},
        .columns = &.{.{ .name = "n", .values = .{ .bytes = &.{wire} } }},
    };
    var bound = try plan.bindBatch(a, batch);
    defer bound.deinit();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.ensureTotalCapacity(a, 128);
    var context: NumericContext = .{ .alloc = std.testing.failing_allocator };
    const source = try @import("../../../../sql/numeric/key.zig").prepareStored(&context, wire);
    const size = source.encodedSize() + 1;
    try std.testing.expect(size > 9);
    inline for (.{ false, true }) |columnar| {
        out.clearRetainingCapacity();
        var bytes = size;
        var execution = expressions.Execution.init(std.testing.failing_allocator, &bytes);
        try std.testing.expect(!try if (columnar)
            bound.appendWithExecution(a, &out, 0, &execution)
        else
            plan.appendWithExecution(a, &out, physical, &execution));
        try std.testing.expectEqual(size, out.items.len);
        try std.testing.expectEqual(@as(usize, 0), bytes);
        out.clearRetainingCapacity();
        try out.appendSlice(a, "keep");
        bytes = size - 1;
        execution = expressions.Execution.init(std.testing.failing_allocator, &bytes);
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, if (columnar)
            bound.appendWithExecution(a, &out, 0, &execution)
        else
            plan.appendWithExecution(a, &out, physical, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
    }
}

test "relational index system external numeric tuple admission includes conversion and retained capacity" {
    const a = std.testing.allocator;
    const sources = @import("../../../rowsource/types.zig");
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{
        .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{.{ .column = "n" }});
    defer plan.deinit();
    const text: [1024]u8 = @splat('7');
    const batch: sources.ColumnBatch = .{
        .snapshot = .{ .table_id = "numbers", .snapshot_id = "external" },
        .row_refs = &.{.{ .relational_key = "one" }},
        .columns = &.{.{ .name = "n", .values = .{ .bytes = &.{&text} } }},
    };
    var bound = try plan.bindExternalBatch(a, batch);
    defer bound.deinit();
    const Control = struct {
        polls: usize = 0,
        fail_at: usize = std.math.maxInt(usize),
        fn poll(raw: ?*anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.polls += 1;
            if (self.polls == self.fail_at) return error.Canceled;
        }
    };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.ensureTotalCapacity(a, 1024);
    try out.appendSlice(a, "keep");
    var polls: usize = 0;
    var used: usize = 0;
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        var control: Control = .{};
        execution.numeric.checkpoint = Control.poll;
        execution.numeric.ptr = &control;
        try std.testing.expect(!try bound.appendWithExecution(a, &out, 0, &execution));
        polls = control.polls;
        used = expressions.max_allocated_bytes - bytes;
        try std.testing.expect(polls > 2);
        try std.testing.expect(used > text.len);
    }
    out.shrinkRetainingCapacity(4);
    // External decimal parsing cannot escape the row's cancellation owner.
    for (1..polls + 1) |cut| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        var control: Control = .{ .fail_at = cut };
        execution.numeric.checkpoint = Control.poll;
        execution.numeric.ptr = &control;
        try std.testing.expectError(error.Canceled, bound.appendWithExecution(a, &out, 0, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
        execution.numeric.checkpoint = null;
        try std.testing.expectError(error.Canceled, bound.appendWithExecution(a, &out, 0, &execution));
    }
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = used - 1;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, bound.appendWithExecution(a, &out, 0, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
        bytes = expressions.max_allocated_bytes;
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, bound.appendWithExecution(a, &out, 0, &execution));
    }
    inline for (.{ "max_input_bytes", "max_output_bytes", "max_groups" }) |limit| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var bytes: usize = expressions.max_allocated_bytes;
        var execution = expressions.Execution.init(arena.allocator(), &bytes);
        @field(execution.numeric, limit) = 1;
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, bound.appendWithExecution(a, &out, 0, &execution));
        try std.testing.expectEqualStrings("keep", out.items);
        @field(execution.numeric, limit) = 1024 * 1024;
        try std.testing.expectError(error.RelationalExpressionBudgetExceeded, bound.appendWithExecution(a, &out, 0, &execution));
    }
}

test "relational index system NUMERIC composite tuples match PostgreSQL ranks and borrow canonical coefficients" {
    const a = std.testing.allocator;
    const fixture = try std.json.parseFromSlice(struct {
        entries: []const struct { input: []const u8, rank: usize },
    }, a, @embedFile("../../../../sql/fixtures/sql_exact_numeric_key_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 235), fixture.value.entries.len);
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{
        .{ .name = "tenant", .path = "tenant", .column_type = .integer },
        .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric, .allows_null = true },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    for ([_]bool{ false, true }) |descending| {
        var plan = try TuplePlan.init(a, table, &layout, &.{ .{ .column = "tenant" }, .{ .column = "n", .direction = if (descending) .desc else .asc } });
        defer plan.deinit();
        const keys = try scratch.alloc([]const u8, fixture.value.entries.len);
        for (fixture.value.entries, keys) |entry, *key| {
            const wire = try @import("../../../../sql/numeric/storage.zig").encodeJsonAlloc(scratch, .{ .string = entry.input });
            var out: std.ArrayList(u8) = .empty;
            defer out.deinit(a);
            try out.ensureTotalCapacity(a, 2 * wire.len + 64);
            var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
            try std.testing.expect(!try plan.appendValues(failing.allocator(), &out, &.{ .{ .integer = 7 }, .{ .numeric = wire } }));
            try std.testing.expectEqual(@as(usize, 0), failing.alloc_index);
            const tuple_len = out.items.len;
            var from_row = try testTupleAlloc(a, plan, table, &.{
                .{ .ordinal = 0, .path = "tenant", .value_type = .i64_val, .value = .{ .i64_val = 7 } },
                .{ .ordinal = 1, .path = "n", .value_type = .bytes_val, .is_numeric = true, .value = .{ .bytes_val = wire } },
            });
            defer from_row.deinit(a);
            try std.testing.expectEqualSlices(u8, out.items, from_row.bytes);
            try out.appendSlice(a, "row suffix");
            try std.testing.expectEqual(tuple_len, try plan.prefixLen(out.items));
            key.* = try scratch.dupe(u8, out.items[0..tuple_len]);
            out.clearRetainingCapacity();
            var shared: NumericContext = .{ .alloc = failing.allocator() };
            try std.testing.expect(!try plan.appendValuesWithContext(failing.allocator(), &out, &.{ .{ .integer = 7 }, .{ .numeric = wire } }, &shared));
            try std.testing.expectEqualSlices(u8, key.*, out.items);
            try std.testing.expect(shared.remaining < 8 * 1024 * 1024);
            try std.testing.expectEqual(@as(usize, 0), failing.alloc_index);
        }
        for (fixture.value.entries, keys) |left, left_key| for (fixture.value.entries, keys) |right, right_key| {
            const expected = if (descending) std.math.order(right.rank, left.rank) else std.math.order(left.rank, right.rank);
            try std.testing.expectEqual(expected, std.mem.order(u8, left_key, right_key));
        };
        var null_key: std.ArrayList(u8) = .empty;
        defer null_key.deinit(a);
        try std.testing.expect(try plan.appendValues(a, &null_key, &.{ .{ .integer = 7 }, .null }));
        try std.testing.expectEqual(null_key.items.len, try plan.prefixLen(null_key.items));
        for (keys) |key| try std.testing.expectEqual(descending, std.mem.lessThan(u8, null_key.items, key));
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(a);
        try out.appendSlice(a, "keep");
        try std.testing.expectError(error.InvalidSqlBinaryRepresentation, plan.appendValues(a, &out, &.{ .{ .integer = 7 }, .{ .numeric = &.{ 0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10 } } }));
        try std.testing.expectEqualStrings("keep", out.items);
    }
}

test "external lake NUMERIC physical batch keys share native canonical tuple encoding" {
    const a = std.testing.allocator;
    const source = @import("../../../rowsource/types.zig");
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{
        .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric, .allows_null = true },
    } };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{.{ .column = "n" }});
    defer plan.deinit();
    const texts = [_][]const u8{ "9007199254740993", "9007199254740993.1250" };
    for (texts, 0..) |text, index| {
        const canonical = try @import("../../../../sql/numeric/storage.zig").encodeJsonAlloc(a, .{ .string = text });
        defer a.free(canonical);
        const vectors = [_]source.ColumnValues{
            if (index == 0) .{ .i64 = &.{9007199254740993} } else .{ .bytes = &.{text} },
            .{ .dictionary_bytes = .{ .values = &.{text}, .indices = &.{0} } },
            .{ .decimal128 = .{ .values = &.{if (index == 0) @as(i128, 9007199254740993) else 90071992547409931250}, .precision = 38, .scale = if (index == 0) 0 else 4 } },
        };
        for (vectors) |vector| {
            const batch: source.ColumnBatch = .{ .snapshot = .{ .table_id = "numeric", .snapshot_id = "one" }, .row_refs = &.{.{ .relational_key = "one" }}, .columns = &.{.{ .name = "n", .values = vector }} };
            var bound = try plan.bindExternalBatch(a, batch);
            defer bound.deinit();
            var actual: std.ArrayList(u8) = .empty;
            defer actual.deinit(a);
            var expected: std.ArrayList(u8) = .empty;
            defer expected.deinit(a);
            try std.testing.expect(!try bound.append(a, &actual, 0));
            try std.testing.expect(!try plan.appendValues(a, &expected, &.{.{ .numeric = canonical }}));
            try std.testing.expectEqualStrings(expected.items, actual.items);
        }
    }
    const null_batch: source.ColumnBatch = .{ .snapshot = .{ .table_id = "numeric", .snapshot_id = "one" }, .row_refs = &.{.{ .relational_key = "one" }}, .columns = &.{.{ .name = "n", .nulls = .{ .bytes = &.{1} }, .values = .{ .dictionary_bytes = .{ .values = &.{"unused"}, .indices = &.{std.math.maxInt(u32)} } } }} };
    var nullable = try plan.bindExternalBatch(a, null_batch);
    defer nullable.deinit();
    var null_key: std.ArrayList(u8) = .empty;
    defer null_key.deinit(a);
    try std.testing.expect(try nullable.append(a, &null_key, 0));
    var expected_null: std.ArrayList(u8) = .empty;
    defer expected_null.deinit(a);
    try std.testing.expect(try plan.appendValues(a, &expected_null, &.{.null}));
    try std.testing.expectEqualStrings(expected_null.items, null_key.items);
    const floating: source.ColumnBatch = .{ .snapshot = .{ .table_id = "numeric", .snapshot_id = "one" }, .row_refs = &.{.{ .relational_key = "one" }}, .columns = &.{.{ .name = "n", .values = .{ .f64 = &.{1.5} } }} };
    var rejected = try plan.bindExternalBatch(a, floating);
    defer rejected.deinit();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.appendSlice(a, "prefix");
    try std.testing.expectError(error.RowSourceColumnKindMismatch, rejected.append(a, &out, 0));
    try std.testing.expectEqualStrings("prefix", out.items);
}

test "external lake fixed decimal ordered string keys preserve display scale" {
    const a = std.testing.allocator;
    const source = @import("../../../rowsource/types.zig");
    const table: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .string, .allows_null = false }} };
    var layout = try rows.PhysicalLayout.init(a, table);
    defer layout.deinit();
    var plan = try TuplePlan.init(a, table, &layout, &.{.{ .column = "n" }});
    defer plan.deinit();
    const batch: source.ColumnBatch = .{ .snapshot = .{ .table_id = "t", .snapshot_id = "s" }, .row_refs = &.{.{ .relational_key = "r" }}, .columns = &.{.{ .name = "n", .values = .{ .decimal128 = .{ .values = &.{12300}, .precision = 38, .scale = 4 } } }} };
    var bound = try plan.bindExternalBatch(a, batch);
    defer bound.deinit();
    var actual: std.ArrayList(u8) = .empty;
    defer actual.deinit(a);
    var expected: std.ArrayList(u8) = .empty;
    defer expected.deinit(a);
    _ = try bound.append(a, &actual, 0);
    _ = try plan.appendValues(a, &expected, &.{.{ .string = "1.2300" }});
    try std.testing.expectEqualSlices(u8, expected.items, actual.items);
}

test "SQL range tuple keys bind subtype share numeric equality and preserve canonical framing" {
    const ranges = @import("../../../../sql/range/value.zig");
    const a = std.testing.allocator;
    for ([_]struct { kind: ranges.Kind, first: []const u8, alias: []const u8 }{
        .{ .kind = .numrange, .first = "[1.00,10.000)", .alias = "[1,10)" },
        .{ .kind = .daterange, .first = "[2025-01-01,2025-02-01]", .alias = "[2025-01-01,2025-02-02)" },
        .{ .kind = .tsrange, .first = "[2000-01-01 00:00:00,2000-01-02 00:00:00)", .alias = "[2000-01-01 00:00:00,2000-01-02 00:00:00)" },
        .{ .kind = .tstzrange, .first = "[2000-01-01T01:00:00+01:00,2000-01-02T00:00:00Z)", .alias = "[2000-01-01 00:00:00+00,2000-01-02 00:00:00+00)" },
    }) |entry| {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        var context: ranges.Context = .{ .alloc = scratch.allocator() };
        const definition: schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .relational_columns = &.{.{ .name = "v", .path = "v", .column_type = ranges.typeFromKind(schema.RelationalColumnType, entry.kind) }} };
        var layout = try rows.PhysicalLayout.init(a, definition);
        defer layout.deinit();
        var plan = try TuplePlan.init(a, definition, &layout, &.{.{ .column = "v" }});
        defer plan.deinit();
        var first: std.ArrayList(u8) = .empty;
        defer first.deinit(a);
        var alias: std.ArrayList(u8) = .empty;
        defer alias.deinit(a);
        const first_bytes = try ranges.encodeLeaky(&context, try ranges.parseLeaky(&context, entry.kind, entry.first));
        const alias_bytes = try ranges.encodeLeaky(&context, try ranges.parseLeaky(&context, entry.kind, entry.alias));
        try std.testing.expect(!try plan.appendValues(a, &first, &.{.{ .range = .{ .kind = entry.kind, .bytes = first_bytes } }}));
        try std.testing.expect(!try plan.appendValues(a, &alias, &.{.{ .range = .{ .kind = entry.kind, .bytes = alias_bytes } }}));
        try std.testing.expectEqualSlices(u8, first.items, alias.items);
        const len = first.items.len;
        try first.appendSlice(a, "primary identity");
        try std.testing.expectEqual(len, try plan.prefixLen(first.items));
    }
}
