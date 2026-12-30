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
const stable_sort = @import("../../common/stable_sort.zig");
const schema_api = @import("../../schema/mod.zig");
const runtime_schema = @import("../schema.zig");

pub const Digest = [std.crypto.hash.Blake3.digest_length]u8;

/// Hash the user-visible content of a JSON document. Object field order does
/// not affect the digest, while array order and JSON scalar kinds do. Antfly's
/// injected identity and timestamp fields are excluded at every object level to
/// match linear-merge comparison semantics.
pub fn hashJson(alloc: std.mem.Allocator, raw: []const u8) !Digest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();

    return try hashParsedValue(alloc, parsed.value);
}

pub fn hashParsedValue(alloc: std.mem.Allocator, value: std.json.Value) !Digest {
    var hasher = std.crypto.hash.Blake3.init(.{});
    try hashValue(alloc, &hasher, value);
    var digest: Digest = undefined;
    hasher.final(&digest);
    return digest;
}

/// Hash a relational document after applying the schema's logical coercions.
/// This operates on the request's existing parse tree, so `1`, `1.0`, and a
/// future physical row encoding produce the same digest when the declared
/// column type gives them the same logical value.
pub fn hashRelationalParsedValue(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    table_schema: runtime_schema.TableSchema,
) !Digest {
    if (value != .object) return error.InvalidBatchRequest;
    const ordinals = try alloc.alloc(u32, table_schema.relational_columns.len);
    defer alloc.free(ordinals);
    for (ordinals, 0..) |*ordinal, index| ordinal.* = @intCast(index);
    stable_sort.sort(u32, ordinals, table_schema.relational_columns, struct {
        fn lessThan(columns: []const runtime_schema.RelationalColumn, lhs: u32, rhs: u32) bool {
            return std.mem.lessThan(u8, columns[lhs].name, columns[rhs].name);
        }
    }.lessThan);

    return try hashRelationalParsedValueWithOrdinals(alloc, value, table_schema, ordinals);
}

/// Allocation-free schema-ordering variant used by immutable schema epochs.
pub fn hashRelationalParsedValueWithOrdinals(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    table_schema: runtime_schema.TableSchema,
    hash_ordinals: []const u32,
) !Digest {
    if (value != .object or hash_ordinals.len != table_schema.relational_columns.len)
        return error.InvalidBatchRequest;
    var count: usize = 0;
    for (hash_ordinals) |ordinal| {
        if (ordinal >= table_schema.relational_columns.len) return error.InvalidBatchRequest;
        const column = table_schema.relational_columns[ordinal];
        if (!isIgnoredSystemField(column.name) and value.object.get(column.name) != null) count += 1;
    }

    var hasher = std.crypto.hash.Blake3.init(.{});
    hasher.update("o");
    hashInt(&hasher, u64, @intCast(count));
    for (hash_ordinals) |ordinal| {
        const column = table_schema.relational_columns[ordinal];
        if (isIgnoredSystemField(column.name) or value.object.get(column.name) == null) continue;
        hashBytes(&hasher, column.name);
        try hashRelationalColumnValue(alloc, &hasher, value.object.get(column.name).?, column, table_schema);
    }
    var digest: Digest = undefined;
    hasher.final(&digest);
    return digest;
}

/// Hash values already resolved to schema ordinals by PreparedRow. This keeps
/// logical hashing independent of the physical codec without repeating object
/// lookups or field discovery after validation/encoding preparation.
pub fn hashRelationalPreparedValuesWithOrdinals(
    alloc: std.mem.Allocator,
    values: []const ?std.json.Value,
    table_schema: runtime_schema.TableSchema,
    hash_ordinals: []const u32,
) !Digest {
    return try hashRelationalPreparedValuesCanonicalWithOrdinals(
        alloc,
        values,
        null,
        table_schema,
        hash_ordinals,
    );
}

/// Prepared-row variant that consumes the canonical JSON bytes produced by
/// physical encoding. JSON subdocuments are therefore sorted and serialized
/// once, rather than walking and sorting the same tree again for hashing.
pub fn hashRelationalPreparedValuesCanonicalWithOrdinals(
    alloc: std.mem.Allocator,
    values: []const ?std.json.Value,
    canonical_json_values: ?[]const ?[]const u8,
    table_schema: runtime_schema.TableSchema,
    hash_ordinals: []const u32,
) !Digest {
    if (values.len != table_schema.relational_columns.len or
        hash_ordinals.len != table_schema.relational_columns.len or
        (canonical_json_values != null and canonical_json_values.?.len != values.len))
        return error.InvalidBatchRequest;

    var count: usize = 0;
    for (hash_ordinals) |ordinal| {
        if (ordinal >= values.len) return error.InvalidBatchRequest;
        const column = table_schema.relational_columns[ordinal];
        if (!isIgnoredSystemField(column.name) and values[ordinal] != null) count += 1;
    }

    var hasher = std.crypto.hash.Blake3.init(.{});
    hasher.update("o");
    hashInt(&hasher, u64, @intCast(count));
    for (hash_ordinals) |ordinal| {
        const value = values[ordinal] orelse continue;
        const column = table_schema.relational_columns[ordinal];
        if (isIgnoredSystemField(column.name)) continue;
        hashBytes(&hasher, column.name);
        if (column.is_json or column.column_type == .json) {
            if (canonical_json_values) |canonical_values| {
                const canonical = canonical_values[ordinal] orelse return error.InvalidBatchRequest;
                if (table_schema.requires_jsonb_display) try hashCanonicalJsonStorageBytes(alloc, &hasher, canonical) else hashCanonicalJsonBytes(&hasher, canonical);
            } else {
                try hashRelationalColumnValue(alloc, &hasher, value, column, table_schema);
            }
        } else {
            try hashRelationalColumnValue(alloc, &hasher, value, column, table_schema);
        }
    }
    var digest: Digest = undefined;
    hasher.final(&digest);
    return digest;
}

/// Hash schema-ordinal codec cells without reconstructing a JSON document.
/// The cell type is intentionally generic to keep the logical hash layer from
/// depending on the physical row codec.
pub fn hashRelationalCellsCanonicalWithLayout(
    alloc: std.mem.Allocator,
    cells: anytype,
    table_schema: runtime_schema.TableSchema,
    hash_ordinals: []const u32,
    layout: *const @import("algebraic/relational_row_codec.zig").PhysicalLayout,
) !Digest {
    if (cells.len != table_schema.relational_columns.len or
        hash_ordinals.len != table_schema.relational_columns.len)
        return error.InvalidBatchRequest;
    var count: usize = 0;
    for (hash_ordinals) |ordinal| {
        if (ordinal >= cells.len) return error.InvalidBatchRequest;
        if (!isIgnoredSystemField(table_schema.relational_columns[ordinal].name) and cells[ordinal] != null) count += 1;
    }

    var hasher = std.crypto.hash.Blake3.init(.{});
    hasher.update("o");
    hashInt(&hasher, u64, @intCast(count));
    for (hash_ordinals) |ordinal| {
        const cell = cells[ordinal] orelse continue;
        const column = table_schema.relational_columns[ordinal];
        if (isIgnoredSystemField(column.name)) continue;
        hashBytes(&hasher, column.name);
        try hashRelationalCellCanonical(alloc, &hasher, cell, column, ordinal, table_schema.requires_jsonb_display, layout);
    }
    var digest: Digest = undefined;
    hasher.final(&digest);
    return digest;
}

/// Hash only the cells present in a prepared row. Callers provide cells sorted
/// by logical column name, which preserves the canonical object hash while
/// keeping both work and scratch proportional to row density instead of schema
/// width. JSON cell bytes must already be canonical.
pub fn hashRelationalSparseCellsCanonicalWithLayout(
    alloc: std.mem.Allocator,
    cells: anytype,
    table_schema: runtime_schema.TableSchema,
    layout: *const @import("algebraic/relational_row_codec.zig").PhysicalLayout,
) !Digest {
    var count: usize = 0;
    var previous_name: ?[]const u8 = null;
    for (cells) |cell| {
        if (cell.ordinal >= table_schema.relational_columns.len) return error.InvalidBatchRequest;
        const column = table_schema.relational_columns[cell.ordinal];
        if (previous_name) |name| if (!std.mem.lessThan(u8, name, column.name))
            return error.InvalidBatchRequest;
        previous_name = column.name;
        if (!isIgnoredSystemField(column.name)) count += 1;
    }

    var hasher = std.crypto.hash.Blake3.init(.{});
    hasher.update("o");
    hashInt(&hasher, u64, @intCast(count));
    for (cells) |cell| {
        const column = table_schema.relational_columns[cell.ordinal];
        if (isIgnoredSystemField(column.name)) continue;
        hashBytes(&hasher, column.name);
        try hashRelationalCellCanonical(alloc, &hasher, cell, column, cell.ordinal, table_schema.requires_jsonb_display, layout);
    }
    var digest: Digest = undefined;
    hasher.final(&digest);
    return digest;
}

/// Dense preparation supplies its worker-local inverse ordinal map. Missing
/// columns use maxInt(u32); no per-column search or extra Cell array is needed.
pub fn hashRelationalIndexedCellsCanonicalWithLayout(
    alloc: std.mem.Allocator,
    cells: anytype,
    table_schema: runtime_schema.TableSchema,
    hash_ordinals: []const u32,
    positions: []const u32,
    layout: *const @import("algebraic/relational_row_codec.zig").PhysicalLayout,
) !Digest {
    const width = table_schema.relational_columns.len;
    if (hash_ordinals.len != width or positions.len != width) return error.InvalidBatchRequest;
    var count: usize = 0;
    for (cells) |cell| {
        if (cell.ordinal >= width) return error.InvalidBatchRequest;
        if (!isIgnoredSystemField(table_schema.relational_columns[cell.ordinal].name)) count += 1;
    }
    var hasher = std.crypto.hash.Blake3.init(.{});
    hasher.update("o");
    hashInt(&hasher, u64, @intCast(count));
    for (hash_ordinals) |ordinal| {
        if (ordinal >= width) return error.InvalidBatchRequest;
        const index = positions[ordinal];
        if (index == std.math.maxInt(u32)) continue;
        if (index >= cells.len or cells[index].ordinal != ordinal) return error.InvalidBatchRequest;
        const column = table_schema.relational_columns[ordinal];
        if (isIgnoredSystemField(column.name)) continue;
        hashBytes(&hasher, column.name);
        try hashRelationalCellCanonical(alloc, &hasher, cells[index], column, ordinal, table_schema.requires_jsonb_display, layout);
    }
    var digest: Digest = undefined;
    hasher.final(&digest);
    return digest;
}

fn hashRelationalCellCanonical(
    alloc: std.mem.Allocator,
    hasher: *std.crypto.hash.Blake3,
    cell: anytype,
    column: runtime_schema.RelationalColumn,
    ordinal: usize,
    preserve_display: bool,
    layout: *const @import("algebraic/relational_row_codec.zig").PhysicalLayout,
) !void {
    if (cell.is_null) {
        hasher.update("n");
        return;
    }
    if (column.is_json or column.column_type == .json) {
        if (preserve_display) try hashCanonicalJsonStorageBytes(alloc, hasher, cell.value.bytes_val) else hashJsonCellBytes(hasher, cell.value.bytes_val);
        return;
    }
    switch (column.column_type) {
        .enumeration => {
            const record = cell.enum_record orelse return error.InvalidRelationalRow;
            const expected = try layout.enumRecordForColumn(column, ordinal);
            if (expected.identity.id != record.identity.id or !std.mem.eql(u8, &expected.identity.origin_id, &record.identity.origin_id)) return error.InvalidRelationalRow;
            const symbol = std.math.cast(u32, cell.value.i64_val) orelse return error.InvalidSqlEnumSymbol;
            _ = try expected.definition.byId(symbol);
            hasher.update("antfly:sql-enum-symbol:v1\x00");
            hasher.update(&record.identity.origin_id);
            hashInt(hasher, u32, symbol);
        },
        .numrange, .daterange, .tsrange, .tstzrange => {
            var none = std.heap.FixedBufferAllocator.init(&.{});
            const ranges = @import("../../sql/range/value.zig");
            var context: ranges.Context = .{ .alloc = none.allocator() };
            const range = try @import("../../sql/range/binary.zig").View.open(&context, ranges.kindFromType(column.column_type).?, cell.value.bytes_val);
            hasher.update("R");
            try range.hash(&context, hasher);
        },
        .numeric => {
            hasher.update("N");
            const view = try @import("../../common/sql_numeric_layout.zig").View.openAuthenticated(cell.value.bytes_val, .{});
            view.updateLogicalHash(hasher);
        },
        .sql_array => {
            const kind = column.sql_element_type orelse return error.InvalidBatchRequest;
            const view = try @import("../../common/sql_array_layout.zig").View.openAuthenticated(kind, cell.value.bytes_val, .{});
            try @import("../../sql/array/storage.zig").updateLogicalHash(alloc, view, hasher);
        },
        .string, .blob, .geoshape => {
            hasher.update("s");
            hashBytes(hasher, cell.value.bytes_val);
        },
        .boolean => hasher.update(if (cell.value.bool_val) "b1" else "b0"),
        .integer => {
            hasher.update("i");
            hashInt(hasher, i64, cell.value.i64_val);
        },
        .number => {
            hasher.update("f");
            const number = cell.value.f64_val;
            hashInt(hasher, u64, if (number == 0) 0 else @bitCast(number));
        },
        .datetime => {
            hasher.update("t");
            hashInt(hasher, u64, cell.value.u64_val);
        },
        .geopoint => {
            hasher.update("g");
            const point = cell.value.geo_point;
            hashInt(hasher, u64, if (point.lat == 0) 0 else @bitCast(point.lat));
            hashInt(hasher, u64, if (point.lon == 0) 0 else @bitCast(point.lon));
        },
        .dense_vector => try hashDenseVectorBytes(hasher, cell.value.bytes_val),
        .json => unreachable,
    }
}

fn hashJsonCellBytes(hasher: *std.crypto.hash.Blake3, encoded: []const u8) void {
    hashCanonicalJsonBytes(hasher, encoded);
}

fn hashCanonicalJsonBytes(hasher: *std.crypto.hash.Blake3, encoded: []const u8) void {
    hasher.update("j");
    hashBytes(hasher, encoded);
}

/// Physical JSON has canonical key/string syntax but preserves numeric scale.
/// Stream only numeric normalization into the existing length-framed semantic
/// hash. No DOM, key sorting, or payload-sized canonical buffer is constructed.
pub fn hashCanonicalJsonStorageBytes(alloc: std.mem.Allocator, hasher: *std.crypto.hash.Blake3, encoded: []const u8) !void {
    return hashCanonicalJsonStorageFrame(alloc, hasher, encoded, true);
}

/// JSONB array elements already have a domain/null frame. Preserve the older
/// logical array hash by framing the normalized length, not display-byte size.
pub fn hashCanonicalJsonStorageElement(alloc: std.mem.Allocator, hasher: *std.crypto.hash.Blake3, encoded: []const u8) !void {
    return hashCanonicalJsonStorageFrame(alloc, hasher, encoded, false);
}

fn hashCanonicalJsonStorageFrame(alloc: std.mem.Allocator, hasher: *std.crypto.hash.Blake3, encoded: []const u8, tag: bool) !void {
    var count: std.Io.Writer.Discarding = .init(&.{});
    try writeCanonicalJsonStorageSemantic(alloc, &count.writer, encoded);
    // Publish the continuation only after both passes succeed. Faulted or
    // canceled preparation must not leave a caller's shared hash half-framed.
    var staged = hasher.*;
    if (tag) staged.update("j");
    hashInt(&staged, u64, count.count);
    var buffer: [1024]u8 = undefined;
    var sink: std.Io.Writer.Hashing(std.crypto.hash.Blake3) = .initHasher(staged, &buffer);
    try writeCanonicalJsonStorageSemantic(alloc, &sink.writer, encoded);
    try sink.writer.flush();
    hasher.* = sink.hasher;
}

fn writeCanonicalJsonStorageSemantic(alloc: std.mem.Allocator, writer: *std.Io.Writer, encoded: []const u8) !void {
    var scanner: std.json.Scanner = .initCompleteInput(alloc, encoded);
    defer scanner.deinit();
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    var copied: usize = 0;
    while (true) {
        const token = try scanner.next();
        switch (token) {
            .number => |raw| {
                const end = scanner.cursor;
                if (end < raw.len or end - raw.len < copied) return error.InvalidBatchRequest;
                try writer.writeAll(encoded[copied .. end - raw.len]);
                if (!scratch.reset(.retain_capacity)) return error.OutOfMemory;
                try writeCanonicalJsonNumber(scratch.allocator(), writer, raw);
                copied = end;
            },
            .end_of_document => {
                try writer.writeAll(encoded[copied..]);
                return;
            },
            else => {},
        }
    }
}

pub fn canonicalJsonValueAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return canonicalJsonEncodedValueAlloc(alloc, value, false);
}

/// Physical JSONB preserves display scale while semantic hashes deliberately
/// erase it. Both representations retain the same canonical object-key order.
pub fn canonicalJsonStorageValueAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    var work: @import("../../sql/json_order.zig").Budget = .{};
    @import("../../sql/json_order.zig").validateTextDomain(value, &work, 0) catch |err| return switch (err) {
        error.SqlProgramLimitExceeded => error.RelationalRowResultTooLarge,
        error.SqlTypeMismatch => error.InvalidBatchRequest,
        else => err,
    };
    // Exponent expansion is bounded before an allocating writer can grow past
    // the row ceiling. Include sorting scratch and allocator growth capacity;
    // a caller arena may retain temporary frees until the row is retired.
    var memory: @import("../../sql/memory_budget.zig") = .{ .backing = alloc, .limit = 16 * 1024 * 1024, .monotonic = true };
    return canonicalJsonEncodedValueAlloc(memory.allocator(), value, true) catch |err| return switch (err) {
        error.OutOfMemory => if (memory.isExhausted()) error.RelationalRowResultTooLarge else err,
        error.SqlProgramLimitExceeded => error.RelationalRowResultTooLarge,
        error.SqlTypeMismatch, error.SqlNumericOutOfRange, error.SqlInvalidTextRepresentation, error.SqlJsonUnicodeEscape, error.SqlInvalidTextEncoding => error.InvalidBatchRequest,
        else => err,
    };
}

fn canonicalJsonEncodedValueAlloc(alloc: std.mem.Allocator, value: std.json.Value, preserve_display: bool) ![]u8 {
    return canonicalJsonEncodedValueWithBudgetAlloc(alloc, value, preserve_display, null, 16 * 1024 * 1024);
}

/// The caller has admitted the JSON text domain. Preserve native SQL errors,
/// lend the existing work/cancellation identity to formatting, and bound the
/// physical output independently of the caller's retained-memory allocator.
pub fn canonicalJsonbValueAlloc(alloc: std.mem.Allocator, value: std.json.Value, work: *@import("../../sql/json_order.zig").Budget, max_bytes: usize) ![]u8 {
    const bytes = try canonicalJsonEncodedValueWithBudgetAlloc(alloc, value, true, work, max_bytes);
    if (bytes.len > max_bytes) {
        alloc.free(bytes);
        return if (work.shared) |context| context.limit() else error.SqlProgramLimitExceeded;
    }
    return bytes;
}

/// Strict physical admission without allocating a second JSON payload. The
/// caller owns the parsed value; only object-key ordering needs scratch.
pub fn canonicalJsonbValueMatches(alloc: std.mem.Allocator, value: std.json.Value, encoded: []const u8, work: *@import("../../sql/json_order.zig").Budget) !bool {
    const Compare = struct {
        expected: []const u8,
        position: usize = 0,
        work: *@import("../../sql/json_order.zig").Budget,
        failure: ?anyerror = null,
        writer: std.Io.Writer,

        fn consume(self: *@This(), bytes: []const u8, repeated: ?u8, count: usize) std.Io.Writer.Error!void {
            if (count > self.expected.len - self.position) return error.WriteFailed;
            var offset: usize = 0;
            while (offset < count) {
                const end = offset + @min(count - offset, 256);
                self.work.consume(end - offset) catch |err| {
                    self.failure = err;
                    return error.WriteFailed;
                };
                const target = self.expected[self.position + offset .. self.position + end];
                const same = if (repeated) |byte| std.mem.allEqual(u8, target, byte) else std.mem.eql(u8, target, bytes[offset..end]);
                if (!same) return error.WriteFailed;
                offset = end;
            }
            self.position += count;
        }

        fn drain(writer: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("writer", writer));
            const buffered = writer.buffered();
            try self.consume(buffered, null, buffered.len);
            writer.end = 0;
            var written: usize = 0;
            for (data[0 .. data.len - 1]) |bytes| {
                try self.consume(bytes, null, bytes.len);
                written += bytes.len;
            }
            const last = data[data.len - 1];
            if (last.len == 1) {
                try self.consume(&.{}, last[0], splat);
            } else for (0..splat) |_| try self.consume(last, null, last.len);
            return written + last.len * splat;
        }
    };
    var buffer: [1024]u8 = undefined;
    var compare: Compare = .{ .expected = encoded, .work = work, .writer = .{ .buffer = &buffer, .vtable = &.{ .drain = Compare.drain } } };
    // The comparator rejects excess bytes immediately. Do not use the source
    // length as a numeric formatter limit: a short noncanonical exponent must
    // be a representation mismatch, not manufactured quota exhaustion.
    writeCanonicalJsonValue(alloc, &compare.writer, value, true, work, 16 * 1024 * 1024) catch |err| {
        if (err == error.WriteFailed) return if (compare.failure) |failure| failure else false;
        return err;
    };
    compare.writer.flush() catch return if (compare.failure) |failure| failure else false;
    return compare.position == encoded.len;
}

test "SQL JSONB strict canonical matching streams large payloads without a second allocation" {
    const a = std.testing.allocator;
    const payload = try a.alloc(u8, 1024 * 1024);
    defer a.free(payload);
    @memset(payload, 'x');
    const encoded = try a.alloc(u8, payload.len + 2);
    defer a.free(encoded);
    encoded[0] = '"';
    @memcpy(encoded[1 .. encoded.len - 1], payload);
    encoded[encoded.len - 1] = '"';
    var work: @import("../../sql/json_order.zig").Budget = .{};
    try std.testing.expect(try canonicalJsonbValueMatches(std.mem.Allocator.failing, .{ .string = payload }, encoded, &work));
    work = .{};
    try std.testing.expect(!try canonicalJsonbValueMatches(std.mem.Allocator.failing, .{ .string = payload }, encoded[0 .. encoded.len - 1], &work));
    work = .{};
    try std.testing.expect(!try canonicalJsonbValueMatches(std.mem.Allocator.failing, .{ .number_string = "1e5" }, "1e5", &work));
    work = .{};
    try std.testing.expect(try canonicalJsonbValueMatches(std.mem.Allocator.failing, .{ .number_string = "0.00" }, "0.00", &work));
    var context: @import("../../sql/numeric/value.zig").Context = .{ .alloc = std.mem.Allocator.failing, .remaining = 1 };
    work = .{ .shared = &context };
    try std.testing.expectError(error.SqlProgramLimitExceeded, canonicalJsonbValueMatches(std.mem.Allocator.failing, .{ .string = payload }, encoded, &work));
    try std.testing.expect(context.failure.? == error.SqlProgramLimitExceeded);
    const Cancel = struct {
        fn poll(_: ?*anyopaque) anyerror!void {
            return error.SqlExecutionCancelled;
        }
    };
    context = .{ .alloc = std.mem.Allocator.failing, .checkpoint = Cancel.poll };
    work = .{ .shared = &context };
    try std.testing.expectError(error.SqlExecutionCancelled, canonicalJsonbValueMatches(std.mem.Allocator.failing, .{ .string = payload }, encoded, &work));
    try std.testing.expect(context.failure.? == error.SqlExecutionCancelled);
    // The output bound is checked before a payload-sized writer allocation,
    // even when the backing allocator cannot allocate anything.
    context = .{ .alloc = std.mem.Allocator.failing };
    work = .{ .shared = &context };
    try std.testing.expectError(error.SqlProgramLimitExceeded, canonicalJsonbValueAlloc(std.mem.Allocator.failing, .{ .string = payload }, &work, 4));
    try std.testing.expect(context.failure.? == error.SqlProgramLimitExceeded);
    const canonical = "{\"b\":[1.20,0.00],\"long\":true}";
    var parsed = try std.json.parseFromSlice(std.json.Value, a, canonical, .{ .parse_numbers = false });
    defer parsed.deinit();
    const Faults = struct {
        fn run(alloc: std.mem.Allocator, value: std.json.Value, bytes: []const u8) !void {
            var budget: @import("../../sql/json_order.zig").Budget = .{};
            try std.testing.expect(try canonicalJsonbValueMatches(alloc, value, bytes, &budget));
        }
    };
    try std.testing.checkAllAllocationFailures(a, Faults.run, .{ parsed.value, canonical });
}

fn canonicalJsonEncodedValueWithBudgetAlloc(alloc: std.mem.Allocator, value: std.json.Value, preserve_display: bool, work: ?*@import("../../sql/json_order.zig").Budget, max_bytes: usize) ![]u8 {
    var writer: std.Io.Writer.Allocating = .init(alloc);
    errdefer writer.deinit();
    const Bounded = struct {
        target: *std.Io.Writer,
        remaining: usize,
        limit_hit: bool = false,
        writer: std.Io.Writer,
        fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("writer", w));
            const buffered = w.buffered();
            var count: usize = 0;
            for (data, 0..) |bytes, i| {
                const n = if (i + 1 == data.len) splat else 1;
                count = std.math.add(usize, count, std.math.mul(usize, bytes.len, n) catch return error.WriteFailed) catch return error.WriteFailed;
            }
            const total = std.math.add(usize, buffered.len, count) catch return error.WriteFailed;
            if (total > self.remaining) {
                self.limit_hit = true;
                return error.WriteFailed;
            }
            try self.target.writeAll(buffered);
            w.end = 0;
            for (data, 0..) |bytes, i| {
                const n = if (i + 1 == data.len) splat else 1;
                try self.target.splatBytesAll(bytes, n);
            }
            self.remaining -= total;
            return count;
        }
    };
    var buffer: [1024]u8 = undefined;
    var bounded: Bounded = .{ .target = &writer.writer, .remaining = max_bytes, .writer = .{ .buffer = &buffer, .vtable = &.{ .drain = Bounded.drain } } };
    const output = if (work != null) &bounded.writer else &writer.writer;
    // This writer only targets an allocating memory buffer, never external IO.
    // Preserve allocation-failure semantics for callers' quota/fault handling.
    writeCanonicalJsonValue(alloc, output, value, preserve_display, work, max_bytes) catch |err| return switch (err) {
        error.WriteFailed => if (bounded.limit_hit) (if (work.?.shared) |context| context.limit() else error.SqlProgramLimitExceeded) else error.OutOfMemory,
        else => err,
    };
    output.flush() catch return if (bounded.limit_hit) (if (work.?.shared) |context| context.limit() else error.SqlProgramLimitExceeded) else error.OutOfMemory;
    return try writer.toOwnedSlice();
}

/// Heap-backed traversal preserves canonical bytes without consuming the call
/// stack for nested documents or forward-compatible configuration fields.
fn writeCanonicalJsonValue(alloc: std.mem.Allocator, writer: *std.Io.Writer, value: std.json.Value, preserve_display: bool, work: ?*@import("../../sql/json_order.zig").Budget, max_bytes: usize) !void {
    const Frame = union(enum) {
        array: struct { items: []const std.json.Value, index: usize = 0 },
        object: struct { map: std.json.ObjectMap, keys: [][]const u8, index: usize = 0 },
    };
    // Most canonical values are shallow. Keep their traversal frames inline,
    // spilling to the caller's allocator only when nesting outgrows this buffer.
    var inline_frames: [2048]u8 align(@alignOf(Frame)) = undefined;
    var frame_allocator = std.heap.BufferFirstAllocator.init(&inline_frames, alloc);
    const frame_alloc = frame_allocator.allocator();
    var frames: std.ArrayListUnmanaged(Frame) = .empty;
    defer {
        for (frames.items) |frame| switch (frame) {
            .object => |object| alloc.free(object.keys),
            .array => {},
        };
        frames.deinit(frame_alloc);
    }
    var current: ?std.json.Value = value;
    while (true) {
        if (current) |node| {
            if (work) |budget| try budget.consume(1);
            current = null;
            switch (node) {
                .array => |array| {
                    if (array.items.len == 0) {
                        try writer.writeAll("[]");
                    } else {
                        try frames.append(frame_alloc, .{ .array = .{ .items = array.items } });
                        try writer.writeByte('[');
                    }
                },
                .object => |object| {
                    if (work) |budget| {
                        var maximum: usize = 0;
                        for (object.keys()) |key| maximum = @max(maximum, key.len);
                        const levels = if (object.count() == 0) 0 else std.math.log2_int_ceil(usize, object.count()) + 1;
                        const sorting = std.math.mul(usize, object.count(), levels *| (maximum +| 1)) catch return error.SqlProgramLimitExceeded;
                        try budget.consume(sorting);
                    }
                    if (object.count() == 0) {
                        try writer.writeAll("{}");
                    } else {
                        const keys = try alloc.alloc([]const u8, object.count());
                        @memcpy(keys, object.keys());
                        stable_sort.sort([]const u8, keys, {}, lessThanString);
                        frames.append(frame_alloc, .{ .object = .{ .map = object, .keys = keys } }) catch |err| {
                            alloc.free(keys);
                            return err;
                        };
                        try writer.writeByte('{');
                    }
                },
                else => try writeCanonicalJsonScalar(alloc, writer, node, preserve_display, work, max_bytes),
            }
            continue;
        }
        if (frames.items.len == 0) break;
        switch (frames.items[frames.items.len - 1]) {
            .array => |*array| {
                if (array.index == array.items.len) {
                    try writer.writeByte(']');
                    _ = frames.pop();
                } else {
                    if (array.index > 0) try writer.writeByte(',');
                    current = array.items[array.index];
                    array.index += 1;
                }
            },
            .object => |*object| {
                if (object.index == object.keys.len) {
                    try writer.writeByte('}');
                    alloc.free(object.keys);
                    _ = frames.pop();
                } else {
                    if (object.index > 0) try writer.writeByte(',');
                    const key = object.keys[object.index];
                    if (work) |budget| try budget.consume(key.len);
                    try std.json.Stringify.value(key, .{}, writer);
                    try writer.writeByte(':');
                    current = object.map.get(key).?;
                    object.index += 1;
                }
            },
        }
    }
}

fn writeCanonicalJsonScalar(alloc: std.mem.Allocator, writer: *std.Io.Writer, value: std.json.Value, preserve_display: bool, work: ?*@import("../../sql/json_order.zig").Budget, max_bytes: usize) !void {
    switch (value) {
        .number_string => |number| try writeCanonicalJsonEncodedNumber(alloc, writer, number, preserve_display, work, max_bytes),
        .float => |number| {
            // The same logical JSONB value can arrive as a native float or
            // an exact parsed number token. Normalize both with the identical
            // decimal codec so encoding always passes strict restore checks.
            const parts = try @import("../../common/json_float_decimal.zig").Parts.init(number);
            var coefficient_buffer: [768]u8 = undefined;
            const coefficient = try parts.coefficientText(&coefficient_buffer);
            var buffer: [800]u8 = undefined;
            const raw = std.fmt.bufPrint(&buffer, "{s}{s}e{d}", .{ if (parts.negative) "-" else "", coefficient, parts.decimalExponent() }) catch unreachable;
            try writeCanonicalJsonEncodedNumber(alloc, writer, raw, preserve_display, work, max_bytes);
        },
        .string => |text| {
            if (work) |budget| try budget.consume(text.len);
            try std.json.Stringify.value(value, .{}, writer);
        },
        else => try std.json.Stringify.value(value, .{}, writer),
    }
}

fn writeCanonicalJsonEncodedNumber(alloc: std.mem.Allocator, writer: *std.Io.Writer, raw: []const u8, preserve_display: bool, shared_work: ?*@import("../../sql/json_order.zig").Budget, max_bytes: usize) !void {
    if (!preserve_display) return writeCanonicalJsonNumber(alloc, writer, raw);
    var work: @import("../../sql/json_order.zig").Budget = .{};
    try @import("../../sql/jsonb_text.zig").number(raw, writer, max_bytes, shared_work orelse &work);
}

/// Emit one exact JSON number in a unique scientific representation without
/// converting through a bounded integer or binary float. The coefficient and
/// exponent remain arbitrary precision, so `1`, `1.0`, `10e-1`, and `1e0`
/// become the same physical bytes while very large values retain every digit.
fn writeCanonicalJsonNumber(
    alloc: std.mem.Allocator,
    writer: *std.Io.Writer,
    raw: []const u8,
) !void {
    if (raw.len == 0) return error.InvalidJsonNumber;
    var pos: usize = 0;
    const negative = raw[pos] == '-';
    if (negative) {
        pos += 1;
        if (pos == raw.len) return error.InvalidJsonNumber;
    }

    const exponent_marker = std.mem.indexOfAnyPos(u8, raw, pos, "eE") orelse raw.len;
    const mantissa = raw[pos..exponent_marker];
    const decimal = std.mem.indexOfScalar(u8, mantissa, '.');
    const fractional_digits = if (decimal) |index| mantissa.len - index - 1 else 0;

    var digits = std.ArrayListUnmanaged(u8).empty;
    defer digits.deinit(alloc);
    try digits.ensureTotalCapacity(alloc, mantissa.len);
    for (mantissa) |byte| {
        if (byte == '.') continue;
        if (byte < '0' or byte > '9') return error.InvalidJsonNumber;
        digits.appendAssumeCapacity(byte);
    }
    if (digits.items.len == 0) return error.InvalidJsonNumber;

    var first: usize = 0;
    while (first < digits.items.len and digits.items[first] == '0') first += 1;
    if (first == digits.items.len) {
        try writer.writeByte('0');
        return;
    }
    var end = digits.items.len;
    while (end > first and digits.items[end - 1] == '0') end -= 1;
    const trailing_zeros = digits.items.len - end;
    const significant = digits.items[first..end];

    var exponent_negative = false;
    var exponent_digits: []const u8 = "0";
    if (exponent_marker != raw.len) {
        var exponent_pos = exponent_marker + 1;
        if (exponent_pos == raw.len) return error.InvalidJsonNumber;
        if (raw[exponent_pos] == '+' or raw[exponent_pos] == '-') {
            exponent_negative = raw[exponent_pos] == '-';
            exponent_pos += 1;
        }
        if (exponent_pos == raw.len) return error.InvalidJsonNumber;
        exponent_digits = normalizedDecimalMagnitude(raw[exponent_pos..]) catch
            return error.InvalidJsonNumber;
        if (exponent_digits.len == 1 and exponent_digits[0] == '0') exponent_negative = false;
    }

    const fractional_adjustment = std.math.cast(i64, fractional_digits) orelse
        return error.InvalidJsonNumber;
    const trailing_adjustment = std.math.cast(i64, trailing_zeros) orelse
        return error.InvalidJsonNumber;
    const significant_adjustment = std.math.cast(i64, significant.len - 1) orelse
        return error.InvalidJsonNumber;
    const adjustment = std.math.sub(i64, trailing_adjustment, fractional_adjustment) catch
        return error.InvalidJsonNumber;
    const scientific_adjustment = std.math.add(i64, adjustment, significant_adjustment) catch
        return error.InvalidJsonNumber;
    const scientific_exponent = try addSignedDecimalSmallAlloc(
        alloc,
        exponent_negative,
        exponent_digits,
        scientific_adjustment,
    );
    defer alloc.free(scientific_exponent);

    if (negative) try writer.writeByte('-');
    const compact_exponent = std.fmt.parseInt(i32, scientific_exponent, 10) catch null;
    if (compact_exponent) |exponent| {
        // Match the conventional JSON/JCS readability window while retaining
        // an exact arbitrary-precision coefficient outside it.
        if (exponent >= -6 and exponent < 21) {
            const decimal_position: i64 = @as(i64, exponent) + 1;
            if (decimal_position <= 0) {
                try writer.writeAll("0.");
                var zeros: i64 = -decimal_position;
                while (zeros > 0) : (zeros -= 1) try writer.writeByte('0');
                try writer.writeAll(significant);
            } else if (decimal_position >= significant.len) {
                try writer.writeAll(significant);
                var zeros: usize = @intCast(decimal_position - @as(i64, @intCast(significant.len)));
                while (zeros > 0) : (zeros -= 1) try writer.writeByte('0');
            } else {
                const split: usize = @intCast(decimal_position);
                try writer.writeAll(significant[0..split]);
                try writer.writeByte('.');
                try writer.writeAll(significant[split..]);
            }
            return;
        }
    }

    try writer.writeByte(significant[0]);
    if (significant.len > 1) {
        try writer.writeByte('.');
        try writer.writeAll(significant[1..]);
    }
    if (!std.mem.eql(u8, scientific_exponent, "0")) {
        try writer.writeByte('e');
        try writer.writeAll(scientific_exponent);
    }
}

fn normalizedDecimalMagnitude(raw: []const u8) ![]const u8 {
    if (raw.len == 0) return error.InvalidJsonNumber;
    for (raw) |byte| if (byte < '0' or byte > '9') return error.InvalidJsonNumber;
    var first: usize = 0;
    while (first + 1 < raw.len and raw[first] == '0') first += 1;
    return raw[first..];
}

fn compareDecimalMagnitudes(lhs: []const u8, rhs: []const u8) std.math.Order {
    if (lhs.len < rhs.len) return .lt;
    if (lhs.len > rhs.len) return .gt;
    return std.mem.order(u8, lhs, rhs);
}

fn addDecimalMagnitudesAlloc(alloc: std.mem.Allocator, lhs: []const u8, rhs: []const u8) ![]u8 {
    const capacity = @max(lhs.len, rhs.len) + 1;
    const out = try alloc.alloc(u8, capacity);
    var out_pos = capacity;
    var lhs_pos = lhs.len;
    var rhs_pos = rhs.len;
    var carry: u8 = 0;
    while (lhs_pos != 0 or rhs_pos != 0 or carry != 0) {
        const left = if (lhs_pos != 0) blk: {
            lhs_pos -= 1;
            break :blk lhs[lhs_pos] - '0';
        } else 0;
        const right = if (rhs_pos != 0) blk: {
            rhs_pos -= 1;
            break :blk rhs[rhs_pos] - '0';
        } else 0;
        const sum = left + right + carry;
        out_pos -= 1;
        out[out_pos] = '0' + sum % 10;
        carry = sum / 10;
    }
    std.mem.copyForwards(u8, out[0 .. capacity - out_pos], out[out_pos..]);
    return alloc.realloc(out, capacity - out_pos);
}

/// Subtract rhs from lhs. The caller establishes lhs >= rhs.
fn subtractDecimalMagnitudesAlloc(alloc: std.mem.Allocator, lhs: []const u8, rhs: []const u8) ![]u8 {
    const out = try alloc.alloc(u8, lhs.len);
    var lhs_pos = lhs.len;
    var rhs_pos = rhs.len;
    var borrow: i16 = 0;
    while (lhs_pos != 0) {
        lhs_pos -= 1;
        const left: i16 = @as(i16, lhs[lhs_pos] - '0') - borrow;
        const right: i16 = if (rhs_pos != 0) blk: {
            rhs_pos -= 1;
            break :blk rhs[rhs_pos] - '0';
        } else 0;
        if (left < right) {
            out[lhs_pos] = @intCast('0' + left + 10 - right);
            borrow = 1;
        } else {
            out[lhs_pos] = @intCast('0' + left - right);
            borrow = 0;
        }
    }
    std.debug.assert(borrow == 0 and rhs_pos == 0);
    var first: usize = 0;
    while (first + 1 < out.len and out[first] == '0') first += 1;
    if (first != 0) std.mem.copyForwards(u8, out[0 .. out.len - first], out[first..]);
    return alloc.realloc(out, out.len - first);
}

fn addSignedDecimalSmallAlloc(
    alloc: std.mem.Allocator,
    lhs_negative: bool,
    lhs_magnitude: []const u8,
    rhs: i64,
) ![]u8 {
    var rhs_buffer: [32]u8 = undefined;
    const rhs_negative = rhs < 0;
    const rhs_magnitude_value: u64 = if (rhs_negative) @intCast(-rhs) else @intCast(rhs);
    const rhs_magnitude = try std.fmt.bufPrint(&rhs_buffer, "{d}", .{rhs_magnitude_value});
    const lhs_zero = lhs_magnitude.len == 1 and lhs_magnitude[0] == '0';
    const rhs_zero = rhs_magnitude_value == 0;
    const lhs_sign: i2 = if (lhs_zero) 0 else if (lhs_negative) -1 else 1;
    const rhs_sign: i2 = if (rhs_zero) 0 else if (rhs_negative) -1 else 1;

    var magnitude: []u8 = undefined;
    var negative = false;
    if (lhs_sign == 0) {
        magnitude = try alloc.dupe(u8, rhs_magnitude);
        negative = rhs_sign < 0;
    } else if (rhs_sign == 0) {
        magnitude = try alloc.dupe(u8, lhs_magnitude);
        negative = lhs_sign < 0;
    } else if (lhs_sign == rhs_sign) {
        magnitude = try addDecimalMagnitudesAlloc(alloc, lhs_magnitude, rhs_magnitude);
        negative = lhs_sign < 0;
    } else switch (compareDecimalMagnitudes(lhs_magnitude, rhs_magnitude)) {
        .eq => return try alloc.dupe(u8, "0"),
        .gt => {
            magnitude = try subtractDecimalMagnitudesAlloc(alloc, lhs_magnitude, rhs_magnitude);
            negative = lhs_sign < 0;
        },
        .lt => {
            magnitude = try subtractDecimalMagnitudesAlloc(alloc, rhs_magnitude, lhs_magnitude);
            negative = rhs_sign < 0;
        },
    }
    errdefer alloc.free(magnitude);
    if (!negative) return magnitude;
    const signed = try alloc.alloc(u8, magnitude.len + 1);
    signed[0] = '-';
    @memcpy(signed[1..], magnitude);
    alloc.free(magnitude);
    return signed;
}

pub fn hashRelationalJson(
    alloc: std.mem.Allocator,
    raw: []const u8,
    table_schema: runtime_schema.TableSchema,
) !Digest {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .parse_numbers = false });
    defer parsed.deinit();
    return try hashRelationalParsedValue(alloc, parsed.value, table_schema);
}

fn hashRelationalColumnValue(
    alloc: std.mem.Allocator,
    hasher: *std.crypto.hash.Blake3,
    value: std.json.Value,
    column: runtime_schema.RelationalColumn,
    table_schema: runtime_schema.TableSchema,
) !void {
    if (value == .null) {
        hasher.update("n");
        return;
    }
    if (column.is_json or column.column_type == .json) {
        const canonical = try canonicalJsonValueAlloc(alloc, value);
        defer alloc.free(canonical);
        hashCanonicalJsonBytes(hasher, canonical);
        return;
    }
    switch (column.column_type) {
        .enumeration => {
            if (value != .string) return error.InvalidBatchRequest;
            const record = try runtime_schema.namedEnumBaseRecord(table_schema, column.named_type_id orelse return error.InvalidSchema);
            // The compatibility JSON hash boundary has no prepared row. Native
            // apply hashes prepared symbols directly; avoid allocating a type
            // directory merely to validate this bounded fallback label.
            const symbol = for (record.definition.labels) |label| {
                if (std.mem.eql(u8, label.text, value.string)) break label.id;
            } else return error.SqlInvalidTextRepresentation;
            hasher.update("antfly:sql-enum-symbol:v1\x00");
            hasher.update(&record.identity.origin_id);
            hashInt(hasher, u32, symbol);
        },
        .sql_array => {
            const kind = column.sql_element_type orelse return error.InvalidBatchRequest;
            var decoded = try @import("../../sql/array/wire.zig").decodeBorrowedWithModifier(alloc, kind, value, column.numeric_modifier, .{});
            defer decoded.deinit();
            const bytes = try @import("../../sql/array/storage.zig").encodeAlloc(alloc, decoded.value, .{});
            defer alloc.free(bytes);
            const view = try @import("../../common/sql_array_layout.zig").View.open(kind, bytes, .{});
            try @import("../../sql/array/storage.zig").updateLogicalHash(alloc, view, hasher);
        },
        .numrange, .daterange, .tsrange, .tstzrange => {
            if (value != .string) return error.InvalidBatchRequest;
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            const ranges = @import("../../sql/range/value.zig");
            var context: ranges.Context = .{ .alloc = scratch.allocator() };
            const range = try ranges.parseLeaky(&context, ranges.kindFromType(column.column_type).?, value.string);
            hasher.update("R");
            try ranges.hash(&context, range, hasher);
        },
        .numeric => {
            const numeric = @import("../../sql/numeric/value.zig");
            var ctx: numeric.Context = .{ .alloc = alloc };
            var parsed = try @import("../../sql/numeric/storage.zig").fromJson(&ctx, value);
            defer parsed.deinit();
            hasher.update("N");
            if (column.numeric_modifier) |modifier| {
                var constrained = try numeric.applyTypeModifier(&ctx, parsed.value, modifier);
                defer constrained.deinit();
                try numeric.hash(&ctx, constrained.value, hasher);
            } else try numeric.hash(&ctx, parsed.value, hasher);
        },
        .string, .blob, .geoshape => switch (value) {
            .string => |text| {
                hasher.update("s");
                hashBytes(hasher, text);
            },
            else => return error.InvalidBatchRequest,
        },
        .boolean => switch (value) {
            .bool => |flag| hasher.update(if (flag) "b1" else "b0"),
            else => return error.InvalidBatchRequest,
        },
        .integer => {
            const number = schema_api.documentIntegerToI64(value) orelse return error.InvalidBatchRequest;
            hasher.update("i");
            hashInt(hasher, i64, number);
        },
        .number => {
            const number = schema_api.documentNumberToF64(value) orelse return error.InvalidBatchRequest;
            hasher.update("f");
            hashInt(hasher, u64, if (number == 0) 0 else @bitCast(number));
        },
        .datetime => {
            const timestamp = schema_api.documentDateTimeToNs(value) orelse return error.InvalidBatchRequest;
            hasher.update("t");
            hashInt(hasher, u64, timestamp);
        },
        .geopoint => {
            if (value != .object or value.object.count() != 2) return error.InvalidBatchRequest;
            const lat = schema_api.documentNumberToF64(value.object.get("lat") orelse return error.InvalidBatchRequest) orelse return error.InvalidBatchRequest;
            const lon = schema_api.documentNumberToF64(value.object.get("lon") orelse return error.InvalidBatchRequest) orelse return error.InvalidBatchRequest;
            hasher.update("g");
            hashInt(hasher, u64, if (lat == 0) 0 else @bitCast(lat));
            hashInt(hasher, u64, if (lon == 0) 0 else @bitCast(lon));
        },
        .dense_vector => {
            if (value != .array) return error.InvalidBatchRequest;
            hasher.update("v");
            hashInt(hasher, u64, @intCast(value.array.items.len));
            for (value.array.items) |item| {
                const number = schema_api.documentNumberToF64(item) orelse return error.InvalidBatchRequest;
                const narrowed: f32 = @floatCast(number);
                if (!std.math.isFinite(narrowed)) return error.InvalidBatchRequest;
                hashInt(hasher, u32, if (narrowed == 0) 0 else @bitCast(narrowed));
            }
        },
        .json => unreachable,
    }
}

fn hashDenseVectorBytes(hasher: *std.crypto.hash.Blake3, bytes: []const u8) !void {
    if (bytes.len % @sizeOf(f32) != 0) return error.InvalidRelationalRow;
    hasher.update("v");
    hashInt(hasher, u64, @intCast(bytes.len / @sizeOf(f32)));
    var offset: usize = 0;
    while (offset < bytes.len) : (offset += 4) {
        const value: f32 = @bitCast(std.mem.readInt(u32, bytes[offset..][0..4], .little));
        if (!std.math.isFinite(value)) return error.InvalidRelationalRow;
        hashInt(hasher, u32, if (value == 0) 0 else @bitCast(value));
    }
}

fn hashValue(
    alloc: std.mem.Allocator,
    hasher: *std.crypto.hash.Blake3,
    value: std.json.Value,
) !void {
    switch (value) {
        .null => hasher.update("n"),
        .bool => |flag| hasher.update(if (flag) "b1" else "b0"),
        .integer => |number| {
            hasher.update("i");
            hashInt(hasher, i64, number);
        },
        .float => |number| {
            hasher.update("f");
            // JSON equality treats negative and positive zero as equal.
            const bits: u64 = if (number == 0) 0 else @bitCast(number);
            hashInt(hasher, u64, bits);
        },
        .number_string => |number| {
            hasher.update("r");
            hashBytes(hasher, number);
        },
        .string => |string| {
            hasher.update("s");
            hashBytes(hasher, string);
        },
        .array => |array| {
            hasher.update("a");
            hashInt(hasher, u64, @intCast(array.items.len));
            for (array.items) |item| try hashValue(alloc, hasher, item);
        },
        .object => |object| {
            hasher.update("o");
            const keys = try alloc.alloc([]const u8, comparableObjectFieldCount(object));
            defer alloc.free(keys);

            var key_index: usize = 0;
            var iterator = object.iterator();
            while (iterator.next()) |entry| {
                if (isIgnoredSystemField(entry.key_ptr.*)) continue;
                keys[key_index] = entry.key_ptr.*;
                key_index += 1;
            }
            stable_sort.sort([]const u8, keys, {}, lessThanString);
            hashInt(hasher, u64, @intCast(keys.len));
            for (keys) |key| {
                hashBytes(hasher, key);
                try hashValue(alloc, hasher, object.get(key).?);
            }
        },
    }
}

fn hashInt(hasher: *std.crypto.hash.Blake3, comptime T: type, value: T) void {
    var encoded: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &encoded, value, .little);
    hasher.update(&encoded);
}

fn hashBytes(hasher: *std.crypto.hash.Blake3, value: []const u8) void {
    hashInt(hasher, u64, @intCast(value.len));
    hasher.update(value);
}

fn comparableObjectFieldCount(object: std.json.ObjectMap) usize {
    var count: usize = 0;
    var iterator = object.iterator();
    while (iterator.next()) |entry| {
        if (!isIgnoredSystemField(entry.key_ptr.*)) count += 1;
    }
    return count;
}

fn isIgnoredSystemField(field: []const u8) bool {
    return std.mem.eql(u8, field, "_timestamp") or std.mem.eql(u8, field, "_id");
}

fn lessThanString(_: void, lhs: []const u8, rhs: []const u8) bool {
    return std.mem.lessThan(u8, lhs, rhs);
}

test "document content hash ignores field order and injected system fields" {
    const left = try hashJson(std.testing.allocator,
        \\{"title":"alpha","nested":{"count":2,"_timestamp":1},"tags":["a","b"]}
    );
    const right = try hashJson(std.testing.allocator,
        \\{"tags":["a","b"],"_id":"doc:a","nested":{"_timestamp":9,"count":2},"title":"alpha","_timestamp":1234}
    );
    try std.testing.expectEqualSlices(u8, &left, &right);
}

test "document content hash preserves meaningful JSON differences" {
    const base = try hashJson(std.testing.allocator,
        \\{"title":"alpha","tags":["a","b"]}
    );
    const changed = try hashJson(std.testing.allocator,
        \\{"title":"alpha","tags":["b","a"]}
    );
    try std.testing.expect(!std.mem.eql(u8, &base, &changed));
}

test "relational content hash follows typed logical values" {
    const schema = runtime_schema.TableSchema{
        .version = 7,
        .storage_mode = .relational,
        .relational_columns = &.{
            .{ .name = "score", .path = "score", .column_type = .number, .required = true },
            .{ .name = "when", .path = "when", .column_type = .datetime, .required = true },
        },
    };
    const numeric = try hashRelationalJson(std.testing.allocator, "{\"score\":1,\"when\":1000}", schema);
    const equivalent = try hashRelationalJson(std.testing.allocator, "{\"when\":\"1970-01-01T00:00:00.000001Z\",\"score\":1.0}", schema);
    try std.testing.expectEqualSlices(u8, &numeric, &equivalent);
}

test "relational JSON column hash uses canonical physical bytes" {
    const schema = runtime_schema.TableSchema{
        .version = 8,
        .storage_mode = .relational,
        .relational_columns = &.{
            .{
                .name = "payload",
                .path = "payload",
                .column_type = .json,
                .is_json = true,
                .json_kind = .object,
                .required = true,
            },
        },
    };
    const left = try hashRelationalJson(std.testing.allocator, "{\"payload\":{\"b\":2,\"a\":1}}", schema);
    const right = try hashRelationalJson(std.testing.allocator, "{\"payload\":{\"a\":1,\"b\":2}}", schema);
    try std.testing.expectEqualSlices(u8, &left, &right);
}

test "canonical JSON normalizes equivalent number spellings losslessly" {
    const alloc = std.testing.allocator;
    const inputs = [_][]const u8{
        "{\"n\":1}",
        "{\"n\":1.0}",
        "{\"n\":10e-1}",
        "{\"n\":0.1e1}",
    };
    for (inputs) |input| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, input, .{ .parse_numbers = false });
        defer parsed.deinit();
        const canonical = try canonicalJsonValueAlloc(alloc, parsed.value);
        defer alloc.free(canonical);
        try std.testing.expectEqualStrings("{\"n\":1}", canonical);
    }

    var negative_zero = try std.json.parseFromSlice(std.json.Value, alloc, "-0.000e999", .{ .parse_numbers = false });
    defer negative_zero.deinit();
    const canonical_zero = try canonicalJsonValueAlloc(alloc, negative_zero.value);
    defer alloc.free(canonical_zero);
    try std.testing.expectEqualStrings("0", canonical_zero);

    var huge = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        "10e999999999999999999998",
        .{ .parse_numbers = false },
    );
    defer huge.deinit();
    const canonical_huge = try canonicalJsonValueAlloc(alloc, huge.value);
    defer alloc.free(canonical_huge);
    try std.testing.expectEqualStrings("1e999999999999999999999", canonical_huge);
}

test "canonical JSON retains exact native float bytes across strict token decoding" {
    const alloc = std.testing.allocator;
    for ([_]struct { value: f64, expected: []const u8 }{
        .{ .value = -0.0, .expected = "0" },
        .{ .value = 0.5, .expected = "0.5" },
        .{ .value = 0.1, .expected = "0.1000000000000000055511151231257827021181583404541015625" },
        .{ .value = 1000000000000000128.0, .expected = "1000000000000000128" },
    }) |case| {
        const canonical = try canonicalJsonValueAlloc(alloc, .{ .float = case.value });
        defer alloc.free(canonical);
        try std.testing.expectEqualStrings(case.expected, canonical);
    }
    for ([_]f64{ @bitCast(@as(u64, 1)), -std.math.floatMin(f64), std.math.floatMax(f64) }) |value| {
        const canonical = try canonicalJsonValueAlloc(alloc, .{ .float = value });
        defer alloc.free(canonical);
        var decoded = try std.json.parseFromSlice(std.json.Value, alloc, canonical, .{ .parse_numbers = false });
        defer decoded.deinit();
        const encoded = try canonicalJsonValueAlloc(alloc, decoded.value);
        defer alloc.free(encoded);
        try std.testing.expectEqualStrings(canonical, encoded);
        try std.testing.expectEqual(@as(u64, @bitCast(value)), @as(u64, @bitCast(try std.fmt.parseFloat(f64, canonical))));
    }
}

test "relational JSON semantic hash ignores number spelling" {
    const schema = runtime_schema.TableSchema{
        .version = 9,
        .storage_mode = .relational,
        .relational_columns = &.{
            .{
                .name = "payload",
                .path = "payload",
                .column_type = .json,
                .is_json = true,
                .json_kind = .object,
                .required = true,
            },
        },
    };
    const left = try hashRelationalJson(std.testing.allocator, "{\"payload\":{\"n\":1}}", schema);
    const right = try hashRelationalJson(std.testing.allocator, "{\"payload\":{\"n\":1.0e0}}", schema);
    try std.testing.expectEqualSlices(u8, &left, &right);
}

test "canonical JSON iterative traversal preserves nested bytes and allocation cleanup" {
    const a = std.testing.allocator;
    const parsed = try std.json.parseFromSlice(std.json.Value, a, "{\"z\":1e0,\"a\":[{\"b\":2.0,\"a\":0.5},[],{},null,true,\"x\\n\"]}", .{ .parse_numbers = false });
    defer parsed.deinit();
    const Case = struct {
        fn run(alloc: std.mem.Allocator, value: std.json.Value) !void {
            const output = try canonicalJsonValueAlloc(alloc, value);
            defer alloc.free(output);
            try std.testing.expectEqualStrings("{\"a\":[{\"a\":0.5,\"b\":2},[],{},null,true,\"x\\n\"],\"z\":1}", output);
        }
    };
    try Case.run(a, parsed.value);
    try std.testing.checkAllAllocationFailures(a, Case.run, .{parsed.value});
}

test "canonical JSON deeply nested objects use heap frames" {
    const a = std.testing.allocator;
    const depth = 20000;
    var input: std.ArrayListUnmanaged(u8) = .empty;
    defer input.deinit(a);
    for (0..depth) |_| try input.appendSlice(a, "{\"v\":");
    try input.appendSlice(a, "null");
    try input.appendNTimes(a, '}', depth);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, input.items, .{});
    defer parsed.deinit();
    const output = try canonicalJsonValueAlloc(a, parsed.value);
    defer a.free(output);
    try std.testing.expectEqualStrings(input.items, output);
}

test "canonical JSON spilled traversal frames release failed allocations" {
    const a = std.testing.allocator;
    const depth = 128;
    var input: std.ArrayListUnmanaged(u8) = .empty;
    defer input.deinit(a);
    for (0..depth) |i| try input.appendSlice(a, if (i % 2 == 0) "[" else "{\"v\":");
    try input.appendSlice(a, "null");
    for (0..depth) |i| try input.append(a, if ((depth - i - 1) % 2 == 0) ']' else '}');
    const parsed = try std.json.parseFromSlice(std.json.Value, a, input.items, .{});
    defer parsed.deinit();
    const Case = struct {
        fn run(alloc: std.mem.Allocator, value: std.json.Value, expected: []const u8) !void {
            const output = try canonicalJsonValueAlloc(alloc, value);
            defer alloc.free(output);
            try std.testing.expectEqualStrings(expected, output);
        }
    };
    try Case.run(a, parsed.value, input.items);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Case.run, .{ parsed.value, input.items });
}
