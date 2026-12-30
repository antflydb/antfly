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

//! On-disk codec for a relational document's typed columns.
//!
//! Once that lifecycle is enabled, the base row is the document's projected
//! typed columns rather than a JSON blob; `db.get` will decode the row and
//! reconstruct JSON on read.
//!
//! A document is one relational base-row pair (one packed row), not a key-range
//! of per-column pairs: every synchronous reader (point lookup,
//! read-modify-write transform, vector `include_stored`) consumes the whole
//! document, so a packed value is a single atomic lookup/write and keeps shard
//! splits boundary-agnostic. The relational base-store facade exposes row and
//! column scans over this packed representation while the physical column layout
//! evolves.
//!
//! Version 2 binds a row to an immutable schema epoch and stores values by stable column ordinal,
//! so paths and types are not repeated in every row. Each row deterministically
//! chooses the smaller of a dense fixed/offset body and a sparse ordinal/payload
//! directory; both retain targeted projection without penalizing wide optional
//! schemas.
//!
//! AROW v2 is the first supported relational row format. Rows always carry a
//! schema version, semantic content hash, a canonical dense or sparse ordinal
//! body, and a physical checksum. Dense rows carry presence/null bitmaps;
//! sparse rows encode presence in their directory and the null bit alongside
//! each ordinal so physical size remains proportional to row density. There is
//! no schemaless or pre-v2 compatibility path.

const std = @import("std");
const stable_sort = @import("../../../common/stable_sort.zig");
const Allocator = std.mem.Allocator;
const enum_values = @import("../../../common/sql_enum_value.zig");
const named_types = @import("../../../system_catalog/named_types.zig");
const geo_mod = @import("../../../search/geo.zig");
const typed_dv = @import("../../../section/typed_doc_values.zig");
const runtime_schema = @import("../../schema.zig");
const document_content_hash = @import("../document_content_hash.zig");

pub const magic: [4]u8 = "AROW".*;
pub const ordinal_version: u32 = 2;

pub const semantic_hash_len: usize = std.crypto.hash.Blake3.digest_length;
// magic + format + schema epoch + reserved capabilities + semantic hash +
// resolved logical write timestamp. Bitmap and section sizes are schema-derived
// and are deliberately omitted. The timestamp is physical/system metadata: it
// participates in the checksum but never in the semantic content hash.
const ordinal_semantic_hash_offset: usize = 16;
const ordinal_write_timestamp_offset: usize = ordinal_semantic_hash_offset + semantic_hash_len;
const ordinal_header_len: usize = ordinal_write_timestamp_offset + @sizeOf(u64);
const checksum_len: usize = @sizeOf(u32);
const capability_sparse_slots: u32 = 1;
const capability_checksum_groups: u32 = 2;
const known_ordinal_capabilities: u32 = capability_sparse_slots | capability_checksum_groups;
const checksum_group_bytes: usize = 4096;
const checksum_group_threshold: usize = 64 * 1024;
const checksum_group_footer_len: usize = @sizeOf(u64) + checksum_len;
const sparse_entry_len: usize = @sizeOf(u32) * 2; // ordinal + payload start
const sparse_null_flag: u32 = 1 << 31;
const sparse_ordinal_mask: u32 = ~sparse_null_flag;

/// All sparse row hash paths must use the same stable bytewise column order.
pub fn sortCellsByName(cells: []Cell, columns: []const runtime_schema.RelationalColumn) void {
    stable_sort.sort(Cell, cells, columns, struct {
        fn lessThan(schema: []const runtime_schema.RelationalColumn, lhs: Cell, rhs: Cell) bool {
            return std.mem.lessThan(u8, schema[lhs.ordinal].name, schema[rhs.ordinal].name);
        }
    }.lessThan);
}

/// One reconstructable column value. Owns nothing: `path` and (for `bytes_val`)
/// the value bytes borrow either the caller's buffers (when serializing) or the
/// decoded `Row` storage (when reading).
pub const Cell = struct {
    /// Stable schema ordinal. Prepared rows are kept in ascending ordinal order,
    /// allowing sparse encoding to scale with fields present rather than schema
    /// width. `path` remains only for JSON reconstruction after decode.
    ordinal: u32,
    /// Dotted JSON path the value is emitted under during reconstruction.
    path: []const u8,
    value_type: typed_dv.ValueType,
    /// When true a `bytes_val` payload is already valid JSON (embedded
    /// verbatim); otherwise it is a plain string (JSON-escaped on read).
    is_json: bool = false,
    /// The byte payload is a canonical sequence of little-endian f32 values
    /// which reconstructs as a JSON number array rather than a JSON string.
    is_dense_vector: bool = false,
    /// Exact NUMERIC bytes, identified by the pinned layout rather than an
    /// on-row per-cell type tag. Never interpret these bytes as JSON or f64.
    is_numeric: bool = false,
    enum_record: ?*const named_types.Record = null,
    /// Element identity is supplied by the pinned immutable layout, not read
    /// from an untrusted payload or inferred from JSON shape.
    sql_array_element_type: ?@import("../../../common/sql_builtin_type.zig").Type = null,
    /// Range identity is pinned by the immutable column layout; payload bytes
    /// never infer their subtype or become a JSON string by accident.
    sql_range_kind: ?@import("../../../sql/range/value.zig").Kind = null,
    /// Distinguishes an explicitly stored JSON null from an absent column.
    /// `value_type` retains the declared physical type; `value` is ignored.
    is_null: bool = false,
    value: typed_dv.TypedValue,
};

/// Immutable addressing metadata compiled once per schema epoch. It turns a
/// column ordinal into either a fixed byte offset or a variable offset-table
/// slot without rescanning all preceding columns for every projected value.
pub const PhysicalLayout = struct {
    alloc: Allocator,
    schema_version: u32,
    /// Immutable semantic layout identity, independent only of schema version.
    /// Computed during epoch construction; row evaluation never serializes it.
    identity_layout_digest: [32]u8,
    schema_digest: [32]u8,
    column_count: u32,
    bitmap_len: u32,
    fixed_len: u32,
    variable_count: u32,
    fixed_offsets: []u32,
    variable_indexes: []u32,
    /// Column ordinals sorted by logical name for stable semantic hashing.
    hash_ordinals: []u32,
    /// Required columns, in physical ordinal order, for sparse validation.
    required_ordinals: []u32,
    enum_views: []enum_values.View,
    enum_indexes: []u32,
    /// Logical leaf IDs fence cached root lookups without rewalking domain DAGs.
    enum_column_type_ids: []u64,

    const not_applicable = std.math.maxInt(u32);

    pub fn schemaDigest(alloc: Allocator, table_schema: runtime_schema.TableSchema) ![32]u8 {
        const encoded = try runtime_schema.serializeSchema(alloc, table_schema);
        defer alloc.free(encoded);
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(encoded, &digest, .{});
        return digest;
    }

    pub fn identityLayoutDigest(alloc: Allocator, table_schema: runtime_schema.TableSchema) ![32]u8 {
        var normalized = table_schema;
        normalized.version = 0;
        const encoded = try runtime_schema.serializeSchema(alloc, normalized);
        defer alloc.free(encoded);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly:row-policy-identity-layout:v1\x00");
        hash.update(encoded);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest;
    }

    pub fn init(alloc: Allocator, table_schema: runtime_schema.TableSchema) !PhysicalLayout {
        const columns = table_schema.relational_columns;
        if (columns.len > sparse_null_flag) return error.InvalidSchema;
        const column_count = std.math.cast(u32, columns.len) orelse return error.InvalidSchema;
        const fixed_offsets = try alloc.alloc(u32, columns.len);
        errdefer alloc.free(fixed_offsets);
        const variable_indexes = try alloc.alloc(u32, columns.len);
        errdefer alloc.free(variable_indexes);
        const hash_ordinals = try alloc.alloc(u32, columns.len);
        errdefer alloc.free(hash_ordinals);
        var enum_count: usize = 0;
        for (table_schema.named_types) |record| enum_count += @intFromBool(record.definition == .labels);
        const enum_views = try alloc.alloc(enum_values.View, enum_count);
        var enum_initialized: usize = 0;
        errdefer {
            for (enum_views[0..enum_initialized]) |*view| view.deinit(alloc);
            alloc.free(enum_views);
        }
        for (table_schema.named_types) |record| {
            if (record.definition != .labels) continue;
            enum_views[enum_initialized] = try enum_values.View.init(alloc, record);
            enum_initialized += 1;
        }
        const enum_indexes = try alloc.alloc(u32, if (enum_views.len == 0) 0 else columns.len);
        errdefer alloc.free(enum_indexes);
        @memset(enum_indexes, not_applicable);
        const enum_column_type_ids = try alloc.alloc(u64, enum_indexes.len);
        errdefer alloc.free(enum_column_type_ids);
        @memset(enum_column_type_ids, 0);
        var physical_bases: std.AutoHashMapUnmanaged(u64, runtime_schema.RelationalColumn) = .empty;
        defer physical_bases.deinit(alloc);
        for (columns, 0..) |column, ordinal| {
            if (column.column_type == .enumeration and column.named_type_id == null) return error.InvalidSchema;
            if (column.named_type_id) |id| {
                const entry = try physical_bases.getOrPut(alloc, id);
                if (!entry.found_existing) entry.value_ptr.* = try runtime_schema.namedTypeBase(table_schema, id);
                const base = entry.value_ptr.*;
                if (column.column_type != base.column_type or column.sql_element_type != base.sql_element_type or
                    !@import("../../../common/sql_builtin_type.zig").NumericModifier.eql(column.numeric_modifier, base.numeric_modifier)) return error.InvalidSchema;
                if (column.column_type == .enumeration) {
                    enum_column_type_ids[ordinal] = id;
                    const root_id = base.named_type_id orelse return error.InvalidSchema;
                    const index = for (enum_views, 0..) |view, i| {
                        if (view.record.identity.id == root_id) break i;
                    } else return error.InvalidSchema;
                    enum_indexes[ordinal] = @intCast(index);
                }
            }
        }
        var required_count: usize = 0;
        for (columns) |column| required_count += @intFromBool(column.required);
        const required_ordinals = try alloc.alloc(u32, required_count);
        errdefer alloc.free(required_ordinals);
        var fixed_pos: usize = 0;
        var variable_index: usize = 0;
        var required_index: usize = 0;
        for (columns, 0..) |column, ordinal| {
            hash_ordinals[ordinal] = @intCast(ordinal);
            if (column.required) {
                required_ordinals[required_index] = @intCast(ordinal);
                required_index += 1;
            }
            if (isVariableColumn(column)) {
                fixed_offsets[ordinal] = not_applicable;
                variable_indexes[ordinal] = std.math.cast(u32, variable_index) orelse return error.InvalidSchema;
                variable_index += 1;
            } else {
                fixed_offsets[ordinal] = std.math.cast(u32, fixed_pos) orelse return error.InvalidSchema;
                variable_indexes[ordinal] = not_applicable;
                fixed_pos = std.math.add(usize, fixed_pos, fixedColumnWidth(column)) catch return error.InvalidSchema;
            }
        }
        stable_sort.sort(u32, hash_ordinals, columns, struct {
            fn lessThan(schema_columns: []const runtime_schema.RelationalColumn, lhs: u32, rhs: u32) bool {
                return std.mem.lessThan(u8, schema_columns[lhs].name, schema_columns[rhs].name);
            }
        }.lessThan);
        return .{
            .alloc = alloc,
            .schema_version = table_schema.version,
            .identity_layout_digest = try identityLayoutDigest(alloc, table_schema),
            .schema_digest = try schemaDigest(alloc, table_schema),
            .column_count = column_count,
            .bitmap_len = std.math.cast(u32, (columns.len + 7) / 8) orelse return error.InvalidSchema,
            .fixed_len = std.math.cast(u32, fixed_pos) orelse return error.InvalidSchema,
            .variable_count = std.math.cast(u32, variable_index) orelse return error.InvalidSchema,
            .fixed_offsets = fixed_offsets,
            .variable_indexes = variable_indexes,
            .hash_ordinals = hash_ordinals,
            .required_ordinals = required_ordinals,
            .enum_views = enum_views,
            .enum_indexes = enum_indexes,
            .enum_column_type_ids = enum_column_type_ids,
        };
    }

    pub fn deinit(self: *PhysicalLayout) void {
        self.alloc.free(self.fixed_offsets);
        self.alloc.free(self.variable_indexes);
        self.alloc.free(self.hash_ordinals);
        self.alloc.free(self.required_ordinals);
        for (self.enum_views) |*view| view.deinit(self.alloc);
        self.alloc.free(self.enum_views);
        self.alloc.free(self.enum_indexes);
        self.alloc.free(self.enum_column_type_ids);
        self.* = undefined;
    }

    pub fn enumView(self: *const PhysicalLayout, ordinal: usize) ?*const enum_values.View {
        if (ordinal >= self.enum_indexes.len) return null;
        const index = self.enum_indexes[ordinal];
        return if (index == not_applicable) null else &self.enum_views[index];
    }

    pub fn enumRecordForColumn(self: *const PhysicalLayout, column: runtime_schema.RelationalColumn, ordinal: usize) !*const named_types.Record {
        if (column.column_type != .enumeration or ordinal >= self.enum_column_type_ids.len or
            column.named_type_id == null or self.enum_column_type_ids[ordinal] != column.named_type_id.?) return error.InvalidRelationalRow;
        return &(self.enumView(ordinal) orelse return error.InvalidRelationalRow).record;
    }

    /// Resolve a logical top-level name without rebuilding a map per request.
    /// `hash_ordinals` is already name-sorted for semantic hashing, so it also
    /// serves as the immutable epoch's projection index.
    pub fn ordinalForName(
        self: *const PhysicalLayout,
        columns: []const runtime_schema.RelationalColumn,
        name: []const u8,
    ) ?usize {
        if (columns.len != self.hash_ordinals.len) return null;
        var lower: usize = 0;
        var upper: usize = self.hash_ordinals.len;
        while (lower < upper) {
            const middle = lower + (upper - lower) / 2;
            const ordinal: usize = self.hash_ordinals[middle];
            switch (std.mem.order(u8, columns[ordinal].name, name)) {
                .lt => lower = middle + 1,
                .gt => upper = middle,
                .eq => return ordinal,
            }
        }
        return null;
    }
};

/// A request's exact field selection resolved once against an immutable schema
/// epoch. Ordinals retain caller order and are deduplicated during compilation.
pub const OrdinalProjectionPlan = struct {
    alloc: Allocator,
    schema_version: u32,
    ordinals: []u32,

    pub fn init(
        alloc: Allocator,
        table_schema: runtime_schema.TableSchema,
        layout: *const PhysicalLayout,
        fields: []const []const u8,
    ) !OrdinalProjectionPlan {
        if (layout.schema_version != table_schema.version or
            layout.column_count != table_schema.relational_columns.len)
            return error.RelationalRowSchemaMismatch;
        const ordinals = try alloc.alloc(u32, fields.len);
        errdefer alloc.free(ordinals);
        var emitted = std.AutoHashMapUnmanaged(u32, void).empty;
        defer emitted.deinit(alloc);
        try emitted.ensureTotalCapacity(alloc, std.math.cast(u32, fields.len) orelse
            return error.InvalidArgument);
        var count: usize = 0;
        for (fields) |field| {
            const ordinal = layout.ordinalForName(table_schema.relational_columns, field) orelse continue;
            const result = emitted.getOrPutAssumeCapacity(@intCast(ordinal));
            if (result.found_existing) continue;
            ordinals[count] = @intCast(ordinal);
            count += 1;
        }
        return .{
            .alloc = alloc,
            .schema_version = table_schema.version,
            .ordinals = try alloc.realloc(ordinals, count),
        };
    }

    pub fn deinit(self: *OrdinalProjectionPlan) void {
        self.alloc.free(self.ordinals);
        self.* = undefined;
    }
};

/// True if `value` begins with the typed-row magic. Lets the KV read chokepoint
/// tell a serialized relational row apart from any other stored value without a
/// schema lookup.
pub fn looksLikeRow(value: []const u8) bool {
    return value.len >= magic.len and std.mem.eql(u8, value[0..magic.len], &magic);
}

/// Encode the schema-bound ordinal row format. Paths and physical types live
/// in the immutable schema layout rather than being repeated in every row.
/// Offsets are emitted for variable-width ordinals; a compiled physical layout
/// supplies direct fixed offsets and variable-table indexes for projection.
pub fn serializeOrdinal(
    alloc: Allocator,
    schema_version: u32,
    columns: []const runtime_schema.RelationalColumn,
    cells: []const Cell,
    semantic_hash: [semantic_hash_len]u8,
) ![]u8 {
    return try serializeOrdinalInternal(alloc, schema_version, columns, cells, semantic_hash, null, true, true);
}

/// Trusted encoder for cells projected from an already-parsed and validated
/// PreparedRow. It retains type/layout checks but does not parse JSON-backed
/// cells again merely to prove that generated canonical JSON is valid.
pub fn serializePreparedOrdinal(
    alloc: Allocator,
    schema_version: u32,
    columns: []const runtime_schema.RelationalColumn,
    cells: []const Cell,
    semantic_hash: [semantic_hash_len]u8,
) ![]u8 {
    return try serializeOrdinalInternal(alloc, schema_version, columns, cells, semantic_hash, null, false, true);
}

pub fn serializePreparedOrdinalWithLayout(
    alloc: Allocator,
    schema_version: u32,
    columns: []const runtime_schema.RelationalColumn,
    cells: []const Cell,
    semantic_hash: [semantic_hash_len]u8,
    layout: *const PhysicalLayout,
) ![]u8 {
    if (layout.schema_version != schema_version or layout.column_count != columns.len)
        return error.RelationalRowSchemaMismatch;
    return try serializeOrdinalInternal(alloc, schema_version, columns, cells, semantic_hash, layout, false, true);
}

/// PreparedRow computes the logical digest from the same resolved ordinal
/// values immediately after body construction. Leave the checksum slot pending
/// so installing that digest performs the row's only CRC pass.
pub fn serializePreparedOrdinalDeferredHash(
    alloc: Allocator,
    schema_version: u32,
    columns: []const runtime_schema.RelationalColumn,
    cells: []const Cell,
    layout: ?*const PhysicalLayout,
) ![]u8 {
    const zero_hash = std.mem.zeroes([semantic_hash_len]u8);
    if (layout) |compiled| {
        if (compiled.schema_version != schema_version or compiled.column_count != columns.len)
            return error.RelationalRowSchemaMismatch;
    }
    return try serializeOrdinalInternal(alloc, schema_version, columns, cells, zero_hash, layout, false, false);
}

fn serializeOrdinalInternal(
    alloc: Allocator,
    schema_version: u32,
    columns: []const runtime_schema.RelationalColumn,
    cells: []const Cell,
    semantic_hash: [semantic_hash_len]u8,
    layout: ?*const PhysicalLayout,
    validate_json_cells: bool,
    finalize_checksum: bool,
) ![]u8 {
    if (columns.len > sparse_null_flag) return error.InvalidRelationalRow;
    _ = std.math.cast(u32, columns.len) orelse return error.InvalidRelationalRow;
    const bitmap_len: usize = if (layout) |compiled| compiled.bitmap_len else (columns.len + 7) / 8;
    const fixed_len: usize = if (layout) |compiled| compiled.fixed_len else try fixedSectionLen(columns);
    const variable_count: usize = if (layout) |compiled| compiled.variable_count else countVariableColumns(columns);
    const offsets_len = if (variable_count == 0)
        0
    else
        try std.math.mul(usize, variable_count + 1, @sizeOf(u32));
    var variable_payload_len: usize = 0;
    var sparse_payload_len: usize = 0;
    var previous_ordinal: ?u32 = null;
    for (cells) |cell| {
        if (cell.ordinal >= columns.len or
            (previous_ordinal != null and cell.ordinal <= previous_ordinal.?))
            return error.InvalidRelationalRow;
        previous_ordinal = cell.ordinal;
        const column = columns[cell.ordinal];
        if (!std.mem.eql(u8, cell.path, column.path) or
            cell.value_type != columnValueType(column.column_type) or
            cell.is_json != column.is_json or
            cell.is_dense_vector != (column.column_type == .dense_vector) or
            cell.is_numeric != (column.column_type == .numeric) or
            cell.sql_array_element_type != (if (column.column_type == .sql_array) column.sql_element_type else null) or
            cell.sql_range_kind != @import("../../../sql/range/value.zig").kindFromType(column.column_type))
            return error.InvalidRelationalRow;
        var physical_column = column;
        if (cell.enum_record) |record| if (layout) |compiled| {
            const declared = try compiled.enumRecordForColumn(column, cell.ordinal);
            if (record.identity.id != declared.identity.id or !std.mem.eql(u8, &record.identity.origin_id, &declared.identity.origin_id)) return error.InvalidRelationalRow;
            if (!cell.is_null) _ = try declared.definition.byId(std.math.cast(u32, cell.value.i64_val) orelse return error.InvalidSqlEnumSymbol);
            physical_column.named_type_id = declared.identity.id;
        };
        if (validate_json_cells) try validateCell(alloc, cell);
        try validateSqlCell(physical_column, cell, true);
        if (!cell.is_null and isVariableColumn(column)) {
            const bytes = switch (cell.value) {
                .bytes_val => |value| value,
                else => return error.InvalidRelationalRow,
            };
            variable_payload_len = std.math.add(usize, variable_payload_len, bytes.len) catch
                return error.InvalidRelationalRow;
        }
        if (!cell.is_null) {
            const payload_len = if (isVariableColumn(column)) cell.value.bytes_val.len else fixedColumnWidth(column);
            sparse_payload_len = std.math.add(usize, sparse_payload_len, payload_len) catch
                return error.InvalidRelationalRow;
        }
    }
    _ = std.math.cast(u32, variable_payload_len) orelse return error.InvalidRelationalRow;
    _ = std.math.cast(u32, sparse_payload_len) orelse return error.InvalidRelationalRow;

    const bitmap_sections_len = std.math.mul(usize, 2, bitmap_len) catch return error.InvalidRelationalRow;
    const dense_static_len = try serializedLenAdd(fixed_len, offsets_len);
    const dense_body_len = try serializedLenAdd(dense_static_len, variable_payload_len);
    const sparse_entries_len = try std.math.mul(usize, cells.len, sparse_entry_len);
    const sparse_directory_len = try serializedLenAdd(
        @sizeOf(u32) * 2,
        sparse_entries_len,
    );
    const sparse_body_len = try serializedLenAdd(sparse_directory_len, sparse_payload_len);
    // The representation is selected solely from schema and logical presence,
    // making canonical re-encoding deterministic across processes.
    const dense_storage_len = try serializedLenAdd(bitmap_sections_len, dense_body_len);
    const sparse = sparse_body_len < dense_storage_len;
    const body_len = try serializedLenAdd(
        ordinal_header_len,
        if (sparse) sparse_body_len else dense_storage_len,
    );
    const grouped = body_len >= checksum_group_threshold;
    const capabilities: u32 = (if (sparse) capability_sparse_slots else @as(u32, 0)) |
        (if (grouped) capability_checksum_groups else @as(u32, 0));
    const trailer_len = if (grouped)
        try serializedLenAdd(try std.math.mul(usize, checksumGroupCount(body_len), checksum_len), checksum_group_footer_len)
    else
        checksum_len;
    const total_len = try serializedLenAdd(body_len, trailer_len);
    const out = try alloc.alloc(u8, total_len);
    errdefer alloc.free(out);
    var pos: usize = 0;
    @memcpy(out[pos..][0..magic.len], &magic);
    pos += magic.len;
    writeU32(out, &pos, ordinal_version);
    writeU32(out, &pos, schema_version);
    writeU32(out, &pos, capabilities);
    @memcpy(out[pos..][0..semantic_hash.len], &semantic_hash);
    pos += semantic_hash.len;
    writeU64(out, &pos, 0);
    if (sparse) {
        writeU32(out, &pos, @intCast(cells.len));
        const entries_start = pos;
        pos += sparse_entries_len;
        const terminal_offset_pos = pos;
        pos += @sizeOf(u32);
        const sparse_payload = out[pos..][0..sparse_payload_len];
        pos += sparse_payload_len;

        var payload_pos: usize = 0;
        for (cells, 0..) |cell, cell_index| {
            const ordinal: usize = cell.ordinal;
            const column = columns[ordinal];
            const entry_pos = entries_start + cell_index * sparse_entry_len;
            const encoded_ordinal: u32 = @as(u32, @intCast(ordinal)) |
                (if (cell.is_null) sparse_null_flag else 0);
            std.mem.writeInt(u32, out[entry_pos..][0..4], encoded_ordinal, .little);
            std.mem.writeInt(u32, out[entry_pos + 4 ..][0..4], @intCast(payload_pos), .little);
            if (!cell.is_null) {
                if (isVariableColumn(column)) {
                    const bytes = cell.value.bytes_val;
                    @memcpy(sparse_payload[payload_pos..][0..bytes.len], bytes);
                    payload_pos += bytes.len;
                } else {
                    const width = fixedColumnWidth(column);
                    try encodeOrdinalFixed(sparse_payload[payload_pos..][0..width], cell);
                    payload_pos += width;
                }
            }
        }
        std.mem.writeInt(u32, out[terminal_offset_pos..][0..4], @intCast(payload_pos), .little);
        std.debug.assert(payload_pos == sparse_payload_len);
    } else {
        const present = out[pos..][0..bitmap_len];
        @memset(present, 0);
        pos += bitmap_len;
        const nulls = out[pos..][0..bitmap_len];
        @memset(nulls, 0);
        pos += bitmap_len;
        const fixed = out[pos..][0..fixed_len];
        @memset(fixed, 0);
        pos += fixed_len;
        const offsets_start = pos;
        pos += offsets_len;
        const variable_payload = out[pos..][0..variable_payload_len];
        pos += variable_payload_len;

        var cell_index: usize = 0;
        var fixed_pos: usize = 0;
        var variable_index: usize = 0;
        var variable_pos: usize = 0;
        for (columns, 0..) |column, ordinal| {
            const variable = isVariableColumn(column);
            if (variable) std.mem.writeInt(u32, out[offsets_start + variable_index * 4 ..][0..4], @intCast(variable_pos), .little);
            if (cell_index < cells.len) {
                const cell = cells[cell_index];
                if (cell.ordinal == ordinal) {
                    setBitmapBit(present, ordinal);
                    if (cell.is_null) {
                        setBitmapBit(nulls, ordinal);
                    } else if (variable) {
                        const bytes = cell.value.bytes_val;
                        @memcpy(variable_payload[variable_pos..][0..bytes.len], bytes);
                        variable_pos += bytes.len;
                    } else {
                        const width = fixedColumnWidth(column);
                        try encodeOrdinalFixed(fixed[fixed_pos..][0..width], cell);
                    }
                    cell_index += 1;
                }
            }
            if (variable) {
                variable_index += 1;
                std.mem.writeInt(u32, out[offsets_start + variable_index * 4 ..][0..4], @intCast(variable_pos), .little);
            } else fixed_pos += fixedColumnWidth(column);
        }
        std.debug.assert(fixed_pos == fixed_len and variable_index == variable_count and variable_pos == variable_payload_len);
    }
    std.debug.assert(pos == body_len);
    @memset(out[pos..], 0);
    if (grouped) std.mem.writeInt(u64, out[out.len - checksum_group_footer_len ..][0..8], body_len, .little);
    if (finalize_checksum) try finalizeOrdinalChecksum(out);
    return out;
}

fn checksumGroupCount(body_len: usize) usize {
    return body_len / checksum_group_bytes + @intFromBool(body_len % checksum_group_bytes != 0);
}

/// Large rows append one CRC per 4 KiB body group, then body length and a CRC
/// over that directory. Authenticating the directory and selected groups is
/// sufficient for projection; full reads/scrubbing verify every group. Small
/// rows retain one CRC with no directory or extra space/CPU overhead.
const ChecksumGroups = struct {
    body: []const u8,
    directory: []const u8,

    fn init(value: []const u8, verify_directory: bool) !?@This() {
        if (value.len < ordinal_header_len + checksum_len) return error.InvalidRelationalRow;
        if (std.mem.readInt(u32, value[12..16], .little) & capability_checksum_groups == 0) return null;
        if (value.len < ordinal_header_len + checksum_group_footer_len) return error.InvalidRelationalRow;
        const body_len = std.math.cast(usize, std.mem.readInt(u64, value[value.len - checksum_group_footer_len ..][0..8], .little)) orelse return error.InvalidRelationalRow;
        if (body_len < checksum_group_threshold or body_len > value.len - checksum_group_footer_len) return error.InvalidRelationalRow;
        const directory = value[body_len .. value.len - checksum_group_footer_len];
        if (directory.len / checksum_len != checksumGroupCount(body_len) or directory.len % checksum_len != 0) return error.InvalidRelationalRow;
        if (verify_directory and @import("antfly_hash").Crc32.hash(value[body_len .. value.len - checksum_len]) != std.mem.readInt(u32, value[value.len - checksum_len ..][0..4], .little)) return error.RelationalRowChecksumMismatch;
        return .{ .body = value[0..body_len], .directory = directory };
    }

    fn verify(self: @This(), start: usize, end: usize) !void {
        if (start > end or end > self.body.len) return error.InvalidRelationalRow;
        if (start == end) return;
        for (start / checksum_group_bytes..checksumGroupCount(end)) |i| {
            const offset = i * checksum_group_bytes;
            const bytes = self.body[offset..][0..@min(checksum_group_bytes, self.body.len - offset)];
            if (@import("antfly_hash").Crc32.hash(bytes) != std.mem.readInt(u32, self.directory[i * checksum_len ..][0..4], .little)) return error.RelationalRowChecksumMismatch;
        }
    }
};

fn verifyOrdinalChecksum(value: []const u8) !void {
    if (try ChecksumGroups.init(value, true)) |groups| return groups.verify(0, groups.body.len);
    const stored = std.mem.readInt(u32, value[value.len - checksum_len ..][0..4], .little);
    if (@import("antfly_hash").Crc32.hash(value[0 .. value.len - checksum_len]) != stored) return error.RelationalRowChecksumMismatch;
}

fn finalizeOrdinalChecksum(value: []u8) !void {
    if (try ChecksumGroups.init(value, false)) |groups| {
        for (0..checksumGroupCount(groups.body.len)) |i| {
            const offset = i * checksum_group_bytes;
            const bytes = groups.body[offset..][0..@min(checksum_group_bytes, groups.body.len - offset)];
            std.mem.writeInt(u32, value[groups.body.len + i * checksum_len ..][0..4], @import("antfly_hash").Crc32.hash(bytes), .little);
        }
        std.mem.writeInt(u32, value[value.len - checksum_len ..][0..4], @import("antfly_hash").Crc32.hash(value[groups.body.len .. value.len - checksum_len]), .little);
    } else std.mem.writeInt(u32, value[value.len - checksum_len ..][0..4], @import("antfly_hash").Crc32.hash(value[0 .. value.len - checksum_len]), .little);
}

pub fn rowSchemaVersion(value: []const u8) !u32 {
    if (!looksLikeRow(value)) return error.InvalidRelationalRow;
    if (value.len < 8) return error.InvalidRelationalRow;
    var pos: usize = magic.len;
    const row_version = readU32(value, &pos);
    if (row_version != ordinal_version or value.len < ordinal_header_len + checksum_len)
        return error.UnsupportedRelationalRowVersion;
    return readU32(value, &pos);
}

/// Return the canonical logical digest embedded by AROW v2. Verify the physical
/// checksum before trusting it: a same-content overwrite should repair a
/// damaged row, not mistake an intact digest header for intact payload bytes.
pub fn rowSemanticHash(value: []const u8) ![semantic_hash_len]u8 {
    const digest = try rowSemanticHashTrusted(value);
    try verifyOrdinalChecksum(value);
    return digest;
}

/// Read the embedded semantic digest after the caller has already performed a
/// strict row decode in the same storage snapshot.
pub fn rowSemanticHashTrusted(value: []const u8) ![semantic_hash_len]u8 {
    if (!looksLikeRow(value)) return error.InvalidRelationalRow;
    if (value.len < 8) return error.InvalidRelationalRow;
    var pos: usize = magic.len;
    const row_version = readU32(value, &pos);
    if (row_version != ordinal_version or value.len < ordinal_header_len + checksum_len)
        return error.UnsupportedRelationalRowVersion;
    _ = readU32(value, &pos); // schema version
    if (readU32(value, &pos) & ~known_ordinal_capabilities != 0) return error.UnsupportedRelationalRowVersion;
    std.debug.assert(pos == ordinal_semantic_hash_offset);
    var digest: [semantic_hash_len]u8 = undefined;
    @memcpy(&digest, value[pos..][0..semantic_hash_len]);
    return digest;
}

/// Return the resolved timestamp used for TTL visibility. The strict variant
/// authenticates the complete physical row before exposing system metadata.
pub fn rowWriteTimestampNs(value: []const u8) !u64 {
    const timestamp = try rowWriteTimestampNsTrusted(value);
    try verifyOrdinalChecksum(value);
    return timestamp;
}

pub fn rowWriteTimestampNsTrusted(value: []const u8) !u64 {
    _ = try rowSemanticHashTrusted(value);
    return std.mem.readInt(u64, value[ordinal_write_timestamp_offset..][0..@sizeOf(u64)], .little);
}

/// Install the semantic digest after a PreparedRow has encoded its already
/// validated ordinal cells. Updating the physical checksum keeps the operation
/// equivalent to supplying the digest to the encoder without a second row
/// traversal.
pub fn setOrdinalSemanticHash(value: []u8, digest: [semantic_hash_len]u8) !void {
    const timestamp_ns = try rowWriteTimestampNsTrusted(value);
    try finalizeOrdinalMetadata(value, digest, timestamp_ns);
}

/// Install all mutable header metadata and authenticate the physical row in a
/// single pass. PreparedRow deliberately leaves the checksum pending until the
/// request timestamp is known so large JSON/vector/blob payloads are not swept
/// twice merely to patch two adjacent header fields.
pub fn finalizeOrdinalMetadata(
    value: []u8,
    digest: [semantic_hash_len]u8,
    timestamp_ns: u64,
) !void {
    if (value.len < ordinal_header_len + checksum_len or !looksLikeRow(value))
        return error.InvalidRelationalRow;
    var pos: usize = magic.len;
    if (readU32(value, &pos) != ordinal_version) return error.UnsupportedRelationalRowVersion;
    _ = readU32(value, &pos);
    if (readU32(value, &pos) & ~known_ordinal_capabilities != 0) return error.UnsupportedRelationalRowVersion;
    @memcpy(value[ordinal_semantic_hash_offset..][0..semantic_hash_len], &digest);
    std.mem.writeInt(u64, value[ordinal_write_timestamp_offset..][0..@sizeOf(u64)], timestamp_ns, .little);
    try finalizeOrdinalChecksum(value);
}

/// Install request-resolved system metadata after preparation. This remains
/// separate from the semantic digest so identical logical rows retain the same
/// user-visible hash when their write/expiry timestamp changes.
pub fn setOrdinalWriteTimestampNs(value: []u8, timestamp_ns: u64) !void {
    const digest = try rowSemanticHashTrusted(value);
    try finalizeOrdinalMetadata(value, digest, timestamp_ns);
}

pub fn reconstructOrdinalValueAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
) ![]u8 {
    const parsed = try parseOrdinal(value, table_schema);
    return try reconstructParsedOrdinalValueAlloc(alloc, parsed, table_schema);
}

fn reconstructParsedOrdinalValueAlloc(
    alloc: Allocator,
    parsed: ParsedOrdinal,
    table_schema: runtime_schema.TableSchema,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    var needs_comma = false;
    var iterator = OrdinalCellIterator{ .parsed = parsed, .table_schema = table_schema };
    while (try iterator.next()) |cell| {
        try appendValidatedCellValue(alloc, &out, cell, needs_comma);
        needs_comma = true;
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn reconstructOrdinalValueWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) ![]u8 {
    const parsed = try parseOrdinalWithLayoutRead(value, table_schema, layout);
    return try reconstructParsedOrdinalValueAlloc(alloc, parsed, table_schema);
}

/// Measure through the same cell writer as ordinary reconstruction. Packed
/// strings, vectors and arrays can expand in JSON; encoded row length is not
/// an admission bound for the logical document.
pub fn reconstructOrdinalValueWithLayoutLimitedAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    max_bytes: usize,
) ![]u8 {
    const parsed = try parseOrdinalWithLayoutRead(value, table_schema, layout);
    var counter = std.Io.Writer.Discarding.init(&.{});
    try counter.writer.writeByte('{');
    var iterator = OrdinalCellIterator{ .parsed = parsed, .table_schema = table_schema };
    var comma = false;
    while (try iterator.next()) |cell| {
        try writeCellMember(alloc, &counter.writer, cell, comma);
        if (counter.fullCount() >= max_bytes) return error.StreamTooLong; // reserve closing brace
        comma = true;
    }
    try counter.writer.writeByte('}');
    if (counter.fullCount() > max_bytes) return error.StreamTooLong;
    const output = try alloc.alloc(u8, @intCast(counter.fullCount()));
    errdefer alloc.free(output);
    var writer = std.Io.Writer.fixed(output);
    try writer.writeByte('{');
    iterator = .{ .parsed = parsed, .table_schema = table_schema };
    comma = false;
    while (try iterator.next()) |cell| {
        try writeCellMember(alloc, &writer, cell, comma);
        comma = true;
    }
    try writer.writeByte('}');
    return output;
}

/// Logical JSON source plus its already-decoded tree for callers that need
/// both representations without reparsing the reconstructed document.
pub const MaterializedOrdinalDocument = struct {
    json: []u8,
    root: std.json.Value,
    root_arena: *std.heap.ArenaAllocator,

    pub fn retainedBytes(self: *const @This()) usize {
        return self.json.len +| self.root_arena.queryCapacity();
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.json);
        self.root_arena.deinit();
        alloc.destroy(self.root_arena);
        self.* = undefined;
    }
};

/// Owned logical tree for consumers that never persist the reconstructed JSON
/// source (for example full-text backfill). Keeping this separate prevents an
/// O(row bytes) stringify allocation for every row in a rebuild.
pub const MaterializedOrdinalRoot = struct {
    root: std.json.Value,
    root_arena: *std.heap.ArenaAllocator,

    pub fn retainedBytes(self: *const @This()) usize {
        return self.root_arena.queryCapacity();
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.root_arena.deinit();
        alloc.destroy(self.root_arena);
        self.* = undefined;
    }
};

pub fn materializeOrdinalRootWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !MaterializedOrdinalRoot {
    const parsed = try parseOrdinalWithLayoutRead(value, table_schema, layout);
    return try materializeParsedOrdinalRootAlloc(alloc, parsed, table_schema);
}

/// Restore boundary that authenticates and canonically validates one physical
/// row while constructing the public-validator tree from the same typed-cell
/// traversal. This avoids separately decoding the row for integrity and schema
/// validation while preserving the semantic-hash/physical-checksum split.
pub fn validateCanonicalAndMaterializeOrdinalRootWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !MaterializedOrdinalRoot {
    var iterator = try canonicalOrdinalCellIteratorWithLayout(value, table_schema, layout);
    const stored_hash = iterator.semanticHash();
    const root_arena = try alloc.create(std.heap.ArenaAllocator);
    root_arena.* = std.heap.ArenaAllocator.init(alloc);
    errdefer {
        root_arena.deinit();
        alloc.destroy(root_arena);
    }
    const root_alloc = root_arena.allocator();
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };

    if (iterator.isSparse()) {
        const cells = try alloc.alloc(Cell, iterator.presentCount());
        defer alloc.free(cells);
        var count: usize = 0;
        while (try iterator.next()) |cell| : (count += 1) {
            cells[count] = cell;
            const column = table_schema.relational_columns[cell.ordinal];
            const logical = try ownedJsonValueFromCellAlloc(root_alloc, column, cell);
            if (cell.is_json and !cell.is_null) {
                const canonical = if (table_schema.requires_jsonb_display) try document_content_hash.canonicalJsonStorageValueAlloc(root_alloc, logical) else try document_content_hash.canonicalJsonValueAlloc(root_alloc, logical);
                if (!std.mem.eql(u8, canonical, cell.value.bytes_val)) return error.NonCanonicalRelationalRow;
            }
            try root.object.put(root_alloc, try root_alloc.dupe(u8, column.name), logical);
        }
        std.debug.assert(count == cells.len);
        sortCellsByName(cells, table_schema.relational_columns);
        const computed_hash = try document_content_hash.hashRelationalSparseCellsCanonicalWithLayout(alloc, cells, table_schema, layout);
        if (!std.mem.eql(u8, &stored_hash, &computed_hash)) return error.RelationalRowSemanticHashMismatch;
    } else {
        const cells = try alloc.alloc(?Cell, table_schema.relational_columns.len);
        defer alloc.free(cells);
        @memset(cells, null);
        while (try iterator.next()) |cell| {
            cells[cell.ordinal] = cell;
            const column = table_schema.relational_columns[cell.ordinal];
            const logical = try ownedJsonValueFromCellAlloc(root_alloc, column, cell);
            if (cell.is_json and !cell.is_null) {
                const canonical = if (table_schema.requires_jsonb_display) try document_content_hash.canonicalJsonStorageValueAlloc(root_alloc, logical) else try document_content_hash.canonicalJsonValueAlloc(root_alloc, logical);
                if (!std.mem.eql(u8, canonical, cell.value.bytes_val)) return error.NonCanonicalRelationalRow;
            }
            try root.object.put(root_alloc, try root_alloc.dupe(u8, column.name), logical);
        }
        const computed_hash = try document_content_hash.hashRelationalCellsCanonicalWithLayout(
            alloc,
            cells,
            table_schema,
            layout.hash_ordinals,
            layout,
        );
        if (!std.mem.eql(u8, &stored_hash, &computed_hash)) return error.RelationalRowSemanticHashMismatch;
    }
    return .{ .root = root, .root_arena = root_arena };
}

fn materializeParsedOrdinalRootAlloc(
    alloc: Allocator,
    parsed: ParsedOrdinal,
    table_schema: runtime_schema.TableSchema,
) !MaterializedOrdinalRoot {
    var cells = OrdinalCellIterator{ .parsed = parsed, .table_schema = table_schema };
    const root_arena = try alloc.create(std.heap.ArenaAllocator);
    root_arena.* = std.heap.ArenaAllocator.init(alloc);
    errdefer {
        root_arena.deinit();
        alloc.destroy(root_arena);
    }
    const root_alloc = root_arena.allocator();
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    while (try cells.next()) |cell| {
        const column = table_schema.relational_columns[cell.ordinal];
        const logical = try ownedJsonValueFromCellAlloc(root_alloc, column, cell);
        try root.object.put(root_alloc, try root_alloc.dupe(u8, column.name), logical);
    }
    return .{ .root = root, .root_arena = root_arena };
}

pub fn materializeOrdinalDocumentWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !MaterializedOrdinalDocument {
    var cells = try ordinalCellIteratorWithLayout(value, table_schema, layout);
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    const root_arena = try alloc.create(std.heap.ArenaAllocator);
    root_arena.* = std.heap.ArenaAllocator.init(alloc);
    errdefer {
        root_arena.deinit();
        alloc.destroy(root_arena);
    }
    const root_alloc = root_arena.allocator();
    var root = std.json.Value{ .object = std.json.ObjectMap.empty };
    try out.append(alloc, '{');
    var needs_comma = false;
    while (try cells.next()) |cell| {
        const column = table_schema.relational_columns[cell.ordinal];
        try appendValidatedCellValue(alloc, &out, cell, needs_comma);
        needs_comma = true;

        const logical = try ownedJsonValueFromCellAlloc(root_alloc, column, cell);
        // Schema names outlive this projection arena. Keep them borrowed instead
        // of retaining a second copy of every field name.
        try root.object.put(root_alloc, try root_alloc.dupe(u8, column.name), logical);
    }
    try out.append(alloc, '}');
    return .{ .json = try out.toOwnedSlice(alloc), .root = root, .root_arena = root_arena };
}

pub fn ownedJsonValueFromCellAlloc(
    alloc: Allocator,
    column: runtime_schema.RelationalColumn,
    cell: Cell,
) !std.json.Value {
    return jsonValueFromCellAlloc(alloc, column, cell, .alloc_always);
}

/// Materialize containers/escaped tokens, borrowing stable cell payload bytes
/// wherever possible. The caller must pin the cell and its schema until every
/// consumer of the returned value has finished. Unlike the owned variant,
/// this is unsuitable for retaining values across a primary cursor advance.
/// Allocate into an arena; recursive owned-value cleanup must not free the
/// borrowed strings. As with the owned helper, partial allocation is leaky.
pub fn borrowedJsonValueFromCellAlloc(
    alloc: Allocator,
    column: runtime_schema.RelationalColumn,
    cell: Cell,
) !std.json.Value {
    return jsonValueFromCellAlloc(alloc, column, cell, .alloc_if_needed);
}

fn jsonValueFromCellAlloc(
    alloc: Allocator,
    column: runtime_schema.RelationalColumn,
    cell: Cell,
    allocation: std.json.AllocWhen,
) !std.json.Value {
    if (cell.is_null) return .null;
    return switch (column.column_type) {
        .enumeration => blk: {
            const record = cell.enum_record orelse return error.InvalidRelationalRow;
            const label = try record.definition.byId(std.math.cast(u32, cell.value.i64_val) orelse return error.InvalidSqlEnumSymbol);
            break :blk .{ .string = if (allocation == .alloc_always) try alloc.dupe(u8, label.text) else label.text };
        },
        .sql_array => blk: {
            const kind = column.sql_element_type orelse return error.InvalidRelationalRow;
            const decoded = try @import("../../../sql/array/storage.zig").decodeLeaky(alloc, kind, cell.value.bytes_val, .{});
            break :blk try @import("../../../sql/array/wire.zig").toJsonLeaky(alloc, decoded.value, .{});
        },
        .numeric => try @import("../../../sql/numeric/storage.zig").jsonValueAlloc(alloc, cell.value.bytes_val),
        .numrange, .daterange, .tsrange, .tstzrange => try @import("../../../sql/range/storage.zig").jsonValueAlloc(alloc, @import("../../../sql/range/value.zig").kindFromType(column.column_type).?, cell.value.bytes_val),
        .datetime => if (cell.value.u64_val <= std.math.maxInt(i64))
            .{ .integer = @intCast(cell.value.u64_val) }
        else
            .{ .number_string = try std.fmt.allocPrint(alloc, "{d}", .{cell.value.u64_val}) },
        .integer => .{ .integer = cell.value.i64_val },
        .number => .{ .float = cell.value.f64_val },
        .boolean => .{ .bool = cell.value.bool_val },
        .string, .blob, .geoshape => .{ .string = if (allocation == .alloc_always) try alloc.dupe(u8, cell.value.bytes_val) else cell.value.bytes_val },
        .json => if (allocation == .alloc_if_needed)
            try borrowedJsonValueLeaky(alloc, cell.value.bytes_val)
        else
            try std.json.parseFromSliceLeaky(std.json.Value, alloc, cell.value.bytes_val, .{ .allocate = .alloc_always, .parse_numbers = false }),
        .geopoint => blk: {
            var object = std.json.ObjectMap.empty;
            try object.put(alloc, "lat", .{ .float = cell.value.geo_point.lat });
            try object.put(alloc, "lon", .{ .float = cell.value.geo_point.lon });
            break :blk .{ .object = object };
        },
        .dense_vector => blk: {
            var array = std.json.Array.init(alloc);
            errdefer array.deinit();
            const bytes = cell.value.bytes_val;
            try array.ensureTotalCapacity(bytes.len / @sizeOf(f32));
            var pos: usize = 0;
            while (pos < bytes.len) : (pos += @sizeOf(f32)) {
                const number: f32 = @bitCast(std.mem.readInt(u32, bytes[pos..][0..4], .little));
                array.appendAssumeCapacity(.{ .float = number });
            }
            break :blk .{ .array = array };
        },
    };
}

/// std.json.Value's custom parser unconditionally allocates strings, even when
/// ParseOptions.allocate is alloc_if_needed. Use the standard validating token
/// scanner with an iterative container stack to preserve the borrowed contract
/// (including exact number lexemes). The caller owns the arena and input pin.
fn borrowedJsonValueLeaky(alloc: Allocator, bytes: []const u8) !std.json.Value {
    const Frame = struct { value: std.json.Value, key: ?[]const u8 = null };
    var frames = std.ArrayListUnmanaged(Frame).empty;
    defer frames.deinit(alloc);
    var scanner = std.json.Scanner.initCompleteInput(alloc, bytes);
    defer scanner.deinit();
    var root: ?std.json.Value = null;
    while (true) {
        const token = try scanner.nextAllocMax(alloc, .alloc_if_needed, bytes.len);
        const value: std.json.Value = switch (token) {
            .end_of_document => return if (frames.items.len == 0) root orelse error.SyntaxError else error.SyntaxError,
            .object_begin, .array_begin => {
                try frames.append(alloc, .{ .value = if (token == .object_begin) .{ .object = .empty } else .{ .array = std.json.Array.init(alloc) } });
                continue;
            },
            .object_end, .array_end => blk: {
                const frame = frames.pop() orelse return error.SyntaxError;
                if (frame.key != null or (token == .object_end) != (frame.value == .object)) return error.SyntaxError;
                break :blk frame.value;
            },
            .string, .allocated_string => |string| blk: {
                if (frames.items.len != 0) {
                    const frame = &frames.items[frames.items.len - 1];
                    if (frame.value == .object and frame.key == null) {
                        frame.key = string;
                        continue;
                    }
                }
                break :blk .{ .string = string };
            },
            .number, .allocated_number => |number| .{ .number_string = number },
            .true => .{ .bool = true },
            .false => .{ .bool = false },
            .null => .null,
            else => return error.SyntaxError,
        };
        if (frames.items.len == 0) {
            if (root != null) return error.SyntaxError;
            root = value;
        } else {
            const frame = &frames.items[frames.items.len - 1];
            switch (frame.value) {
                .array => |*array| try array.append(value),
                .object => |*object| {
                    const key = frame.key orelse return error.SyntaxError;
                    const entry = try object.getOrPut(alloc, key);
                    if (entry.found_existing) return error.DuplicateField;
                    entry.value_ptr.* = value;
                    frame.key = null;
                },
                else => unreachable,
            }
        }
    }
}

pub fn validateOrdinal(value: []const u8, table_schema: runtime_schema.TableSchema) !void {
    const parsed = try parseOrdinal(value, table_schema);
    var iterator = OrdinalCellIterator{ .parsed = parsed, .table_schema = table_schema };
    while (try iterator.next()) |_| {}
}

pub fn validateOrdinalWithLayout(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !void {
    const parsed = try parseOrdinalWithLayout(value, table_schema, layout);
    var iterator = OrdinalCellIterator{ .parsed = parsed, .table_schema = table_schema };
    while (try iterator.next()) |_| {}
}

/// Strictly validate once and expose borrowed typed cells by ordinal. Restore,
/// scrubbing, and projected readers can then operate without reconstructing a
/// complete JSON object or reparsing scalar values.
pub fn collectOrdinalCellsWithLayout(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    cells: []?Cell,
) ![semantic_hash_len]u8 {
    if (cells.len != table_schema.relational_columns.len) return error.InvalidArgument;
    @memset(cells, null);
    var iterator = try canonicalOrdinalCellIteratorWithLayout(value, table_schema, layout);
    while (try iterator.next()) |cell| cells[cell.ordinal] = cell;
    return iterator.semanticHash();
}

pub fn findCellByOrdinal(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    ordinal: usize,
) !?Cell {
    if (ordinal >= table_schema.relational_columns.len) return null;
    const parsed = try parseOrdinal(value, table_schema);
    return try findParsedOrdinalCell(parsed, table_schema, ordinal);
}

pub fn findCellByOrdinalWithLayout(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    ordinal: usize,
) !?Cell {
    if (ordinal >= table_schema.relational_columns.len) return null;
    const parsed = try parseOrdinalWithLayoutRead(value, table_schema, layout);
    return try findParsedOrdinalCell(parsed, table_schema, ordinal);
}

/// Reconstruct only selected top-level columns. Callers preflight that field
/// expressions are exact names (no exclusions, wildcards, or nested paths).
pub fn projectOrdinalFieldsWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    fields: []const []const u8,
) ![]u8 {
    var plan = try OrdinalProjectionPlan.init(alloc, table_schema, layout, fields);
    defer plan.deinit();
    return try projectOrdinalPlanWithLayoutAlloc(alloc, value, table_schema, layout, plan);
}

pub fn projectOrdinalPlanWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    plan: OrdinalProjectionPlan,
) ![]u8 {
    if (plan.schema_version != table_schema.version) return error.RelationalRowSchemaMismatch;
    const parsed = try parseOrdinalWithLayoutRead(value, table_schema, layout);
    return try projectParsedOrdinalPlanAlloc(alloc, parsed, table_schema, plan);
}

fn projectParsedOrdinalPlanAlloc(
    alloc: Allocator,
    parsed: ParsedOrdinal,
    table_schema: runtime_schema.TableSchema,
    plan: OrdinalProjectionPlan,
) ![]u8 {
    if (plan.schema_version != table_schema.version) return error.RelationalRowSchemaMismatch;
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    var needs_comma = false;
    for (plan.ordinals) |ordinal_raw| {
        const ordinal: usize = ordinal_raw;
        const cell = (try findParsedOrdinalCell(parsed, table_schema, ordinal)) orelse continue;
        try appendValidatedCellValue(alloc, &out, cell, needs_comma);
        needs_comma = true;
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

/// Multi-column projection after the exact row bytes were authenticated by a
/// storage block/page checksum or a strict AROW checksum read in the same
/// snapshot. Header, bitmap, target-slot, type, and JSON bounds remain checked;
/// unrelated payload and sparse-directory entries are not rescanned.
pub fn projectOrdinalFieldsTrustedWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    fields: []const []const u8,
) ![]u8 {
    var plan = try OrdinalProjectionPlan.init(alloc, table_schema, layout, fields);
    defer plan.deinit();
    return try projectOrdinalPlanTrustedWithLayoutAlloc(alloc, value, table_schema, layout, plan);
}

pub fn projectOrdinalPlanTrustedWithLayoutAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    plan: OrdinalProjectionPlan,
) ![]u8 {
    if (layout.schema_version != table_schema.version or
        layout.column_count != table_schema.relational_columns.len or
        plan.schema_version != table_schema.version)
        return error.RelationalRowSchemaMismatch;
    const parsed = try parseOrdinalInternal(value, table_schema, layout, false, false);
    return try projectParsedOrdinalPlanAlloc(alloc, parsed, table_schema, plan);
}

/// Project one column after the containing storage page/block has already
/// authenticated the row. Structural header and target-slot bounds remain
/// checked, but this avoids hashing and validating unrelated payload bytes.
pub fn findCellByOrdinalTrusted(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    ordinal: usize,
) !?Cell {
    const row = try ordinalRowViewTrusted(value, table_schema, layout);
    return try row.findCell(ordinal);
}

const ParsedOrdinal = struct {
    value: []const u8,
    present: []const u8,
    nulls: []const u8,
    fixed: []const u8,
    offsets_start: usize,
    payload: []const u8,
    capabilities: u32,
    sparse_entries_start: usize = 0,
    sparse_entry_count: usize = 0,
    sparse_terminal_offset_pos: usize = 0,
    semantic_hash: [semantic_hash_len]u8,
    write_timestamp_ns: u64,
    layout: ?*const PhysicalLayout = null,
};

/// One validated row traversal. Dense rows advance through the schema bitmap;
/// sparse rows advance directly through their ordinal directory, keeping
/// restore, hashing, and index replay proportional to the fields present.
pub const OrdinalCellIterator = struct {
    parsed: ParsedOrdinal,
    table_schema: runtime_schema.TableSchema,
    validate_payloads: bool = true,
    next_ordinal: usize = 0,
    next_sparse_entry: usize = 0,

    pub fn isSparse(self: *const @This()) bool {
        return self.parsed.capabilities & capability_sparse_slots != 0;
    }

    pub fn presentCount(self: *const @This()) usize {
        return if (self.isSparse()) self.parsed.sparse_entry_count else bitmapPopulation(self.parsed.present);
    }

    pub fn semanticHash(self: *const @This()) [semantic_hash_len]u8 {
        return self.parsed.semantic_hash;
    }

    pub fn next(self: *@This()) !?Cell {
        if (self.isSparse()) {
            if (self.next_sparse_entry >= self.parsed.sparse_entry_count) return null;
            const entry_index = self.next_sparse_entry;
            self.next_sparse_entry += 1;
            const ordinal: usize = sparseOrdinalAt(self.parsed, entry_index);
            if (ordinal >= self.table_schema.relational_columns.len) return error.InvalidRelationalRow;
            const payload = try sparsePayloadSliceAtIndex(self.parsed, entry_index);
            return try ordinalCellFromPayloadWithValidation(self.table_schema, ordinal, payload, sparseEntryIsNull(self.parsed, entry_index), self.validate_payloads, self.parsed.layout);
        }

        while (self.next_ordinal < self.table_schema.relational_columns.len) {
            const ordinal = self.next_ordinal;
            self.next_ordinal += 1;
            if (!bitmapBit(self.parsed.present, ordinal)) continue;
            const column = self.table_schema.relational_columns[ordinal];
            const payload = if (self.parsed.layout != null)
                try ordinalPayloadSliceChecked(self.parsed, column, ordinal)
            else
                ordinalPayloadSlice(self.parsed, self.table_schema.relational_columns, column, ordinal);
            return try ordinalCellFromPayloadWithValidation(self.table_schema, ordinal, payload, bitmapBit(self.parsed.nulls, ordinal), self.validate_payloads, self.parsed.layout);
        }
        return null;
    }
};

pub fn ordinalCellIteratorWithLayout(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !OrdinalCellIterator {
    return .{
        .parsed = try parseOrdinalWithLayoutRead(value, table_schema, layout),
        .table_schema = table_schema,
    };
}

pub fn canonicalOrdinalCellIteratorWithLayout(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !OrdinalCellIterator {
    return .{
        .parsed = try parseOrdinalWithLayout(value, table_schema, layout),
        .table_schema = table_schema,
    };
}

/// Parsed, immutable addressing view over one AROW. Filter, projection, and
/// index execution can resolve several ordinals after paying header/bitmap
/// validation once, without materializing the enclosing JSON object.
pub const OrdinalRowView = struct {
    parsed: ParsedOrdinal,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
    payloads_validated: bool = false,
    checksum_groups: ?ChecksumGroups = null,
    verified_prefix: usize = 0,

    pub fn ordinalForName(self: OrdinalRowView, name: []const u8) ?usize {
        return self.layout.ordinalForName(self.table_schema.relational_columns, name);
    }

    /// SQL NULL is absence or an explicit null bit, never a JSON null datum.
    /// The view constructor authenticates this metadata before exposing it.
    /// This probes no value payload and does not certify unread payload bytes;
    /// decoding, whole-row validation and restore keep their existing checks.
    pub fn isSqlNull(self: OrdinalRowView, ordinal: usize) !bool {
        if (ordinal >= self.table_schema.relational_columns.len) return error.RelationalRowSchemaMismatch;
        if (self.parsed.capabilities & capability_sparse_slots != 0) {
            const entry = sparseEntryIndex(self.parsed, ordinal) orelse return true;
            return sparseEntryIsNull(self.parsed, entry);
        }
        return !bitmapBit(self.parsed.present, ordinal) or bitmapBit(self.parsed.nulls, ordinal);
    }

    pub fn findCell(self: OrdinalRowView, ordinal: usize) !?Cell {
        if (ordinal >= self.table_schema.relational_columns.len) return null;
        if (self.checksum_groups) |groups| {
            if (!parsedHasOrdinal(self.parsed, ordinal)) return null;
            const payload = try ordinalPayloadSliceChecked(self.parsed, self.table_schema.relational_columns[ordinal], ordinal);
            if (payload.len != 0) {
                const start = @intFromPtr(payload.ptr) - @intFromPtr(groups.body.ptr);
                const end = start + payload.len;
                if (end > self.verified_prefix) try groups.verify(@max(start, self.verified_prefix), end);
            }
        }
        return try findParsedOrdinalCellWithValidation(self.parsed, self.table_schema, ordinal, !self.payloads_validated);
    }

    /// Shared logical interpretation for projection and predicate execution.
    /// Composite values belong to the caller's arena, never to a scan cursor.
    /// JSON reconstruction alone cannot distinguish SQL NULL from JSON null.
    /// Carry only the names of present JSON-null cells across logical row copies.
    pub fn jsonNullFieldsAlloc(self: OrdinalRowView, alloc: Allocator) ![]const []const u8 {
        var names: std.ArrayList([]const u8) = .empty;
        errdefer {
            for (names.items) |name| alloc.free(name);
            names.deinit(alloc);
        }
        var cells = try self.cellIterator();
        while (try cells.next()) |cell| {
            if (cell.is_null or !cell.is_json or cell.value_type != .bytes_val or
                !std.mem.eql(u8, std.mem.trim(u8, cell.value.bytes_val, " \t\r\n"), "null")) continue;
            const name = try alloc.dupe(u8, self.table_schema.relational_columns[cell.ordinal].name);
            errdefer alloc.free(name);
            try names.append(alloc, name);
        }
        return names.toOwnedSlice(alloc);
    }

    pub fn materializeCellAlloc(self: OrdinalRowView, alloc: Allocator, cell: Cell) !std.json.Value {
        return try ownedJsonValueFromCellAlloc(alloc, self.table_schema.relational_columns[cell.ordinal], cell);
    }

    pub fn semanticHash(self: OrdinalRowView) [semantic_hash_len]u8 {
        return self.parsed.semantic_hash;
    }

    pub fn writeTimestampNs(self: OrdinalRowView) u64 {
        return self.parsed.write_timestamp_ns;
    }

    pub fn reconstructValueAlloc(self: OrdinalRowView, alloc: Allocator) ![]u8 {
        if (self.checksum_groups) |groups| try groups.verify(0, groups.body.len);
        return try reconstructParsedOrdinalValueAlloc(alloc, self.parsed, self.table_schema);
    }

    /// Full-document scan output borrows every physical cell. Preserve the
    /// historical document-wide normalization boundary for literal _id tokens;
    /// ordinary rows need no reconstructed JSON owner or output-sized scratch.
    pub fn writeScanFields(self: OrdinalRowView, scratch: Allocator, writer: *std.Io.Writer) !void {
        var iterator = try self.cellIterator();
        iterator.validate_payloads = !self.payloads_validated;
        var probe = iterator;
        while (try probe.next()) |cell| {
            var normalize = std.mem.eql(u8, cell.path, "_id");
            if (!cell.is_null and cell.value_type == .bytes_val) {
                const bytes = cell.value.bytes_val;
                if (cell.sql_array_element_type) |kind| {
                    if (kind == .text or kind == .jsonb) {
                        const array = try @import("../query/native_array.zig").Prepared.init(scratch, kind, bytes, self.payloads_validated);
                        for (0..array.view.count) |i| {
                            const element = try array.view.cell(i);
                            if (!element.sql_null and (if (kind == .text) std.mem.eql(u8, element.bytes, "_id") else std.mem.indexOf(u8, element.bytes, "\"_id\"") != null)) {
                                normalize = true;
                                break;
                            }
                        }
                    }
                } else if (cell.is_json) {
                    normalize = normalize or std.mem.indexOf(u8, bytes, "\"_id\"") != null;
                } else if (!cell.is_dense_vector and !cell.is_numeric) {
                    normalize = normalize or std.mem.eql(u8, bytes, "_id");
                }
            }
            if (normalize) {
                const json = try self.reconstructValueAlloc(scratch);
                defer scratch.free(json);
                return @import("../document_query.zig").writeRawScanFields(scratch, writer, json);
            }
        }
        while (try iterator.next()) |cell| {
            if (!cell.is_null and cell.sql_array_element_type != null) {
                var array = try @import("../query/native_array.zig").Prepared.init(scratch, cell.sql_array_element_type.?, cell.value.bytes_val, self.payloads_validated);
                _ = try array.size(scratch, .whole);
                try writer.writeByte(',');
                try writeJsonString(writer, cell.path);
                try writer.writeByte(':');
                try array.write(scratch, writer, .whole);
            } else try writeCellMember(scratch, writer, cell, true);
        }
    }

    pub fn materializeRootAlloc(self: OrdinalRowView, alloc: Allocator) !MaterializedOrdinalRoot {
        if (self.checksum_groups) |groups| try groups.verify(0, groups.body.len);
        return try materializeParsedOrdinalRootAlloc(alloc, self.parsed, self.table_schema);
    }

    /// Whole-row consumers must not construct an iterator from `parsed` and
    /// accidentally discard a selective view's deferred integrity checks.
    pub fn cellIterator(self: OrdinalRowView) !OrdinalCellIterator {
        if (self.checksum_groups) |groups| try groups.verify(0, groups.body.len);
        return .{ .parsed = self.parsed, .table_schema = self.table_schema };
    }

    /// The addressed cells retain selective checksum verification. The caller
    /// pins the row throughout emission; no cell payload or complete body copy
    /// is required beside the final output.
    pub fn writeProjection(self: OrdinalRowView, scratch: Allocator, writer: *std.Io.Writer, plan: OrdinalProjectionPlan) !void {
        if (plan.schema_version != self.table_schema.version) return error.RelationalRowSchemaMismatch;
        try writer.writeByte('{');
        var comma = false;
        for (plan.ordinals) |ordinal| {
            const cell = (try self.findCell(ordinal)) orelse continue;
            if (comma) try writer.writeByte(',');
            try writeJsonString(writer, cell.path);
            try writer.writeByte(':');
            try writeCellValue(scratch, writer, cell, .physical);
            comma = true;
        }
        try writer.writeByte('}');
    }

    /// Capture only addressed cell descriptors, authenticating their bytes once
    /// before a sizing pass. Replay borrows this immutable descriptor snapshot.
    pub const ProjectionWriter = struct {
        const PreparedCell = struct { value: ?Cell, array: ?*@import("../query/native_array.zig").Prepared = null };
        row: OrdinalRowView,
        scratch: Allocator,
        plan: OrdinalProjectionPlan,
        inline_cells: [8]PreparedCell = undefined,
        first_array: @import("../query/native_array.zig").Prepared = undefined,
        cells: ?[]PreparedCell = null,
        pub fn deinit(self: *@This()) void {
            if (self.cells) |cells| {
                for (cells) |entry| if (entry.array) |array| if (array != &self.first_array) self.scratch.destroy(array);
                if (cells.len > self.inline_cells.len) self.scratch.free(cells);
            }
            self.cells = null;
        }
        fn capture(self: *@This()) !void {
            if (self.plan.schema_version != self.row.table_schema.version) return error.RelationalRowSchemaMismatch;
            if (self.cells == null) {
                const cells = if (self.plan.ordinals.len <= self.inline_cells.len) self.inline_cells[0..self.plan.ordinals.len] else try self.scratch.alloc(PreparedCell, self.plan.ordinals.len);
                @memset(cells, .{ .value = null });
                errdefer {
                    for (cells) |entry| if (entry.array) |array| if (array != &self.first_array) self.scratch.destroy(array);
                    if (cells.len > self.inline_cells.len) self.scratch.free(cells);
                }
                var arrays: usize = 0;
                for (self.plan.ordinals, cells) |ordinal, *cell| {
                    cell.* = .{ .value = try self.row.findCell(ordinal) };
                    if (cell.value) |value| if (!value.is_null) if (value.sql_array_element_type) |kind| {
                        const prepared = if (arrays == 0) &self.first_array else try self.scratch.create(@import("../query/native_array.zig").Prepared);
                        cell.array = prepared;
                        prepared.* = try @import("../query/native_array.zig").Prepared.init(self.scratch, kind, value.value.bytes_val, true);
                        arrays += 1;
                    };
                }
                self.cells = cells;
            }
        }
        pub fn exactSize(self: *@This()) !?usize {
            try self.capture();
            var any = false;
            for (self.cells.?) |entry| if (entry.array != null) {
                any = true;
                break;
            };
            if (!any) return null;
            var counter = std.Io.Writer.Discarding.init(&.{});
            try self.emit(&counter.writer, true, false);
            return std.math.cast(usize, counter.fullCount()) orelse error.OutOfMemory;
        }
        pub fn write(self: *@This(), writer: *std.Io.Writer) anyerror!void {
            try self.capture();
            try self.emit(writer, false, false);
        }
        pub fn writeFields(self: *@This(), writer: *std.Io.Writer) !void {
            try self.capture();
            try self.emit(writer, false, true);
        }
        fn emit(self: *@This(), writer: *std.Io.Writer, measuring: bool, fields: bool) !void {
            if (!fields) try writer.writeByte('{');
            var comma = fields;
            for (self.cells.?) |*entry| if (entry.value) |cell| {
                if (fields and std.mem.eql(u8, cell.path, "_id")) continue;
                if (entry.array) |array| {
                    if (comma) try writer.writeByte(',');
                    try writeJsonString(writer, cell.path);
                    try writer.writeByte(':');
                    const size = try array.size(self.scratch, .whole);
                    if (measuring) try writer.splatByteAll(' ', size) else try array.write(self.scratch, writer, .whole);
                } else try writeCellMember(self.scratch, writer, cell, comma);
                comma = true;
            };
            if (!fields) try writer.writeByte('}');
        }
    };

    pub fn projectAlloc(self: OrdinalRowView, alloc: Allocator, plan: OrdinalProjectionPlan) ![]u8 {
        var emitter: ProjectionWriter = .{ .row = self, .scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc), .plan = plan };
        defer emitter.deinit();
        return @import("../query/serialized_output.zig").alloc(alloc, false, &emitter);
    }

    /// Owned typed projection for native consumers. Absence stays absent;
    /// explicit NULL remains a present null cell. Selective checksum checks
    /// follow exactly the same findCell path as textual projection.
    pub fn projectTypedAlloc(self: OrdinalRowView, alloc: Allocator, plan: OrdinalProjectionPlan) !std.json.Value {
        return (try self.projectSqlTypedAlloc(alloc, plan)).value;
    }

    pub const DatumProjection = struct {
        values: []const @import("../../../sql/scalar.zig").Datum,
        presence: []const bool,
    };

    /// Cursor-independent SQL cells. Decode physical arrays and exact NUMERIC
    /// directly, without public JSON envelopes or decimal formatting. All
    /// payloads belong to the caller's page arena before the cursor advances.
    pub fn projectSqlDatumsAlloc(self: OrdinalRowView, alloc: Allocator, plan: OrdinalProjectionPlan) !DatumProjection {
        return self.projectSqlDatumsMappedAlloc(alloc, plan, null);
    }

    /// Write directly in the requested output layout. Slots absent from this
    /// historical schema (or reserved for ranking metadata) stay absent NULLs.
    pub fn projectSqlDatumsMappedAlloc(self: OrdinalRowView, alloc: Allocator, plan: OrdinalProjectionPlan, output: ?*const @import("../../../sql/catalog.zig").Row.TypedLayout) !DatumProjection {
        if (plan.schema_version != self.table_schema.version) return error.RelationalRowSchemaMismatch;
        const Datum = @import("../../../sql/scalar.zig").Datum;
        const width = if (output) |layout| layout.names.len else plan.ordinals.len;
        const values = try alloc.alloc(Datum, width);
        const presence = try alloc.alloc(bool, width);
        if (output != null) {
            @memset(values, .{});
            @memset(presence, false);
        }
        for (plan.ordinals, 0..) |ordinal, index| {
            const slot = if (output) |layout| layout.ordinals.get(self.table_schema.relational_columns[ordinal].name) orelse continue else index;
            const value = &values[slot];
            const present = &presence[slot];
            const datum = (try self.sqlDatumAlloc(alloc, ordinal)) orelse {
                value.* = .{};
                present.* = false;
                continue;
            };
            present.* = true;
            value.* = datum;
        }
        return .{ .values = values, .presence = presence };
    }

    /// The same selective typed decoder serves projected query pages and RLS.
    /// Single-cell consumers reuse their existing vector instead of allocating
    /// an intermediate projection/presence vector for every candidate row.
    pub fn sqlDatumAlloc(self: OrdinalRowView, alloc: Allocator, ordinal: usize) !?@import("../../../sql/scalar.zig").Datum {
        const Datum = @import("../../../sql/scalar.zig").Datum;
        if (ordinal >= self.table_schema.relational_columns.len) return error.RelationalRowSchemaMismatch;
        const cell = (try self.findCell(ordinal)) orelse return null;
        if (cell.is_null) return Datum{};
        const column = self.table_schema.relational_columns[ordinal];
        return switch (column.column_type) {
            .enumeration => Datum.typedEnum(try (self.layout.enumView(ordinal) orelse return error.InvalidRelationalRow).bySymbol(std.math.cast(u32, cell.value.i64_val) orelse return error.InvalidSqlEnumSymbol)),
            .sql_array => blk: {
                const array = try alloc.create(@import("../../../sql/array/value.zig").Value);
                array.* = try @import("../../../sql/array/storage.zig").viewLeaky(alloc, column.sql_element_type orelse return error.InvalidRelationalRow, cell.value.bytes_val, .{});
                break :blk Datum.typedArray(array);
            },
            .numrange, .daterange, .tsrange, .tstzrange => blk: {
                const ranges = @import("../../../sql/range/value.zig");
                var context: ranges.Context = .{ .alloc = alloc };
                const range = try alloc.create(ranges.Value);
                range.* = try ranges.decodeCanonicalLeaky(&context, ranges.kindFromType(column.column_type).?, cell.value.bytes_val);
                break :blk Datum.typedRange(range);
            },
            .numeric => blk: {
                const numeric = @import("../../../sql/numeric/value.zig");
                var context: numeric.Context = .{ .alloc = alloc };
                var decoded = try @import("../../../sql/numeric/binary.zig").decodeCanonical(&context, cell.value.bytes_val);
                errdefer decoded.deinit();
                const number = try alloc.create(numeric.Value);
                number.* = decoded.value;
                break :blk Datum.typedNumeric(number);
            },
            else => Datum.json(try self.materializeCellAlloc(alloc, cell)),
        };
    }

    pub const TypedProjection = struct {
        value: std.json.Value,
        /// Aligned with object insertion order, not schema ordinals. Missing
        /// columns stay absent. JSON payload null is not SQL NULL.
        sql_nulls: []const bool,
    };

    pub fn projectSqlTypedAlloc(self: OrdinalRowView, alloc: Allocator, plan: OrdinalProjectionPlan) !TypedProjection {
        if (plan.schema_version != self.table_schema.version) return error.RelationalRowSchemaMismatch;
        var object: std.json.ObjectMap = .empty;
        const sql_nulls = try alloc.alloc(bool, plan.ordinals.len);
        // The caller supplies a page arena and reclaims the whole page on error.
        for (plan.ordinals) |ordinal| {
            const cell = (try self.findCell(ordinal)) orelse continue;
            try object.put(alloc, try alloc.dupe(u8, self.table_schema.relational_columns[ordinal].name), try self.materializeCellAlloc(alloc, cell));
            sql_nulls[object.count() - 1] = cell.is_null;
        }
        return .{ .value = .{ .object = object }, .sql_nulls = sql_nulls[0..object.count()] };
    }

    /// Wire projections carry only the ambiguous top-level JSON-null names.
    /// Inspect canonical typed cells directly; do not parse projected JSON a
    /// second time or materialize unrelated wide columns.
    pub fn projectJsonNullFieldsAlloc(self: OrdinalRowView, alloc: Allocator, plan: OrdinalProjectionPlan) ![]const []const u8 {
        if (plan.schema_version != self.table_schema.version) return error.RelationalRowSchemaMismatch;
        var names: std.ArrayList([]const u8) = .empty;
        for (plan.ordinals) |ordinal| {
            const column = self.table_schema.relational_columns[ordinal];
            if (!column.is_json) continue;
            const cell = (try self.findCell(ordinal)) orelse continue;
            if (!cell.is_null and cell.is_json and std.mem.eql(u8, cell.value.bytes_val, "null")) try names.append(alloc, try alloc.dupe(u8, column.name));
        }
        return names.items;
    }
};

pub fn ordinalRowView(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !OrdinalRowView {
    return .{
        .parsed = try parseOrdinalWithLayoutRead(value, table_schema, layout),
        .table_schema = table_schema,
        .layout = layout,
    };
}

/// A read view over canonical stored rows without backend authentication.
/// Metadata is authenticated eagerly; each addressed value verifies its own
/// body groups before decoding. Full materialization still verifies all groups.
/// The view retains the checks, so using a different projection cannot bypass
/// integrity. Ingestion/restore must continue to use strict canonical validation.
pub fn ordinalRowViewSelective(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !OrdinalRowView {
    if (layout.schema_version != table_schema.version or layout.column_count != table_schema.relational_columns.len) return error.RelationalRowSchemaMismatch;
    const groups = (try ChecksumGroups.init(value, true)) orelse return ordinalRowView(value, table_schema, layout);
    try groups.verify(0, ordinal_header_len);
    const sparse = std.mem.readInt(u32, value[12..16], .little) & capability_sparse_slots != 0;
    const metadata_len = if (sparse) blk: {
        const entries = std.mem.readInt(u32, value[ordinal_header_len..][0..4], .little);
        if (entries > table_schema.relational_columns.len) return error.InvalidRelationalRow;
        break :blk try serializedLenAdd(ordinal_header_len + 8, try std.math.mul(usize, entries, sparse_entry_len));
    } else blk: {
        const bitmap_end = try serializedLenAdd(ordinal_header_len, try std.math.mul(usize, layout.bitmap_len, 2));
        if (layout.variable_count != 0) {
            const offset_start = try serializedLenAdd(bitmap_end, layout.fixed_len);
            const offset_end = try serializedLenAdd(offset_start, try std.math.mul(usize, layout.variable_count + 1, 4));
            try groups.verify(offset_start, offset_end);
        }
        // Fixed-width values are data, not metadata. In a very wide row,
        // checking the offset table must not authenticate all intervening
        // fixed slots; findCell verifies only the selected slots' groups.
        break :blk bitmap_end;
    };
    if (metadata_len > groups.body.len) return error.InvalidRelationalRow;
    if (metadata_len > checksum_group_bytes) try groups.verify(checksum_group_bytes, metadata_len);
    const remainder = metadata_len % checksum_group_bytes;
    const verified_prefix = metadata_len + @min(if (remainder == 0) 0 else checksum_group_bytes - remainder, groups.body.len - metadata_len);
    return .{
        .parsed = try parseOrdinalInternal(value, table_schema, layout, false, false),
        .table_schema = table_schema,
        .layout = layout,
        .payloads_validated = true,
        .checksum_groups = groups,
        .verified_prefix = verified_prefix,
    };
}

/// Only for canonical rows produced by preparation or admitted through strict
/// restore validation and protected by storage authentication. These rows need
/// neither another CRC pass nor another scan of each addressed JSON/vector
/// payload. Bounds, schema identity and addressed scalar types remain checked.
pub fn ordinalRowViewTrusted(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !OrdinalRowView {
    if (layout.schema_version != table_schema.version or
        layout.column_count != table_schema.relational_columns.len)
        return error.RelationalRowSchemaMismatch;
    return .{
        .parsed = try parseOrdinalInternal(value, table_schema, layout, false, false),
        .table_schema = table_schema,
        .layout = layout,
        .payloads_validated = true,
    };
}

fn parseOrdinal(value: []const u8, table_schema: runtime_schema.TableSchema) !ParsedOrdinal {
    return try parseOrdinalInternal(value, table_schema, null, true, true);
}

fn parseOrdinalWithLayout(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !ParsedOrdinal {
    if (layout.schema_version != table_schema.version or
        layout.column_count != table_schema.relational_columns.len)
        return error.RelationalRowSchemaMismatch;
    return try parseOrdinalInternal(value, table_schema, layout, true, true);
}

fn parseOrdinalWithLayoutRead(
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: *const PhysicalLayout,
) !ParsedOrdinal {
    if (layout.schema_version != table_schema.version or
        layout.column_count != table_schema.relational_columns.len)
        return error.RelationalRowSchemaMismatch;
    return try parseOrdinalInternal(value, table_schema, layout, true, false);
}

fn parseOrdinalInternal(
    encoded: []const u8,
    table_schema: runtime_schema.TableSchema,
    layout: ?*const PhysicalLayout,
    verify_checksum: bool,
    canonical: bool,
) !ParsedOrdinal {
    if (encoded.len < ordinal_header_len + checksum_len or !looksLikeRow(encoded)) return error.InvalidRelationalRow;
    if (verify_checksum) try verifyOrdinalChecksum(encoded);
    const groups = try ChecksumGroups.init(encoded, false);
    // Strip the integrity envelope once. All body offsets and payload bounds
    // below exclude checksum words, regardless of the physical envelope shape.
    const value = if (groups) |grouped| grouped.body else encoded[0 .. encoded.len - checksum_len];
    if (canonical and (value.len >= checksum_group_threshold) != (groups != null)) return error.NonCanonicalRelationalRow;
    var pos: usize = magic.len;
    if (readU32(value, &pos) != ordinal_version) return error.UnsupportedRelationalRowVersion;
    if (readU32(value, &pos) != table_schema.version) return error.RelationalRowSchemaMismatch;
    const capabilities = readU32(value, &pos);
    if (capabilities & ~known_ordinal_capabilities != 0) return error.UnsupportedRelationalRowVersion;
    const sparse = capabilities & capability_sparse_slots != 0;
    const bitmap_len: usize = if (layout) |compiled| compiled.bitmap_len else (table_schema.relational_columns.len + 7) / 8;
    const expected_bitmap_len: usize = if (layout) |compiled| compiled.bitmap_len else (table_schema.relational_columns.len + 7) / 8;
    if (bitmap_len != expected_bitmap_len) return error.InvalidRelationalRow;
    const fixed_len: usize = if (layout) |compiled| compiled.fixed_len else (fixedSectionLen(table_schema.relational_columns) catch return error.InvalidRelationalRow);
    const expected_fixed_len: usize = if (layout) |compiled| compiled.fixed_len else (fixedSectionLen(table_schema.relational_columns) catch return error.InvalidRelationalRow);
    if (fixed_len != expected_fixed_len)
        return error.RelationalRowSchemaMismatch;
    const variable_count: usize = if (layout) |compiled| compiled.variable_count else countVariableColumns(table_schema.relational_columns);
    const expected_variable_count: usize = if (layout) |compiled| compiled.variable_count else countVariableColumns(table_schema.relational_columns);
    if (variable_count != expected_variable_count) return error.RelationalRowSchemaMismatch;
    var semantic_hash: [semantic_hash_len]u8 = undefined;
    @memcpy(&semantic_hash, value[pos..][0..semantic_hash_len]);
    pos += semantic_hash_len;
    const write_timestamp_ns = readU64(value, &pos);
    var present: []const u8 = &.{};
    var nulls: []const u8 = &.{};
    if (!sparse) {
        const bitmap_sections_len = std.math.mul(usize, 2, bitmap_len) catch return error.InvalidRelationalRow;
        if (bitmap_sections_len > value.len -| pos) return error.InvalidRelationalRow;
        present = value[pos..][0..bitmap_len];
        pos += bitmap_len;
        nulls = value[pos..][0..bitmap_len];
        pos += bitmap_len;
        for (nulls, present) |null_byte, present_byte| if (null_byte & ~present_byte != 0) return error.InvalidRelationalRow;
        if (table_schema.relational_columns.len % 8 != 0 and bitmap_len != 0) {
            const used_bits: u3 = @intCast(table_schema.relational_columns.len % 8);
            const unused_mask: u8 = ~((@as(u8, 1) << used_bits) - 1);
            if (present[bitmap_len - 1] & unused_mask != 0 or nulls[bitmap_len - 1] & unused_mask != 0)
                return error.InvalidRelationalRow;
        }
    }
    var parsed: ParsedOrdinal = undefined;
    if (sparse) {
        if (@sizeOf(u32) * 2 > value.len -| pos) return error.InvalidRelationalRow;
        const entry_count: usize = readU32(value, &pos);
        if (entry_count > table_schema.relational_columns.len) return error.InvalidRelationalRow;
        const entries_len = std.math.mul(usize, entry_count, sparse_entry_len) catch return error.InvalidRelationalRow;
        const directory_len = std.math.add(usize, entries_len, @sizeOf(u32)) catch return error.InvalidRelationalRow;
        if (directory_len > value.len -| pos) return error.InvalidRelationalRow;
        const entries_start = pos;
        const terminal_offset_pos = pos + entries_len;
        pos += directory_len;
        const payload = value[pos..];
        const terminal_offset = std.mem.readInt(u32, value[terminal_offset_pos..][0..4], .little);
        if (terminal_offset != payload.len) return error.InvalidRelationalRow;
        if (verify_checksum or canonical) {
            var previous_ordinal: ?u32 = null;
            var previous_offset: u32 = 0;
            for (0..entry_count) |entry_index| {
                const entry_pos = entries_start + entry_index * sparse_entry_len;
                const encoded_ordinal = std.mem.readInt(u32, value[entry_pos..][0..4], .little);
                const ordinal = encoded_ordinal & sparse_ordinal_mask;
                const offset = std.mem.readInt(u32, value[entry_pos + 4 ..][0..4], .little);
                if (ordinal >= table_schema.relational_columns.len or
                    (previous_ordinal != null and ordinal <= previous_ordinal.?) or
                    offset < previous_offset or offset > payload.len)
                    return error.InvalidRelationalRow;
                previous_ordinal = ordinal;
                previous_offset = offset;
            }
            if (terminal_offset < previous_offset)
                return error.InvalidRelationalRow;
        }
        parsed = .{
            .value = value,
            .present = present,
            .nulls = nulls,
            .fixed = &.{},
            .offsets_start = 0,
            .payload = payload,
            .capabilities = capabilities,
            .sparse_entries_start = entries_start,
            .sparse_entry_count = entry_count,
            .sparse_terminal_offset_pos = terminal_offset_pos,
            .semantic_hash = semantic_hash,
            .write_timestamp_ns = write_timestamp_ns,
            .layout = layout,
        };
        if (canonical) {
            for (0..entry_count) |entry_index| {
                const ordinal: usize = sparseOrdinalAt(parsed, entry_index);
                const slot = try sparsePayloadSliceAtIndex(parsed, entry_index);
                const column = table_schema.relational_columns[ordinal];
                if (sparseEntryIsNull(parsed, entry_index)) {
                    if (slot.len != 0) return error.NonCanonicalRelationalRow;
                } else if (!isVariableColumn(column) and slot.len != fixedColumnWidth(column)) {
                    return error.InvalidRelationalRow;
                }
            }
        }
    } else {
        const offsets_len = if (variable_count == 0)
            0
        else
            std.math.mul(usize, variable_count + 1, @sizeOf(u32)) catch return error.InvalidRelationalRow;
        const fixed_start = pos;
        const offsets_start = std.math.add(usize, fixed_start, fixed_len) catch return error.InvalidRelationalRow;
        const payload_start = std.math.add(usize, offsets_start, offsets_len) catch return error.InvalidRelationalRow;
        if (payload_start > value.len) return error.InvalidRelationalRow;
        const payload_len = value.len - payload_start;
        if (canonical) {
            if (variable_count == 0) {
                if (payload_len != 0) return error.InvalidRelationalRow;
            } else {
                var previous: u32 = 0;
                for (0..variable_count + 1) |ordinal| {
                    const offset = std.mem.readInt(u32, value[offsets_start + ordinal * 4 ..][0..4], .little);
                    if (offset < previous or offset > payload_len) return error.InvalidRelationalRow;
                    previous = offset;
                }
                if (previous != payload_len) return error.InvalidRelationalRow;
            }
        }
        parsed = .{
            .value = value,
            .present = present,
            .nulls = nulls,
            .fixed = value[fixed_start..][0..fixed_len],
            .offsets_start = offsets_start,
            .payload = value[payload_start..][0..payload_len],
            .capabilities = capabilities,
            .semantic_hash = semantic_hash,
            .write_timestamp_ns = write_timestamp_ns,
            .layout = layout,
        };
    }
    // Unset and null slots must have a unique zero/empty physical encoding.
    // This makes byte equality meaningful during restore verification.
    if (canonical and sparse) {
        if (layout) |compiled| {
            for (compiled.required_ordinals) |ordinal| {
                if (!parsedHasOrdinal(parsed, ordinal)) return error.InvalidRelationalRow;
            }
        } else {
            for (table_schema.relational_columns, 0..) |column, ordinal| {
                if (column.required and !parsedHasOrdinal(parsed, ordinal)) return error.InvalidRelationalRow;
            }
        }
        for (0..parsed.sparse_entry_count) |entry_index| {
            const ordinal = sparseOrdinalAt(parsed, entry_index);
            const column = table_schema.relational_columns[ordinal];
            if (sparseEntryIsNull(parsed, entry_index) and !column.allows_null) return error.InvalidRelationalRow;
        }
    } else if (canonical) {
        for (table_schema.relational_columns, 0..) |column, ordinal| {
            if (!bitmapBit(present, ordinal)) {
                if (column.required) return error.InvalidRelationalRow;
            } else if (bitmapBit(nulls, ordinal) and !column.allows_null) {
                return error.InvalidRelationalRow;
            }
            if (bitmapBit(present, ordinal) and !bitmapBit(nulls, ordinal)) continue;
            const slot = ordinalPayloadSlice(parsed, table_schema.relational_columns, column, ordinal);
            if (isVariableColumn(column)) {
                if (slot.len != 0) return error.NonCanonicalRelationalRow;
            } else {
                for (slot) |byte| if (byte != 0) return error.NonCanonicalRelationalRow;
            }
        }
    }
    if (canonical and sparse != (try shouldUseSparseRepresentation(parsed, table_schema.relational_columns, fixed_len, variable_count)))
        return error.NonCanonicalRelationalRow;
    return parsed;
}

fn shouldUseSparseRepresentation(
    parsed: ParsedOrdinal,
    columns: []const runtime_schema.RelationalColumn,
    fixed_len: usize,
    variable_count: usize,
) !bool {
    var dense_variable_payload_len: usize = 0;
    var sparse_payload_len: usize = 0;
    if (parsed.capabilities & capability_sparse_slots != 0) {
        for (0..parsed.sparse_entry_count) |entry_index| {
            const ordinal = sparseOrdinalAt(parsed, entry_index);
            if (sparseEntryIsNull(parsed, entry_index)) continue;
            const slot = try sparsePayloadSliceAtIndex(parsed, entry_index);
            if (isVariableColumn(columns[ordinal]))
                dense_variable_payload_len = std.math.add(usize, dense_variable_payload_len, slot.len) catch
                    return error.InvalidRelationalRow;
            sparse_payload_len = std.math.add(usize, sparse_payload_len, slot.len) catch
                return error.InvalidRelationalRow;
        }
    } else {
        for (columns, 0..) |column, ordinal| {
            if (!bitmapBit(parsed.present, ordinal) or bitmapBit(parsed.nulls, ordinal)) continue;
            const slot = ordinalPayloadSlice(parsed, columns, column, ordinal);
            if (isVariableColumn(column)) dense_variable_payload_len = std.math.add(usize, dense_variable_payload_len, slot.len) catch
                return error.InvalidRelationalRow;
            sparse_payload_len = std.math.add(usize, sparse_payload_len, slot.len) catch
                return error.InvalidRelationalRow;
        }
    }
    const dense_offsets_len = if (variable_count == 0) 0 else std.math.mul(usize, variable_count + 1, @sizeOf(u32)) catch return error.InvalidRelationalRow;
    const dense_static_len = std.math.add(usize, fixed_len, dense_offsets_len) catch return error.InvalidRelationalRow;
    const dense_body_len = std.math.add(usize, dense_static_len, dense_variable_payload_len) catch
        return error.InvalidRelationalRow;
    const entry_count = if (parsed.capabilities & capability_sparse_slots != 0)
        parsed.sparse_entry_count
    else
        bitmapPopulation(parsed.present);
    const sparse_directory_len = std.math.add(
        usize,
        @sizeOf(u32) * 2,
        std.math.mul(usize, entry_count, sparse_entry_len) catch return error.InvalidRelationalRow,
    ) catch return error.InvalidRelationalRow;
    const sparse_body_len = std.math.add(usize, sparse_directory_len, sparse_payload_len) catch
        return error.InvalidRelationalRow;
    const bitmap_len = (columns.len + 7) / 8;
    const dense_bitmap_len = std.math.mul(usize, 2, bitmap_len) catch return error.InvalidRelationalRow;
    const dense_storage_len = std.math.add(usize, dense_bitmap_len, dense_body_len) catch
        return error.InvalidRelationalRow;
    return sparse_body_len < dense_storage_len;
}

fn findParsedOrdinalCell(
    parsed: ParsedOrdinal,
    table_schema: runtime_schema.TableSchema,
    ordinal: usize,
) !?Cell {
    return try findParsedOrdinalCellWithValidation(parsed, table_schema, ordinal, true);
}

fn findParsedOrdinalCellWithValidation(
    parsed: ParsedOrdinal,
    table_schema: runtime_schema.TableSchema,
    ordinal: usize,
    validate_payload: bool,
) !?Cell {
    const columns = table_schema.relational_columns;
    const column = columns[ordinal];
    if (parsed.capabilities & capability_sparse_slots != 0) {
        const entry_index = sparseEntryIndex(parsed, ordinal) orelse return null;
        const payload = try sparsePayloadSliceAtIndex(parsed, entry_index);
        return try ordinalCellFromPayloadWithValidation(table_schema, ordinal, payload, sparseEntryIsNull(parsed, entry_index), validate_payload, parsed.layout);
    }
    if (!bitmapBit(parsed.present, ordinal)) return null;
    const payload = if (parsed.layout != null)
        try ordinalPayloadSliceChecked(parsed, column, ordinal)
    else
        ordinalPayloadSlice(parsed, columns, column, ordinal);
    return try ordinalCellFromPayloadWithValidation(table_schema, ordinal, payload, bitmapBit(parsed.nulls, ordinal), validate_payload, parsed.layout);
}

fn ordinalCellFromPayloadWithValidation(
    table_schema: runtime_schema.TableSchema,
    ordinal: usize,
    payload: []const u8,
    is_null: bool,
    validate_payload: bool,
    layout: ?*const PhysicalLayout,
) !Cell {
    var column = table_schema.relational_columns[ordinal];
    const record = if (column.column_type == .enumeration) root: {
        if (layout) |compiled| break :root try compiled.enumRecordForColumn(column, ordinal);
        break :root try runtime_schema.namedEnumBaseRecord(table_schema, column.named_type_id orelse return error.InvalidRelationalRow);
    } else null;
    if (record) |base| column.named_type_id = base.identity.id;
    const value_type = columnValueType(column.column_type);
    const typed_value = if (is_null)
        zeroValue(value_type)
    else if (record != null)
        if (payload.len == 4) typed_dv.TypedValue{ .i64_val = std.mem.readInt(u32, payload[0..4], .little) } else return error.InvalidRelationalRow
    else
        try decodeOrdinalPayload(payload, value_type);
    const cell: Cell = .{
        .ordinal = @intCast(ordinal),
        .path = column.path,
        .value_type = value_type,
        .is_json = column.is_json,
        .is_dense_vector = column.column_type == .dense_vector,
        .is_numeric = column.column_type == .numeric,
        .enum_record = record,
        .sql_array_element_type = if (column.column_type == .sql_array) column.sql_element_type else null,
        .sql_range_kind = @import("../../../sql/range/value.zig").kindFromType(column.column_type),
        .is_null = is_null,
        .value = typed_value,
    };
    if (!cellValueIsSerializable(cell)) return error.InvalidRelationalRow;
    try validateSqlCell(column, cell, validate_payload);
    // Consumers address f32 elements directly; retain this structural check
    // even when semantic payload validation was done at the ingestion boundary.
    if (!is_null and cell.is_dense_vector and payload.len % @sizeOf(f32) != 0)
        return error.InvalidRelationalRow;
    if (!validate_payload) return cell;
    if (!is_null and value_type == .bytes_val) {
        if (column.column_type == .sql_array) {
            // Constrained NUMERIC arrays already passed complete canonical
            // framing/limb admission before modifier traversal above.
            if (column.numeric_modifier == null)
                _ = try @import("../../../sql/array/storage.zig").validateCanonical(std.heap.page_allocator, column.sql_element_type orelse return error.InvalidRelationalRow, cell.value.bytes_val, .{});
        } else if (column.column_type == .numeric) {
            _ = try @import("../../../common/sql_numeric_layout.zig").View.open(cell.value.bytes_val, .{});
        } else if (@import("../../../sql/range/value.zig").kindFromType(column.column_type)) |kind| {
            try @import("../../../sql/range/storage.zig").validateCanonical(std.heap.page_allocator, kind, cell.value.bytes_val);
        } else if (column.column_type == .dense_vector) {
            try validateDenseVectorBytes(cell.value.bytes_val);
        } else if (column.is_json) {
            if (!(try std.json.validate(std.heap.page_allocator, cell.value.bytes_val))) return error.InvalidRelationalRow;
        } else if (!std.unicode.utf8ValidateSlice(cell.value.bytes_val) and
            column.column_type != .blob and column.column_type != .dense_vector)
        {
            return error.InvalidRelationalRow;
        }
    }
    return cell;
}

fn ordinalPayloadSliceChecked(
    parsed: ParsedOrdinal,
    column: runtime_schema.RelationalColumn,
    ordinal: usize,
) ![]const u8 {
    if (parsed.capabilities & capability_sparse_slots != 0)
        return sparsePayloadSlice(parsed, ordinal) orelse return error.InvalidRelationalRow;
    const layout = parsed.layout orelse return error.InvalidRelationalRow;
    if (isVariableColumn(column)) {
        const index: usize = layout.variable_indexes[ordinal];
        const start: usize = @intCast(std.mem.readInt(u32, parsed.value[parsed.offsets_start + index * 4 ..][0..4], .little));
        const end: usize = @intCast(std.mem.readInt(u32, parsed.value[parsed.offsets_start + (index + 1) * 4 ..][0..4], .little));
        if (start > end or end > parsed.payload.len) return error.InvalidRelationalRow;
        return parsed.payload[start..end];
    }
    const start: usize = layout.fixed_offsets[ordinal];
    const width = fixedColumnWidth(column);
    if (start > parsed.fixed.len or width > parsed.fixed.len - start) return error.InvalidRelationalRow;
    return parsed.fixed[start..][0..width];
}

fn ordinalPayloadSlice(
    parsed: ParsedOrdinal,
    columns: []const runtime_schema.RelationalColumn,
    column: runtime_schema.RelationalColumn,
    ordinal: usize,
) []const u8 {
    if (parsed.capabilities & capability_sparse_slots != 0)
        return sparsePayloadSlice(parsed, ordinal) orelse &.{};
    if (isVariableColumn(column)) {
        const index: usize = if (parsed.layout) |layout| layout.variable_indexes[ordinal] else variableIndexBefore(columns, ordinal);
        const start: usize = @intCast(std.mem.readInt(u32, parsed.value[parsed.offsets_start + index * 4 ..][0..4], .little));
        const end: usize = @intCast(std.mem.readInt(u32, parsed.value[parsed.offsets_start + (index + 1) * 4 ..][0..4], .little));
        return parsed.payload[start..end];
    }
    const start: usize = if (parsed.layout) |layout| layout.fixed_offsets[ordinal] else fixedOffsetBefore(columns, ordinal);
    return parsed.fixed[start..][0..fixedColumnWidth(column)];
}

fn sparsePayloadSlice(parsed: ParsedOrdinal, target_ordinal: usize) ?[]const u8 {
    var lower: usize = 0;
    var upper: usize = parsed.sparse_entry_count;
    while (lower < upper) {
        const middle = lower + (upper - lower) / 2;
        const entry_pos = parsed.sparse_entries_start + middle * sparse_entry_len;
        const ordinal: usize = std.mem.readInt(u32, parsed.value[entry_pos..][0..4], .little) & sparse_ordinal_mask;
        if (ordinal < target_ordinal) {
            lower = middle + 1;
        } else if (ordinal > target_ordinal) {
            upper = middle;
        } else {
            const start: usize = std.mem.readInt(u32, parsed.value[entry_pos + 4 ..][0..4], .little);
            const end: usize = if (middle + 1 < parsed.sparse_entry_count)
                std.mem.readInt(u32, parsed.value[entry_pos + sparse_entry_len + 4 ..][0..4], .little)
            else
                std.mem.readInt(u32, parsed.value[parsed.sparse_terminal_offset_pos..][0..4], .little);
            if (start > end or end > parsed.payload.len) return null;
            return parsed.payload[start..end];
        }
    }
    return null;
}

fn sparseOrdinalAt(parsed: ParsedOrdinal, entry_index: usize) usize {
    std.debug.assert(entry_index < parsed.sparse_entry_count);
    const entry_pos = parsed.sparse_entries_start + entry_index * sparse_entry_len;
    return std.mem.readInt(u32, parsed.value[entry_pos..][0..4], .little) & sparse_ordinal_mask;
}

fn sparseEntryIsNull(parsed: ParsedOrdinal, entry_index: usize) bool {
    std.debug.assert(entry_index < parsed.sparse_entry_count);
    const entry_pos = parsed.sparse_entries_start + entry_index * sparse_entry_len;
    return std.mem.readInt(u32, parsed.value[entry_pos..][0..4], .little) & sparse_null_flag != 0;
}

fn sparseEntryIndex(parsed: ParsedOrdinal, target_ordinal: usize) ?usize {
    var lower: usize = 0;
    var upper: usize = parsed.sparse_entry_count;
    while (lower < upper) {
        const middle = lower + (upper - lower) / 2;
        const ordinal = sparseOrdinalAt(parsed, middle);
        if (ordinal < target_ordinal) {
            lower = middle + 1;
        } else if (ordinal > target_ordinal) {
            upper = middle;
        } else {
            return middle;
        }
    }
    return null;
}

fn parsedHasOrdinal(parsed: ParsedOrdinal, ordinal: usize) bool {
    if (parsed.capabilities & capability_sparse_slots != 0)
        return sparseEntryIndex(parsed, ordinal) != null;
    return bitmapBit(parsed.present, ordinal);
}

fn parsedOrdinalIsNull(parsed: ParsedOrdinal, ordinal: usize) bool {
    if (parsed.capabilities & capability_sparse_slots != 0) {
        const entry_index = sparseEntryIndex(parsed, ordinal) orelse return false;
        return sparseEntryIsNull(parsed, entry_index);
    }
    return bitmapBit(parsed.nulls, ordinal);
}

fn sparsePayloadSliceAtIndex(parsed: ParsedOrdinal, entry_index: usize) ![]const u8 {
    if (entry_index >= parsed.sparse_entry_count) return error.InvalidRelationalRow;
    const entry_pos = parsed.sparse_entries_start + entry_index * sparse_entry_len;
    const start: usize = std.mem.readInt(u32, parsed.value[entry_pos + 4 ..][0..4], .little);
    const end: usize = if (entry_index + 1 < parsed.sparse_entry_count)
        std.mem.readInt(u32, parsed.value[entry_pos + sparse_entry_len + 4 ..][0..4], .little)
    else
        std.mem.readInt(u32, parsed.value[parsed.sparse_terminal_offset_pos..][0..4], .little);
    if (start > end or end > parsed.payload.len) return error.InvalidRelationalRow;
    return parsed.payload[start..end];
}

fn bitmapPopulation(bitmap: []const u8) usize {
    var count: usize = 0;
    for (bitmap) |byte| count += @popCount(byte);
    return count;
}

fn encodeOrdinalFixed(out: []u8, cell: Cell) !void {
    if (cell.enum_record != null) {
        if (out.len != 4) return error.InvalidRelationalRow;
        std.mem.writeInt(u32, out[0..4], std.math.cast(u32, cell.value.i64_val) orelse return error.InvalidRelationalRow, .little);
        return;
    }
    var pos: usize = 0;
    switch (cell.value) {
        .datetime_ns => return error.InvalidRelationalRow,
        .u64_val => |value| writeU64(out, &pos, value),
        .i64_val => |value| writeU64(out, &pos, @bitCast(value)),
        .f64_val => |value| writeU64(out, &pos, @bitCast(value)),
        .bool_val => |value| {
            if (out.len != 1) return error.InvalidRelationalRow;
            out[0] = @intFromBool(value);
            pos = 1;
        },
        .geo_point => |value| {
            writeU64(out, &pos, @bitCast(value.lat));
            writeU64(out, &pos, @bitCast(value.lon));
        },
        .bytes_val, .numeric_val => return error.InvalidRelationalRow,
    }
    if (pos != out.len) return error.InvalidRelationalRow;
}

fn appendOrdinalPayload(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), cell: Cell) !void {
    if (cell.enum_record != null) {
        var bytes: [4]u8 = undefined;
        try encodeOrdinalFixed(&bytes, cell);
        return out.appendSlice(alloc, &bytes);
    }
    var fixed: [17]u8 = undefined;
    var pos: usize = 0;
    switch (cell.value) {
        .datetime_ns => return error.InvalidRelationalRow,
        .u64_val => |value| writeU64(&fixed, &pos, value),
        .i64_val => |value| writeU64(&fixed, &pos, @bitCast(value)),
        .f64_val => |value| writeU64(&fixed, &pos, @bitCast(value)),
        .bool_val => |value| {
            fixed[0] = @intFromBool(value);
            pos = 1;
        },
        .geo_point => |value| {
            writeU64(&fixed, &pos, @bitCast(value.lat));
            writeU64(&fixed, &pos, @bitCast(value.lon));
        },
        .numeric_val => |value| switch (value) {
            .u64_val => |number| {
                fixed[0] = 0;
                pos = 1;
                writeU64(&fixed, &pos, number);
            },
            .i64_val => |number| {
                fixed[0] = 1;
                pos = 1;
                writeU64(&fixed, &pos, @bitCast(number));
            },
            .f64_val => |number| {
                fixed[0] = 2;
                pos = 1;
                writeU64(&fixed, &pos, @bitCast(number));
            },
        },
        .bytes_val => |bytes| return try out.appendSlice(alloc, bytes),
    }
    try out.appendSlice(alloc, fixed[0..pos]);
}

fn decodeOrdinalPayload(payload: []const u8, value_type: typed_dv.ValueType) !typed_dv.TypedValue {
    return switch (value_type) {
        .datetime_ns => return error.InvalidRelationalRow,
        .u64_val => if (payload.len == 8) .{ .u64_val = std.mem.readInt(u64, payload[0..8], .little) } else error.InvalidRelationalRow,
        .i64_val => if (payload.len == 8) .{ .i64_val = @bitCast(std.mem.readInt(u64, payload[0..8], .little)) } else error.InvalidRelationalRow,
        .f64_val => if (payload.len == 8) .{ .f64_val = @bitCast(std.mem.readInt(u64, payload[0..8], .little)) } else error.InvalidRelationalRow,
        .bool_val => if (payload.len == 1 and payload[0] <= 1) .{ .bool_val = payload[0] == 1 } else error.InvalidRelationalRow,
        .geo_point => if (payload.len == 16) .{ .geo_point = .{
            .lat = @bitCast(std.mem.readInt(u64, payload[0..8], .little)),
            .lon = @bitCast(std.mem.readInt(u64, payload[8..16], .little)),
        } } else error.InvalidRelationalRow,
        .bytes_val => .{ .bytes_val = payload },
        .numeric_val => if (payload.len != 9) error.InvalidRelationalRow else switch (payload[0]) {
            0 => .{ .numeric_val = .{ .u64_val = std.mem.readInt(u64, payload[1..9], .little) } },
            1 => .{ .numeric_val = .{ .i64_val = @bitCast(std.mem.readInt(u64, payload[1..9], .little)) } },
            2 => .{ .numeric_val = .{ .f64_val = @bitCast(std.mem.readInt(u64, payload[1..9], .little)) } },
            else => error.InvalidRelationalRow,
        },
    };
}

fn columnValueType(column_type: runtime_schema.RelationalColumnType) typed_dv.ValueType {
    return switch (column_type) {
        .datetime => .u64_val,
        .integer, .enumeration => .i64_val,
        .number => .f64_val,
        .boolean => .bool_val,
        .geopoint => .geo_point,
        .string, .blob, .geoshape, .json, .dense_vector, .sql_array, .numeric, .numrange, .daterange, .tsrange, .tstzrange => .bytes_val,
    };
}

fn isVariableColumn(column: runtime_schema.RelationalColumn) bool {
    return switch (column.column_type) {
        .string, .blob, .geoshape, .json, .dense_vector, .sql_array, .numeric, .numrange, .daterange, .tsrange, .tstzrange => true,
        .datetime, .integer, .number, .boolean, .geopoint, .enumeration => false,
    };
}

fn fixedColumnWidth(column: runtime_schema.RelationalColumn) usize {
    return switch (column.column_type) {
        .datetime, .integer, .number => 8,
        .enumeration => 4,
        .boolean => 1,
        .geopoint => 16,
        .string, .blob, .geoshape, .json, .dense_vector, .sql_array, .numeric, .numrange, .daterange, .tsrange, .tstzrange => 0,
    };
}

fn fixedSectionLen(columns: []const runtime_schema.RelationalColumn) !usize {
    var result: usize = 0;
    for (columns) |column| result = std.math.add(usize, result, fixedColumnWidth(column)) catch
        return error.InvalidRelationalRow;
    return result;
}

fn countVariableColumns(columns: []const runtime_schema.RelationalColumn) usize {
    var count: usize = 0;
    for (columns) |column| count += @intFromBool(isVariableColumn(column));
    return count;
}

fn fixedOffsetBefore(columns: []const runtime_schema.RelationalColumn, ordinal: usize) usize {
    var result: usize = 0;
    for (columns[0..ordinal]) |column| result += fixedColumnWidth(column);
    return result;
}

fn variableIndexBefore(columns: []const runtime_schema.RelationalColumn, ordinal: usize) usize {
    var result: usize = 0;
    for (columns[0..ordinal]) |column| result += @intFromBool(isVariableColumn(column));
    return result;
}

fn setBitmapBit(bitmap: []u8, ordinal: usize) void {
    bitmap[ordinal / 8] |= @as(u8, 1) << @intCast(ordinal % 8);
}

fn bitmapBit(bitmap: []const u8, ordinal: usize) bool {
    return bitmap[ordinal / 8] & (@as(u8, 1) << @intCast(ordinal % 8)) != 0;
}

fn serializedLenAdd(current: usize, additional: usize) !usize {
    return std.math.add(usize, current, additional) catch error.InvalidRelationalRow;
}

fn cellValueMatchesType(cell: Cell) bool {
    if (cell.is_numeric and (cell.value_type != .bytes_val or cell.is_json or cell.is_dense_vector or cell.sql_array_element_type != null)) return false;
    if (cell.is_json and cell.value_type != .bytes_val) return false;
    if (cell.is_null) return true;
    const matches = switch (cell.value_type) {
        .datetime_ns => cell.value == .datetime_ns,
        .u64_val => cell.value == .u64_val,
        .i64_val => cell.value == .i64_val,
        .f64_val => cell.value == .f64_val,
        .bytes_val => cell.value == .bytes_val,
        .geo_point => cell.value == .geo_point,
        .bool_val => cell.value == .bool_val,
        .numeric_val => cell.value == .numeric_val,
    };
    return matches;
}

fn cellValueIsSerializable(cell: Cell) bool {
    if (cell.is_null) return true;
    return switch (cell.value) {
        .f64_val => |value| std.math.isFinite(value),
        .geo_point => |value| geo_mod.latitudeIsValid(value.lat) and geo_mod.longitudeIsValid(value.lon),
        .numeric_val => |value| switch (value) {
            .f64_val => |number| std.math.isFinite(number),
            else => true,
        },
        else => true,
    };
}

/// Allocation-free exact-type checks apply to both prepared writes and strict
/// restore/read validation. A trusted physical checksum does not authorize a
/// value outside its immutable declared SQL domain.
fn validateSqlCell(column: runtime_schema.RelationalColumn, cell: Cell, validate_modifier_payloads: bool) !void {
    if ((column.column_type == .enumeration) != (cell.enum_record != null)) return error.InvalidRelationalRow;
    if (cell.enum_record) |record| {
        if (column.named_type_id != record.identity.id or cell.value_type != .i64_val or cell.is_json or cell.is_numeric or cell.is_dense_vector or cell.sql_array_element_type != null or cell.sql_range_kind != null or column.sql_element_type != null) return error.InvalidRelationalRow;
        if (!cell.is_null) _ = try record.definition.byId(std.math.cast(u32, cell.value.i64_val) orelse return error.InvalidSqlEnumSymbol);
        return;
    }
    if (column.numeric_modifier) |modifier| modifier.validate() catch return error.InvalidRelationalRow;
    if (column.numeric_modifier != null and (column.sql_element_type != .numeric or
        (column.column_type != .numeric and column.column_type != .sql_array))) return error.InvalidRelationalRow;
    if (cell.is_numeric != (column.column_type == .numeric)) return error.InvalidRelationalRow;
    if (column.column_type == .numeric) {
        if (column.sql_element_type != .numeric or !cellValueMatchesType(cell)) return error.InvalidRelationalRow;
        if (!cell.is_null) {
            const view = try @import("../../../common/sql_numeric_layout.zig").View.openAuthenticated(cell.value.bytes_val, .{});
            if (column.numeric_modifier) |modifier| try view.verifyStoredModifier(modifier);
        }
        return;
    }
    if (column.column_type == .sql_array) {
        const kind = column.sql_element_type orelse return error.InvalidRelationalRow;
        if (cell.sql_array_element_type != kind or cell.is_json or cell.is_dense_vector or cell.value_type != .bytes_val)
            return error.InvalidRelationalRow;
        // Full canonical validation belongs to validateCell / the strict
        // ordinal payload gate. Trusted addressed reads check only extents,
        // so shape projection does not scan an unrelated array payload.
        if (!cell.is_null) _ = try @import("../../../common/sql_array_layout.zig").inspectShape(kind, cell.value.bytes_val, .{});
        if (!cell.is_null and validate_modifier_payloads) if (column.numeric_modifier) |modifier| {
            modifier.validate() catch return error.InvalidRelationalRow;
            // Untrusted offsets must be checked before addressing a cell.
            const array = try @import("../../../common/sql_array_layout.zig").View.open(kind, cell.value.bytes_val, .{});
            for (0..array.count) |i| {
                const element = try array.cell(i);
                if (element.sql_null) continue;
                const view = try @import("../../../common/sql_numeric_layout.zig").View.openAuthenticated(element.bytes, .{});
                try view.verifyStoredModifier(modifier);
            }
        };
        return;
    }
    const kind = column.sql_element_type orelse return;
    if (cell.is_null) return;
    switch (kind) {
        .int16, .int32, .int64 => {
            if (cell.value != .i64_val) return error.InvalidRelationalRow;
            if ((kind == .int16 and std.math.cast(i16, cell.value.i64_val) == null) or
                (kind == .int32 and std.math.cast(i32, cell.value.i64_val) == null)) return error.InvalidRelationalRow;
        },
        .float32, .float64 => {
            if (cell.value != .f64_val or !std.math.isFinite(cell.value.f64_val)) return error.InvalidRelationalRow;
            if (kind == .float32) {
                const narrowed: f32 = @floatCast(cell.value.f64_val);
                if (@as(f64, narrowed) != cell.value.f64_val) return error.NonCanonicalRelationalRow;
            }
        },
        .text, .uuid => {
            if (cell.value != .bytes_val or !std.unicode.utf8ValidateSlice(cell.value.bytes_val) or
                std.mem.indexOfScalar(u8, cell.value.bytes_val, 0) != null) return error.InvalidRelationalRow;
            if (kind == .uuid) {
                const uuid = @import("../../../common/uuid.zig");
                const canonical = uuid.format(uuid.parse(cell.value.bytes_val) catch return error.InvalidRelationalRow);
                if (!std.mem.eql(u8, &canonical, cell.value.bytes_val)) return error.NonCanonicalRelationalRow;
            }
        },
        .boolean => if (cell.value != .bool_val) return error.InvalidRelationalRow,
        .jsonb => if (cell.value != .bytes_val or !cell.is_json) return error.InvalidRelationalRow,
        .numeric => return error.InvalidRelationalRow, // Requires the dedicated physical cell above.
    }
}

test "relational index system SQL array restore checks canonical JSONB beyond valid row checksums" {
    const alloc = std.testing.allocator;
    const column: runtime_schema.RelationalColumn = .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .jsonb };
    const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{column} };
    var layout = try PhysicalLayout.init(alloc, table);
    defer layout.deinit();
    // Structurally valid one-cell frame, but its JSONB number has an
    // equivalent noncanonical spelling. A recomputed AROW checksum cannot
    // authorize this as a canonical imported row.
    var frame: [28]u8 = @splat(0);
    frame[0] = 1;
    frame[1] = 1;
    std.mem.writeInt(u32, frame[4..8], 1, .little);
    std.mem.writeInt(u32, frame[8..12], 1, .little);
    std.mem.writeInt(i32, frame[12..16], 1, .little);
    std.mem.writeInt(u32, frame[21..25], 3, .little);
    @memcpy(frame[25..], "1e0");
    const cell: Cell = .{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = .jsonb, .value = .{ .bytes_val = &frame } };
    try std.testing.expectError(error.NonCanonicalSqlArrayStorage, serializeOrdinal(alloc, 1, &.{column}, &.{cell}, @splat(0)));
    const checksummed = try serializePreparedOrdinalWithLayout(alloc, 1, &.{column}, &.{cell}, @splat(0), &layout);
    defer alloc.free(checksummed);
    _ = try ordinalRowViewTrusted(checksummed, table, &layout);
    try std.testing.expectError(error.NonCanonicalSqlArrayStorage, validateOrdinalWithLayout(checksummed, table, &layout));
    var wrong_element = cell;
    wrong_element.sql_array_element_type = .int32;
    try std.testing.expectError(error.InvalidRelationalRow, serializePreparedOrdinal(alloc, 1, &.{column}, &.{wrong_element}, @splat(0)));
}

test "relational index system NUMERIC modifiers reject unconstrained rows despite valid checksums" {
    const a = std.testing.allocator;
    const plain: runtime_schema.RelationalColumn = .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric };
    var constrained = plain;
    constrained.numeric_modifier = .{ .precision = 4, .scale = 2 };
    const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_numeric_modifiers = true, .relational_columns = &.{constrained} };
    var layout = try PhysicalLayout.init(a, table);
    defer layout.deinit();
    const storage = @import("../../../sql/numeric/storage.zig");
    for ([_][]const u8{ "1.234", "123.45", "0" }) |text| {
        const payload = try storage.encodeJsonAlloc(a, .{ .string = text });
        defer a.free(payload);
        const cell: Cell = .{ .ordinal = 0, .path = "n", .value_type = .bytes_val, .is_numeric = true, .value = .{ .bytes_val = payload } };
        const row = try serializeOrdinal(a, 1, &.{plain}, &.{cell}, @splat(0));
        defer a.free(row);
        try std.testing.expectError(error.InvalidSqlBinaryRepresentation, validateOrdinalWithLayout(row, table, &layout));
        try std.testing.expectError(error.InvalidSqlBinaryRepresentation, serializePreparedOrdinalWithLayout(a, 1, &.{constrained}, &.{cell}, @splat(0), &layout));
    }
}

test "relational index system NUMERIC modifiers validate array elements while retaining nulls and bounds" {
    const a = std.testing.allocator;
    const arrays = @import("../../../sql/array/value.zig");
    const numeric = @import("../../../sql/numeric/value.zig");
    const storage = @import("../../../sql/array/storage.zig");
    const plain: runtime_schema.RelationalColumn = .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .numeric };
    var constrained = plain;
    constrained.numeric_modifier = .{ .precision = 4, .scale = 2 };
    const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_numeric_modifiers = true, .relational_columns = &.{constrained} };
    var layout = try PhysicalLayout.init(a, table);
    defer layout.deinit();
    for ([_][]const u8{ "1.234", "1.23" }, 0..) |text, index| {
        var ctx: numeric.Context = .{ .alloc = a };
        var parsed = try numeric.parse(&ctx, text);
        defer parsed.deinit();
        const elements = [_]arrays.Element{ arrays.Element.typedNumeric(&parsed.value), .{} };
        const value = try arrays.Value.init(.numeric, &.{.{ .length = 2, .lower = -3 }}, &elements, .{});
        const payload = try storage.encodeAlloc(a, value, .{});
        defer a.free(payload);
        const cell: Cell = .{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = .numeric, .value = .{ .bytes_val = payload } };
        const row = try serializeOrdinal(a, 1, &.{plain}, &.{cell}, @splat(0));
        defer a.free(row);
        if (index == 0) {
            try std.testing.expectError(error.InvalidSqlBinaryRepresentation, validateOrdinalWithLayout(row, table, &layout));
            try std.testing.expectError(error.InvalidSqlBinaryRepresentation, serializePreparedOrdinalWithLayout(a, 1, &.{constrained}, &.{cell}, @splat(0), &layout));
        } else {
            try validateOrdinalWithLayout(row, table, &layout);
            const corrupt = try a.dupe(u8, payload);
            defer a.free(corrupt);
            // Authenticated row bytes may still contain hostile array offsets.
            // Strict admission must reject them before addressing an element.
            std.mem.writeInt(u32, corrupt[21..25], std.math.maxInt(u32), .little);
            var invalid_cell = cell;
            invalid_cell.value = .{ .bytes_val = corrupt };
            const invalid_row = try serializePreparedOrdinalWithLayout(a, 1, &.{plain}, &.{invalid_cell}, @splat(0), &layout);
            defer a.free(invalid_row);
            try std.testing.expectError(error.InvalidSqlArrayStorage, validateOrdinalWithLayout(invalid_row, table, &layout));
        }
    }
}

test "relational index system NUMERIC scalar restore rejects malformed coefficients despite valid row checksums" {
    const a = std.testing.allocator;
    const column: runtime_schema.RelationalColumn = .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric };
    const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{column} };
    var layout = try PhysicalLayout.init(a, table);
    defer layout.deinit();
    const malformed = [_][]const u8{
        &.{ 0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10 }, // Digit 10000.
        &.{ 0, 1, 0, 0, 0, 0, 0, 0, 0, 0 }, // Untrimmed zero.
        &.{ 0, 0, 0, 0, 0x40, 0, 0, 0 }, // Negative zero.
        &.{ 0, 0, 0, 0, 0xd0, 0, 0, 0 }, // Noncanonical infinity scale.
    };
    for (malformed) |payload| {
        const cell: Cell = .{ .ordinal = 0, .path = "n", .value_type = .bytes_val, .is_numeric = true, .value = .{ .bytes_val = payload } };
        try std.testing.expectError(error.InvalidSqlBinaryRepresentation, serializeOrdinal(a, 1, &.{column}, &.{cell}, @splat(0)));
        const row = try serializePreparedOrdinalWithLayout(a, 1, &.{column}, &.{cell}, @splat(0), &layout);
        defer a.free(row);
        _ = try ordinalRowViewTrusted(row, table, &layout);
        try std.testing.expectError(error.InvalidSqlBinaryRepresentation, validateOrdinalWithLayout(row, table, &layout));
        var cells: [1]?Cell = undefined;
        try std.testing.expectError(error.InvalidSqlBinaryRepresentation, collectOrdinalCellsWithLayout(row, table, &layout, &cells));
    }
}

test "relational index system NUMERIC array restore rejects malformed coefficients despite valid row checksums" {
    const a = std.testing.allocator;
    const column: runtime_schema.RelationalColumn = .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .numeric };
    const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{column} };
    var layout = try PhysicalLayout.init(a, table);
    defer layout.deinit();
    // The outer array and AROW checksums are valid, but the coefficient 10000
    // is not a base-10000 digit. The canonical boundary must reject it before
    // hashing, publication, or a later typed query can observe this row.
    var frame: [35]u8 = @splat(0);
    frame[0] = 1;
    frame[1] = 1;
    std.mem.writeInt(u32, frame[4..8], 1, .little);
    std.mem.writeInt(u32, frame[8..12], 1, .little);
    std.mem.writeInt(i32, frame[12..16], 1, .little);
    std.mem.writeInt(u32, frame[21..25], 10, .little);
    @memcpy(frame[25..], &[_]u8{ 0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10 });
    const cell: Cell = .{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = .numeric, .value = .{ .bytes_val = &frame } };
    try std.testing.expectError(error.InvalidSqlArrayStorage, serializeOrdinal(a, 1, &.{column}, &.{cell}, @splat(0)));
    const row = try serializePreparedOrdinalWithLayout(a, 1, &.{column}, &.{cell}, @splat(0), &layout);
    defer a.free(row);
    _ = try ordinalRowViewTrusted(row, table, &layout);
    try std.testing.expectError(error.InvalidSqlArrayStorage, validateOrdinalWithLayout(row, table, &layout));
    var cells: [1]?Cell = undefined;
    try std.testing.expectError(error.InvalidSqlArrayStorage, collectOrdinalCellsWithLayout(row, table, &layout, &cells));
}

test "relational index system SQL array trusted projection addresses maximum arrays without materializing cells" {
    const alloc = std.testing.allocator;
    const arrays = @import("../../../sql/array/value.zig");
    const storage = @import("../../../sql/array/storage.zig");
    const column: runtime_schema.RelationalColumn = .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .int64 };
    const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{column} };
    var layout = try PhysicalLayout.init(alloc, table);
    defer layout.deinit();
    for ([_]usize{ 4096, 65536 }) |count| {
        const cells = try alloc.alloc(arrays.Element, count);
        defer alloc.free(cells);
        for (cells, 0..) |*cell, i| cell.* = arrays.Element.json(.{ .integer = @intCast(i) });
        const value = try arrays.Value.init(.int64, &.{.{ .length = @intCast(count), .lower = -7 }}, cells, .{});
        const payload = try storage.encodeAlloc(alloc, value, .{});
        defer alloc.free(payload);
        const row = try serializeOrdinal(alloc, 1, &.{column}, &.{.{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = .int64, .value = .{ .bytes_val = payload } }}, @splat(0));
        defer alloc.free(row);
        const pinned = try ordinalRowViewTrusted(row, table, &layout);
        const started = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        var total: u64 = 0;
        for (0..10_000) |i| {
            const cell = (try pinned.findCell(0)).?;
            const view = try storage.layout.View.openAuthenticated(.int64, cell.value.bytes_val, .{});
            const selected = try view.cell(i % count);
            total += @intCast(std.mem.readInt(i64, selected.bytes[0..8], .little));
        }
        try std.testing.expect(total > 0);
        std.debug.print("SQL native array trusted projection: cells={} row_bytes={} lookups=10000 elapsed_ns={} materialized_cells=0\n", .{ count, row.len, std.Io.Clock.now(.awake, std.testing.io).nanoseconds - started });
    }
}

test "relational index system SQL cells enforce exact domains on writes and checksummed restore" {
    const Type = @import("../../../common/sql_builtin_type.zig").Type;
    const Case = struct { kind: Type, physical: runtime_schema.RelationalColumnType, value: typed_dv.TypedValue, err: ?anyerror = null };
    const cases = [_]Case{
        .{ .kind = .int16, .physical = .integer, .value = .{ .i64_val = -32768 } },
        .{ .kind = .int16, .physical = .integer, .value = .{ .i64_val = 32767 } },
        .{ .kind = .int16, .physical = .integer, .value = .{ .i64_val = -32769 }, .err = error.InvalidRelationalRow },
        .{ .kind = .int16, .physical = .integer, .value = .{ .i64_val = 32768 }, .err = error.InvalidRelationalRow },
        .{ .kind = .int32, .physical = .integer, .value = .{ .i64_val = -2147483648 } },
        .{ .kind = .int32, .physical = .integer, .value = .{ .i64_val = 2147483647 } },
        .{ .kind = .int32, .physical = .integer, .value = .{ .i64_val = 2147483648 }, .err = error.InvalidRelationalRow },
        .{ .kind = .int64, .physical = .integer, .value = .{ .i64_val = 9007199254740993 } },
        .{ .kind = .float32, .physical = .number, .value = .{ .f64_val = @as(f32, 0.1) } },
        .{ .kind = .float32, .physical = .number, .value = .{ .f64_val = -0.0 } },
        .{ .kind = .float32, .physical = .number, .value = .{ .f64_val = 0.1 }, .err = error.NonCanonicalRelationalRow },
        .{ .kind = .float32, .physical = .number, .value = .{ .f64_val = 3.4e39 }, .err = error.NonCanonicalRelationalRow },
        .{ .kind = .float64, .physical = .number, .value = .{ .f64_val = 0.1 } },
        .{ .kind = .text, .physical = .string, .value = .{ .bytes_val = "hello" } },
        .{ .kind = .text, .physical = .string, .value = .{ .bytes_val = "a\x00b" }, .err = error.InvalidRelationalRow },
        .{ .kind = .uuid, .physical = .string, .value = .{ .bytes_val = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" } },
        .{ .kind = .uuid, .physical = .string, .value = .{ .bytes_val = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11" }, .err = error.NonCanonicalRelationalRow },
        .{ .kind = .uuid, .physical = .string, .value = .{ .bytes_val = "invalid" }, .err = error.InvalidRelationalRow },
        .{ .kind = .boolean, .physical = .boolean, .value = .{ .bool_val = true } },
        .{ .kind = .jsonb, .physical = .json, .value = .{ .bytes_val = "null" } },
    };
    const alloc = std.testing.allocator;
    for (cases) |case| {
        const column: runtime_schema.RelationalColumn = .{
            .name = "v",
            .path = "v",
            .column_type = case.physical,
            .sql_element_type = case.kind,
            .allows_null = true,
            .is_json = case.kind == .jsonb,
            .json_kind = if (case.kind == .jsonb) .any else .none,
        };
        const cell: Cell = .{ .ordinal = 0, .path = "v", .value_type = columnValueType(case.physical), .value = case.value, .is_json = column.is_json };
        var untyped = column;
        untyped.sql_element_type = null;
        // A physically valid old-domain row has a correct checksum. Admission
        // under a precise schema must still enforce that schema's domain.
        const bytes = try serializeOrdinal(alloc, 1, &.{untyped}, &.{cell}, @splat(0));
        defer alloc.free(bytes);
        const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{column} };
        var layout = try PhysicalLayout.init(alloc, table);
        defer layout.deinit();
        if (case.err) |err| {
            try std.testing.expectError(err, serializeOrdinal(alloc, 1, &.{column}, &.{cell}, @splat(0)));
            try std.testing.expectError(err, serializePreparedOrdinal(alloc, 1, &.{column}, &.{cell}, @splat(0)));
            try std.testing.expectError(err, validateOrdinalWithLayout(bytes, table, &layout));
            try std.testing.expectError(err, findCellByOrdinalWithLayout(bytes, table, &layout, 0));
        } else {
            const precise = try serializeOrdinal(alloc, 1, &.{column}, &.{cell}, @splat(0));
            defer alloc.free(precise);
            try std.testing.expectEqualSlices(u8, bytes, precise);
            try validateOrdinalWithLayout(bytes, table, &layout);
            const read = (try findCellByOrdinalWithLayout(bytes, table, &layout, 0)).?;
            try std.testing.expectEqualDeep(case.value, read.value);
        }
        var sql_null = cell;
        sql_null.is_null = true;
        const null_bytes = try serializeOrdinal(alloc, 1, &.{column}, &.{sql_null}, @splat(0));
        defer alloc.free(null_bytes);
        try validateOrdinalWithLayout(null_bytes, table, &layout);
    }
}

fn validateCell(alloc: Allocator, cell: Cell) !void {
    if (!std.unicode.utf8ValidateSlice(cell.path) or
        !cellValueMatchesType(cell) or
        !cellValueIsSerializable(cell)) return error.InvalidRelationalRow;
    if (!cell.is_null and cell.value == .bytes_val) {
        if (cell.is_numeric) {
            _ = try @import("../../../common/sql_numeric_layout.zig").View.open(cell.value.bytes_val, .{});
        } else if (cell.sql_array_element_type) |kind| {
            if (cell.is_json or cell.is_dense_vector) return error.InvalidRelationalRow;
            _ = try @import("../../../sql/array/storage.zig").validateCanonical(alloc, kind, cell.value.bytes_val, .{});
        } else if (cell.is_dense_vector) {
            try validateDenseVectorBytes(cell.value.bytes_val);
        } else if (cell.is_json) {
            var parsed = std.json.parseFromSlice(std.json.Value, alloc, cell.value.bytes_val, .{ .parse_numbers = false }) catch
                return error.InvalidRelationalRow;
            defer parsed.deinit();
            const canonical = try document_content_hash.canonicalJsonValueAlloc(alloc, parsed.value);
            defer alloc.free(canonical);
            if (!std.mem.eql(u8, canonical, cell.value.bytes_val)) return error.NonCanonicalRelationalRow;
        } else if (!std.unicode.utf8ValidateSlice(cell.value.bytes_val)) {
            return error.InvalidRelationalRow;
        }
    }
}

fn validateCells(alloc: Allocator, cells: []const Cell) !void {
    var seen = std.StringHashMapUnmanaged(void).empty;
    defer seen.deinit(alloc);
    try seen.ensureTotalCapacity(alloc, std.math.cast(u32, cells.len) orelse return error.InvalidRelationalRow);
    for (cells) |cell| {
        try validateCell(alloc, cell);
        const entry = try seen.getOrPut(alloc, cell.path);
        if (entry.found_existing) return error.InvalidRelationalRow;
    }
}

fn writeU32(buf: []u8, pos: *usize, value: u32) void {
    std.mem.writeInt(u32, buf[pos.*..][0..@sizeOf(u32)], value, .little);
    pos.* += @sizeOf(u32);
}

fn writeU64(buf: []u8, pos: *usize, value: u64) void {
    std.mem.writeInt(u64, buf[pos.*..][0..@sizeOf(u64)], value, .little);
    pos.* += @sizeOf(u64);
}

fn zeroValue(value_type: typed_dv.ValueType) typed_dv.TypedValue {
    return switch (value_type) {
        .datetime_ns => .{ .datetime_ns = 0 },
        .u64_val => .{ .u64_val = 0 },
        .i64_val => .{ .i64_val = 0 },
        .f64_val => .{ .f64_val = 0 },
        .bytes_val => .{ .bytes_val = "" },
        .geo_point => .{ .geo_point = .{ .lat = 0, .lon = 0 } },
        .bool_val => .{ .bool_val = false },
        .numeric_val => .{ .numeric_val = .{ .u64_val = 0 } },
    };
}

/// Materialize a document-mode stored value as JSON by returning an owned copy.
/// Relational rows require an immutable schema layout at their read seam; this
/// generic document path intentionally has no AROW fallback.
pub fn materializeDocumentValueAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    return try alloc.dupe(u8, value);
}

/// As `materializeDocumentValueAlloc`, but takes ownership of `value`.
pub fn materializeOwnedDocumentValueAlloc(alloc: Allocator, value: []u8) ![]u8 {
    _ = alloc;
    return value;
}

/// Reconstruct a document's canonical JSON from decoded cells. Schema-free.
/// Caller owns the returned bytes.
pub fn reconstructDocumentAlloc(alloc: Allocator, cells: []const Cell) ![]u8 {
    try validateCells(alloc, cells);

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);

    try out.append(alloc, '{');
    for (cells, 0..) |c, i| {
        try appendValidatedCellValue(alloc, &out, c, i > 0);
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

/// Append one `"path": value` pair to `out`. This is the single canonical
/// per-value formatter shared by the relational base-row read path and the
/// segment read path, so a column reconstructs identically regardless of where
/// its value came from.
pub fn appendCellValue(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    path: []const u8,
    value_type: typed_dv.ValueType,
    is_json: bool,
    is_null: bool,
    value: typed_dv.TypedValue,
    needs_comma: bool,
) !void {
    const cell: Cell = .{
        .path = path,
        .value_type = value_type,
        .is_json = is_json,
        .is_null = is_null,
        .value = value,
    };
    try validateCell(alloc, cell);
    return try appendValidatedCellValue(alloc, out, cell, needs_comma);
}

fn appendValidatedCellValue(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), cell: Cell, needs_comma: bool) !void {
    var writer = std.Io.Writer.Allocating.fromArrayList(alloc, out);
    defer out.* = writer.toArrayList();
    writeCellMember(alloc, &writer.writer, cell, needs_comma) catch |err| switch (err) {
        error.WriteFailed => return error.OutOfMemory,
        else => return err,
    };
}

fn writeCellMember(scratch: Allocator, writer: *std.Io.Writer, cell: Cell, needs_comma: bool) !void {
    if (needs_comma) try writer.writeByte(',');
    try writeJsonString(writer, cell.path);
    try writer.writeByte(':');
    try writeCellValue(scratch, writer, cell, .physical);
}

/// Whole-row reconstruction historically formats physical f32/f64 values with
/// {d}; nested projections format their logical f64 values through JSON. Keep
/// that compatibility boundary explicit while sharing payload interpretation.
pub const JsonMode = enum { physical, logical };

pub fn writeCellValue(scratch: Allocator, writer: *std.Io.Writer, cell: Cell, mode: JsonMode) !void {
    if (cell.is_null) return writer.writeAll("null");
    if (cell.enum_record) |record| {
        const label = try record.definition.byId(std.math.cast(u32, cell.value.i64_val) orelse return error.InvalidSqlEnumSymbol);
        return writeJsonString(writer, label.text);
    }
    if (cell.sql_range_kind) |kind| {
        if (cell.value_type != .bytes_val) return error.InvalidRelationalRow;
        const value = try @import("../../../sql/range/storage.zig").jsonValueAlloc(scratch, kind, cell.value.bytes_val);
        defer scratch.free(value.string);
        return std.json.Stringify.value(value, .{}, writer);
    }
    switch (cell.value_type) {
        .datetime_ns => return error.InvalidRelationalRow,
        .f64_val => if (mode == .physical) try writer.print("{d}", .{cell.value.f64_val}) else try std.json.Stringify.value(cell.value.f64_val, .{}, writer),
        .u64_val => try writer.print("{d}", .{cell.value.u64_val}),
        .i64_val => try writer.print("{d}", .{cell.value.i64_val}),
        .numeric_val => switch (cell.value.numeric_val) {
            .u64_val => |number| try writer.print("{d}", .{number}),
            .i64_val => |number| try writer.print("{d}", .{number}),
            .f64_val => |number| if (mode == .physical) try writer.print("{d}", .{number}) else try std.json.Stringify.value(number, .{}, writer),
        },
        .bool_val => try writer.writeAll(if (cell.value.bool_val) "true" else "false"),
        .geo_point => {
            try writer.writeAll("{\"lat\":");
            if (mode == .physical) try writer.print("{d}", .{cell.value.geo_point.lat}) else try std.json.Stringify.value(cell.value.geo_point.lat, .{}, writer);
            try writer.writeAll(",\"lon\":");
            if (mode == .physical) try writer.print("{d}", .{cell.value.geo_point.lon}) else try std.json.Stringify.value(cell.value.geo_point.lon, .{}, writer);
            try writer.writeByte('}');
        },
        .bytes_val => {
            if (cell.is_numeric) {
                var value = try @import("../../../sql/numeric/storage.zig").jsonValueAlloc(scratch, cell.value.bytes_val);
                defer @import("../types.zig").deinitJsonValue(scratch, &value);
                try std.json.Stringify.value(value, .{}, writer);
            } else if (cell.sql_array_element_type) |kind| {
                var prepared = try @import("../query/native_array.zig").Prepared.init(scratch, kind, cell.value.bytes_val, false);
                _ = try prepared.size(scratch, .whole);
                try prepared.write(scratch, writer, .whole);
            } else if (cell.is_dense_vector) {
                if (mode == .physical) try validateDenseVectorBytes(cell.value.bytes_val) else if (cell.value.bytes_val.len % 4 != 0) return error.InvalidRelationalRow;
                try writer.writeByte('[');
                var offset: usize = 0;
                while (offset < cell.value.bytes_val.len) : (offset += 4) {
                    if (offset != 0) try writer.writeByte(',');
                    const value: f32 = @bitCast(std.mem.readInt(u32, cell.value.bytes_val[offset..][0..4], .little));
                    if (mode == .physical) try writer.print("{d}", .{value}) else try std.json.Stringify.value(@as(f64, value), .{}, writer);
                }
                try writer.writeByte(']');
            } else if (cell.is_json) {
                // findCell/ingestion establishes canonical JSON; Discarding can
                // count these immutable bytes without reading their payload.
                try writer.writeAll(cell.value.bytes_val);
            } else if (mode == .physical) try writeJsonString(writer, cell.value.bytes_val) else try std.json.Stringify.value(cell.value.bytes_val, .{}, writer);
        },
    }
}

fn writeJsonString(writer: *std.Io.Writer, value: []const u8) !void {
    if (!std.unicode.utf8ValidateSlice(value)) return error.InvalidRelationalRow;
    try std.json.Stringify.value(value, .{}, writer);
}

/// Lower a validated logical embedding into AROW's canonical binary payload.
/// Keeping this conversion in the codec gives writers and restore verification
/// one physical definition and lets index rebuilds bypass JSON parsing.
pub fn encodeDenseVectorValueAlloc(alloc: Allocator, value: std.json.Value) ![]u8 {
    if (value != .array) return error.InvalidBatchRequest;
    const byte_len = std.math.mul(usize, value.array.items.len, @sizeOf(f32)) catch
        return error.InvalidBatchRequest;
    const bytes = try alloc.alloc(u8, byte_len);
    errdefer alloc.free(bytes);
    for (value.array.items, 0..) |item, index| {
        const narrowed = try denseVectorElement(item);
        std.mem.writeInt(u32, bytes[index * 4 ..][0..4], @bitCast(narrowed), .little);
    }
    return bytes;
}

/// Round the API number directly into the canonical vector domain. Going via
/// f64 double-rounds decimal literals near an f32 midpoint.
pub fn denseVectorElement(value: std.json.Value) !f32 {
    const number: f32 = switch (value) {
        .integer => |integer| @floatFromInt(integer),
        .float => |float| @floatCast(float),
        .number_string => |text| std.fmt.parseFloat(f32, text) catch return error.InvalidBatchRequest,
        else => return error.InvalidBatchRequest,
    };
    if (!std.math.isFinite(number)) return error.InvalidBatchRequest;
    return number;
}

pub fn decodeDenseVectorValueAlloc(alloc: Allocator, bytes: []const u8) ![]f32 {
    try validateDenseVectorBytes(bytes);
    const vector = try alloc.alloc(f32, bytes.len / @sizeOf(f32));
    errdefer alloc.free(vector);
    for (vector, 0..) |*value, index|
        value.* = @bitCast(std.mem.readInt(u32, bytes[index * 4 ..][0..4], .little));
    return vector;
}

fn validateDenseVectorBytes(bytes: []const u8) !void {
    if (bytes.len % @sizeOf(f32) != 0) return error.InvalidRelationalRow;
    var offset: usize = 0;
    while (offset < bytes.len) : (offset += 4) {
        const value: f32 = @bitCast(std.mem.readInt(u32, bytes[offset..][0..4], .little));
        if (!std.math.isFinite(value)) return error.InvalidRelationalRow;
    }
}

pub fn appendJsonString(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    if (!std.unicode.utf8ValidateSlice(value)) return error.InvalidRelationalRow;
    try out.append(alloc, '"');
    for (value) |byte| {
        switch (byte) {
            '"' => try out.appendSlice(alloc, "\\\""),
            '\\' => try out.appendSlice(alloc, "\\\\"),
            0x08 => try out.appendSlice(alloc, "\\b"),
            0x0c => try out.appendSlice(alloc, "\\f"),
            '\n' => try out.appendSlice(alloc, "\\n"),
            '\r' => try out.appendSlice(alloc, "\\r"),
            '\t' => try out.appendSlice(alloc, "\\t"),
            0x00...0x07, 0x0b, 0x0e...0x1f => {
                try out.appendSlice(alloc, "\\u00");
                try out.append(alloc, hexDigit(byte >> 4));
                try out.append(alloc, hexDigit(byte & 0x0f));
            },
            else => try out.append(alloc, byte),
        }
    }
    try out.append(alloc, '"');
}

fn appendFmt(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), comptime fmt: []const u8, args: anytype) !void {
    var stack: [256]u8 = undefined;
    const text = std.fmt.bufPrint(&stack, fmt, args) catch |err| switch (err) {
        error.NoSpaceLeft => {
            const heap_text = try std.fmt.allocPrint(alloc, fmt, args);
            defer alloc.free(heap_text);
            try out.appendSlice(alloc, heap_text);
            return;
        },
    };
    try out.appendSlice(alloc, text);
}

fn hexDigit(value: u8) u8 {
    return if (value < 10) '0' + value else 'a' + (value - 10);
}

fn readU32(data: []const u8, pos: *usize) u32 {
    const val = std.mem.readInt(u32, data[pos.*..][0..4], .little);
    pos.* += 4;
    return val;
}

fn readU64(data: []const u8, pos: *usize) u64 {
    const val = std.mem.readInt(u64, data[pos.*..][0..8], .little);
    pos.* += 8;
    return val;
}

test "ordinal grouped integrity verifies selected values and full reads with canonical envelopes" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "n", .path = "n", .column_type = .integer },
        .{ .name = "wide", .path = "wide", .column_type = .string },
        .{ .name = "tail", .path = "tail", .column_type = .string },
    };
    const table = runtime_schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try PhysicalLayout.init(alloc, table);
    defer layout.deinit();
    const wide = try alloc.alloc(u8, 128 * 1024);
    defer alloc.free(wide);
    @memset(wide, 'x');
    const cells = [_]Cell{
        .{ .ordinal = 0, .path = "n", .value_type = .i64_val, .value = .{ .i64_val = 7 } },
        .{ .ordinal = 1, .path = "wide", .value_type = .bytes_val, .value = .{ .bytes_val = wide } },
        .{ .ordinal = 2, .path = "tail", .value_type = .bytes_val, .value = .{ .bytes_val = "last" } },
    };
    const raw = try serializeOrdinal(alloc, 1, &columns, &cells, @splat(42));
    defer alloc.free(raw);
    try std.testing.expect((try ChecksumGroups.init(raw, true)) != null);
    try validateOrdinalWithLayout(raw, table, &layout);
    try setOrdinalWriteTimestampNs(raw, 1234);
    try std.testing.expectEqual(@as(u64, 1234), try rowWriteTimestampNs(raw));
    try std.testing.expectEqualSlices(u8, &(@as([32]u8, @splat(42))), &(try rowSemanticHash(raw)));
    var narrow = try OrdinalProjectionPlan.init(alloc, table, &layout, &.{ "n", "tail" });
    defer narrow.deinit();
    var broad = try OrdinalProjectionPlan.init(alloc, table, &layout, &.{"wide"});
    defer broad.deinit();
    const corrupted = try alloc.dupe(u8, raw);
    defer alloc.free(corrupted);
    corrupted[checksum_group_bytes * 2] ^= 1;
    const row = try ordinalRowViewSelective(corrupted, table, &layout);
    const selected = try row.projectAlloc(alloc, narrow);
    defer alloc.free(selected);
    try std.testing.expectEqualStrings("{\"n\":7,\"tail\":\"last\"}", selected);
    try std.testing.expectError(error.RelationalRowChecksumMismatch, row.findCell(1));
    try std.testing.expectError(error.RelationalRowChecksumMismatch, row.projectAlloc(alloc, broad));
    try std.testing.expectError(error.RelationalRowChecksumMismatch, row.reconstructValueAlloc(alloc));
    try std.testing.expectError(error.RelationalRowChecksumMismatch, row.materializeRootAlloc(alloc));
    try std.testing.expectError(error.RelationalRowChecksumMismatch, row.cellIterator());
    try std.testing.expectError(error.RelationalRowChecksumMismatch, rowSemanticHash(corrupted));
    try std.testing.expectError(error.RelationalRowChecksumMismatch, validateOrdinalWithLayout(corrupted, table, &layout));
    @memcpy(corrupted, raw);
    corrupted[ordinal_write_timestamp_offset] ^= 1;
    try std.testing.expectError(error.RelationalRowChecksumMismatch, ordinalRowViewSelective(corrupted, table, &layout));
    @memcpy(corrupted, raw);
    const groups = (try ChecksumGroups.init(raw, true)).?;
    corrupted[groups.body.len + 8] ^= 1;
    try std.testing.expectError(error.RelationalRowChecksumMismatch, ordinalRowViewSelective(corrupted, table, &layout));
    @memcpy(corrupted, raw);
    std.mem.writeInt(u64, corrupted[corrupted.len - checksum_group_footer_len ..][0..8], std.math.maxInt(u64), .little);
    try std.testing.expectError(error.InvalidRelationalRow, ordinalRowViewSelective(corrupted, table, &layout));
}

test "ordinal checksum groups are canonical across thresholds and sparse layouts" {
    const alloc = std.testing.allocator;
    for ([_]usize{ 1, 128 }) |width| {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        const columns = try scratch.alloc(runtime_schema.RelationalColumn, width);
        for (columns, 0..) |*column, i| {
            const name = try std.fmt.allocPrint(scratch, "c{d}", .{i});
            column.* = .{ .name = name, .path = name, .column_type = .string };
        }
        const table = runtime_schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = columns };
        var layout = try PhysicalLayout.init(alloc, table);
        defer layout.deinit();
        for ([_]usize{ 65400, 65469, 65470, 65535, 65536 }) |size| {
            const payload = try scratch.alloc(u8, size);
            @memset(payload, 'x');
            const cells = [_]Cell{.{ .ordinal = @intCast(width - 1), .path = columns[width - 1].path, .value_type = .bytes_val, .value = .{ .bytes_val = payload } }};
            const raw = try serializeOrdinal(alloc, 1, columns, &cells, @splat(0));
            defer alloc.free(raw);
            try validateOrdinalWithLayout(raw, table, &layout);
            const groups = try ChecksumGroups.init(raw, true);
            const body_size = if (width == 1) ordinal_header_len + 2 + 8 + size else ordinal_header_len + 4 + sparse_entry_len + 4 + size;
            try std.testing.expectEqual(body_size >= checksum_group_threshold, groups != null);
            const row = try ordinalRowViewSelective(raw, table, &layout);
            try std.testing.expectEqualStrings(payload, (try row.findCell(width - 1)).?.value.bytes_val);
            if (width > 1) try std.testing.expect((try row.findCell(0)) == null);
            var plan = try OrdinalProjectionPlan.init(alloc, table, &layout, &.{columns[width - 1].name});
            defer plan.deinit();
            const projected = try row.projectAlloc(alloc, plan);
            defer alloc.free(projected);
            const strict = try ordinalRowView(raw, table, &layout);
            const expected = try strict.projectAlloc(alloc, plan);
            defer alloc.free(expected);
            try std.testing.expectEqualStrings(expected, projected);
        }
    }
}

test "ordinal checksum groups skip unrelated fixed slots but verify distant offsets" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const columns = try scratch.alloc(runtime_schema.RelationalColumn, 8192);
    const cells = try scratch.alloc(Cell, columns.len);
    for (columns, cells, 0..) |*column, *cell, i| {
        const name = try std.fmt.allocPrint(scratch, "c{d}", .{i});
        const last = i == columns.len - 1;
        column.* = .{ .name = name, .path = name, .column_type = if (last) .string else .integer };
        cell.* = .{ .ordinal = @intCast(i), .path = name, .value_type = if (last) .bytes_val else .i64_val, .value = if (last) .{ .bytes_val = "tail" } else .{ .i64_val = @intCast(i) } };
    }
    const table = runtime_schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = columns };
    var layout = try PhysicalLayout.init(alloc, table);
    defer layout.deinit();
    const raw = try serializeOrdinal(alloc, 1, columns, cells, @splat(0));
    defer alloc.free(raw);
    try validateOrdinalWithLayout(raw, table, &layout);
    const corrupted = try alloc.dupe(u8, raw);
    defer alloc.free(corrupted);
    const fixed_start = ordinal_header_len + 2 * layout.bitmap_len;
    corrupted[fixed_start + 1000 * 8] ^= 1;
    const row = try ordinalRowViewSelective(corrupted, table, &layout);
    try std.testing.expectEqual(@as(i64, 0), (try row.findCell(0)).?.value.i64_val);
    try std.testing.expectError(error.RelationalRowChecksumMismatch, row.findCell(1000));
    @memcpy(corrupted, raw);
    corrupted[fixed_start + layout.fixed_len] ^= 1;
    try std.testing.expectError(error.RelationalRowChecksumMismatch, ordinalRowViewSelective(corrupted, table, &layout));
}

test "relational nullness probes authenticate metadata without reading dense or sparse payloads" {
    const a = std.testing.allocator;
    for ([_]usize{ 5, 128 }) |width| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        const columns = try owned.alloc(runtime_schema.RelationalColumn, width);
        for (columns, 0..) |*column, i| {
            const name = try std.fmt.allocPrint(owned, "c{d}", .{i});
            column.* = .{ .name = name, .path = name, .column_type = .string, .allows_null = true };
        }
        columns[0].column_type = .boolean;
        columns[1].column_type = .json;
        columns[1].is_json = true;
        columns[1].json_kind = .any;
        const table = runtime_schema.TableSchema{ .version = 1, .storage_mode = .relational, .relational_columns = columns };
        var layout = try PhysicalLayout.init(a, table);
        defer layout.deinit();
        const payload = try owned.alloc(u8, 256 * 1024);
        @memset(payload, 'x');
        const cells = [_]Cell{
            .{ .ordinal = 0, .path = "c0", .value_type = .bool_val, .value = .{ .bool_val = false } },
            .{ .ordinal = 1, .path = "c1", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = "null" } },
            .{ .ordinal = 2, .path = "c2", .value_type = .bytes_val, .is_null = true, .value = .{ .bytes_val = "" } },
            .{ .ordinal = 4, .path = "c4", .value_type = .bytes_val, .value = .{ .bytes_val = payload } },
        };
        const encoded = try serializeOrdinal(a, 1, columns, &cells, @splat(0));
        defer a.free(encoded);
        const row = try ordinalRowViewSelective(encoded, table, &layout);
        try std.testing.expectEqual(width == 128, row.parsed.capabilities & capability_sparse_slots != 0);
        try std.testing.expect(!(try row.isSqlNull(0)));
        try std.testing.expect(!(try row.isSqlNull(1))); // JSON null is a datum.
        try std.testing.expect(try row.isSqlNull(2));
        try std.testing.expect(try row.isSqlNull(3)); // Absent.
        try std.testing.expect(!(try row.isSqlNull(4)));
        try std.testing.expectError(error.RelationalRowSchemaMismatch, row.isSqlNull(width));
        try std.testing.expect(row.checksum_groups != null);
        const body = (try row.findCell(4)).?.value.bytes_val;
        encoded[@intFromPtr(body.ptr) - @intFromPtr(encoded.ptr) + body.len - 1] ^= 1;
        const selective = try ordinalRowViewSelective(encoded, table, &layout);
        // Nullness observes only the authenticated metadata. Reading the value
        // or the complete row must still detect the damaged, unread body.
        try std.testing.expect(!(try selective.isSqlNull(4)));
        try std.testing.expectError(error.RelationalRowChecksumMismatch, selective.findCell(4));
        try std.testing.expectError(error.RelationalRowChecksumMismatch, validateOrdinalWithLayout(encoded, table, &layout));
        encoded[ordinal_write_timestamp_offset] ^= 1;
        try std.testing.expectError(error.RelationalRowChecksumMismatch, ordinalRowViewSelective(encoded, table, &layout));
    }
}

test "ordinal rows bind layout support projection checksum and canonical bytes" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "name", .path = "name", .column_type = .string, .required = true },
        .{ .name = "count", .path = "count", .column_type = .integer, .required = true },
        .{ .name = "active", .path = "active", .column_type = .boolean, .allows_null = true },
        .{ .name = "payload", .path = "payload", .column_type = .json, .is_json = true, .json_kind = .any },
        .{ .name = "note", .path = "note", .column_type = .string },
    };
    const schema = runtime_schema.TableSchema{
        .version = 7,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    const cells = [_]Cell{
        .{ .ordinal = 0, .path = "name", .value_type = .bytes_val, .value = .{ .bytes_val = "alpha" } },
        .{ .ordinal = 1, .path = "count", .value_type = .i64_val, .value = .{ .i64_val = -42 } },
        .{ .ordinal = 2, .path = "active", .value_type = .bool_val, .is_null = true, .value = .{ .bool_val = false } },
        .{ .ordinal = 3, .path = "payload", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = "{\"x\":1}" } },
    };

    const semantic_hash = @as([semantic_hash_len]u8, @splat(0x5a));
    const encoded = try serializeOrdinal(alloc, schema.version, &columns, &cells, semantic_hash);
    defer alloc.free(encoded);
    try std.testing.expectEqual(@as(usize, 99), encoded.len);
    const stored_semantic_hash = try rowSemanticHash(encoded);
    try std.testing.expectEqualSlices(u8, &semantic_hash, &stored_semantic_hash);
    try std.testing.expectEqual(@as(u64, 0), try rowWriteTimestampNs(encoded));
    try setOrdinalWriteTimestampNs(encoded, 123_456);
    try std.testing.expectEqual(@as(u64, 123_456), try rowWriteTimestampNs(encoded));
    const timestamped_semantic_hash = try rowSemanticHash(encoded);
    try std.testing.expectEqualSlices(u8, &semantic_hash, &timestamped_semantic_hash);
    var physical_layout = try PhysicalLayout.init(alloc, schema);
    defer physical_layout.deinit();
    const trusted_projected = (try findCellByOrdinalTrusted(encoded, schema, &physical_layout, 1)).?;
    try std.testing.expectEqual(@as(i64, -42), trusted_projected.value.i64_val);
    try std.testing.expectEqual(@as(u32, 7), try rowSchemaVersion(encoded));
    try validateOrdinal(encoded, schema);
    const projected = (try findCellByOrdinal(encoded, schema, 1)).?;
    try std.testing.expectEqual(@as(i64, -42), projected.value.i64_val);
    try std.testing.expect((try findCellByOrdinal(encoded, schema, 4)) == null);
    const projected_json = try projectOrdinalFieldsWithLayoutAlloc(
        alloc,
        encoded,
        schema,
        &physical_layout,
        &.{ "payload", "name" },
    );
    defer alloc.free(projected_json);
    try std.testing.expectEqualStrings("{\"payload\":{\"x\":1},\"name\":\"alpha\"}", projected_json);
    const trusted_projected_json = try projectOrdinalFieldsTrustedWithLayoutAlloc(
        alloc,
        encoded,
        schema,
        &physical_layout,
        &.{ "payload", "name" },
    );
    defer alloc.free(trusted_projected_json);
    try std.testing.expectEqualStrings(projected_json, trusted_projected_json);

    const json = try reconstructOrdinalValueAlloc(alloc, encoded, schema);
    defer alloc.free(json);
    try std.testing.expectEqualStrings("{\"name\":\"alpha\",\"count\":-42,\"active\":null,\"payload\":{\"x\":1}}", json);

    var wrong_schema = schema;
    wrong_schema.version = 8;
    try std.testing.expectError(error.RelationalRowSchemaMismatch, validateOrdinal(encoded, wrong_schema));

    const corrupt = try alloc.dupe(u8, encoded);
    defer alloc.free(corrupt);
    corrupt[corrupt.len - checksum_len - 1] ^= 1;
    try std.testing.expectError(error.RelationalRowChecksumMismatch, validateOrdinal(corrupt, schema));
    try std.testing.expectError(error.RelationalRowChecksumMismatch, rowSemanticHash(corrupt));

    const unsupported = try alloc.dupe(u8, encoded);
    defer alloc.free(unsupported);
    std.mem.writeInt(u32, unsupported[12..16], 1 << 31, .little);
    const unsupported_checksum = std.hash.Crc32.hash(unsupported[0 .. unsupported.len - checksum_len]);
    std.mem.writeInt(u32, unsupported[unsupported.len - checksum_len ..][0..checksum_len], unsupported_checksum, .little);
    try std.testing.expectError(error.UnsupportedRelationalRowVersion, rowSemanticHash(unsupported));
    try std.testing.expectError(error.UnsupportedRelationalRowVersion, validateOrdinal(unsupported, schema));

    // A null fixed-width slot must remain zero even under a valid checksum.
    const noncanonical = try alloc.dupe(u8, encoded);
    defer alloc.free(noncanonical);
    const fixed_start = ordinal_header_len + 2; // two one-byte bitmaps
    noncanonical[fixed_start + 8] = 1; // boolean slot after the i64 slot
    const checksum = std.hash.Crc32.hash(noncanonical[0 .. noncanonical.len - checksum_len]);
    std.mem.writeInt(u32, noncanonical[noncanonical.len - checksum_len ..][0..checksum_len], checksum, .little);
    try std.testing.expectError(error.NonCanonicalRelationalRow, validateOrdinal(noncanonical, schema));
}

test "ordinal rows use sparse slots for wide optional schemas" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "c0", .path = "c0", .column_type = .integer },
        .{ .name = "c1", .path = "c1", .column_type = .integer },
        .{ .name = "c2", .path = "c2", .column_type = .integer },
        .{ .name = "c3", .path = "c3", .column_type = .integer },
        .{ .name = "c4", .path = "c4", .column_type = .integer },
        .{ .name = "c5", .path = "c5", .column_type = .integer },
        .{ .name = "c6", .path = "c6", .column_type = .integer },
        .{ .name = "c7", .path = "c7", .column_type = .integer },
        .{ .name = "c8", .path = "c8", .column_type = .integer },
        .{ .name = "c9", .path = "c9", .column_type = .integer },
        .{ .name = "c10", .path = "c10", .column_type = .integer },
        .{ .name = "c11", .path = "c11", .column_type = .integer },
        .{ .name = "c12", .path = "c12", .column_type = .integer },
        .{ .name = "c13", .path = "c13", .column_type = .integer },
        .{ .name = "c14", .path = "c14", .column_type = .integer },
        .{ .name = "c15", .path = "c15", .column_type = .integer, .allows_null = true },
    };
    const schema: runtime_schema.TableSchema = .{
        .version = 9,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    const cells = [_]Cell{
        .{ .ordinal = 15, .path = "c15", .value_type = .i64_val, .value = .{ .i64_val = 42 } },
    };
    const encoded = try serializeOrdinal(alloc, schema.version, &columns, &cells, @as([semantic_hash_len]u8, @splat(0x33)));
    defer alloc.free(encoded);
    try std.testing.expectEqual(capability_sparse_slots, std.mem.readInt(u32, encoded[12..16], .little));
    try std.testing.expectEqual(
        ordinal_header_len + @sizeOf(u32) + sparse_entry_len + @sizeOf(u32) + @sizeOf(i64) + checksum_len,
        encoded.len,
    );
    try validateOrdinal(encoded, schema);
    try std.testing.expect((try findCellByOrdinal(encoded, schema, 0)) == null);
    try std.testing.expectEqual(@as(i64, 42), (try findCellByOrdinal(encoded, schema, 15)).?.value.i64_val);

    const null_cells = [_]Cell{
        .{ .ordinal = 15, .path = "c15", .value_type = .i64_val, .is_null = true, .value = .{ .i64_val = 0 } },
    };
    const encoded_null = try serializeOrdinal(alloc, schema.version, &columns, &null_cells, @as([semantic_hash_len]u8, @splat(0x44)));
    defer alloc.free(encoded_null);
    try std.testing.expectEqual(
        ordinal_header_len + @sizeOf(u32) + sparse_entry_len + @sizeOf(u32) + checksum_len,
        encoded_null.len,
    );
    const decoded_null = (try findCellByOrdinal(encoded_null, schema, 15)).?;
    try std.testing.expect(decoded_null.is_null);
}

test "ordinal typed projection preserves SQL types null absence and exact JSON" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "s", .path = "s", .column_type = .string },
        .{ .name = "i", .path = "i", .column_type = .integer },
        .{ .name = "f", .path = "f", .column_type = .number },
        .{ .name = "b", .path = "b", .column_type = .boolean },
        .{ .name = "d", .path = "d", .column_type = .datetime },
        .{ .name = "j", .path = "j", .column_type = .json, .is_json = true, .json_kind = .any },
        .{ .name = "n", .path = "n", .column_type = .string, .allows_null = true },
        .{ .name = "absent", .path = "absent", .column_type = .string },
        .{ .name = "json_null", .path = "json_null", .column_type = .json, .is_json = true, .json_kind = .any },
    };
    const schema: runtime_schema.TableSchema = .{ .version = 2, .storage_mode = .relational, .relational_columns = &columns };
    const cells = [_]Cell{
        .{ .ordinal = 0, .path = "s", .value_type = .bytes_val, .value = .{ .bytes_val = "hello\nworld" } },
        .{ .ordinal = 1, .path = "i", .value_type = .i64_val, .value = .{ .i64_val = 9007199254740993 } },
        .{ .ordinal = 2, .path = "f", .value_type = .f64_val, .value = .{ .f64_val = 1.25 } },
        .{ .ordinal = 3, .path = "b", .value_type = .bool_val, .value = .{ .bool_val = true } },
        .{ .ordinal = 4, .path = "d", .value_type = .u64_val, .value = .{ .u64_val = std.math.maxInt(u64) } },
        .{ .ordinal = 5, .path = "j", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = "{\"exact\":9007199254740993}" } },
        .{ .ordinal = 6, .path = "n", .value_type = .bytes_val, .is_null = true, .value = .{ .bytes_val = "" } },
        .{ .ordinal = 8, .path = "json_null", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = "null" } },
    };
    const encoded = try serializeOrdinal(alloc, schema.version, &columns, &cells, @as([semantic_hash_len]u8, @splat(0)));
    defer alloc.free(encoded);
    var layout = try PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    var plan = try OrdinalProjectionPlan.init(alloc, schema, &layout, &.{ "s", "i", "f", "b", "d", "j", "n", "absent", "json_null" });
    defer plan.deinit();
    const row = try ordinalRowViewSelective(encoded, schema, &layout);
    const NullNames = struct {
        fn check(allocator: Allocator, view: OrdinalRowView) !void {
            const names = try view.jsonNullFieldsAlloc(allocator);
            defer {
                for (names) |name| allocator.free(name);
                allocator.free(names);
            }
            try std.testing.expectEqual(@as(usize, 1), names.len);
            try std.testing.expectEqualStrings("json_null", names[0]);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, NullNames.check, .{row});

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const projection = try row.projectSqlTypedAlloc(arena.allocator(), plan);
    const value = projection.value;
    const text = try row.projectAlloc(arena.allocator(), plan);
    const typed_text = try std.json.Stringify.valueAlloc(arena.allocator(), value, .{});
    try std.testing.expectEqualStrings(text, typed_text);
    try std.testing.expectEqual(@as(i64, 9007199254740993), value.object.get("i").?.integer);
    try std.testing.expectEqualStrings("18446744073709551615", value.object.get("d").?.number_string);
    try std.testing.expectEqualStrings("9007199254740993", value.object.get("j").?.object.get("exact").?.number_string);
    try std.testing.expect(value.object.get("n").? == .null);
    try std.testing.expect(value.object.get("absent") == null);
    try std.testing.expect(value.object.get("json_null").? == .null);
    try std.testing.expectEqual(value.object.count(), projection.sql_nulls.len);
    try std.testing.expect(projection.sql_nulls[value.object.getIndex("n").?]);
    try std.testing.expect(!projection.sql_nulls[value.object.getIndex("json_null").?]);
}

test "ordinal root materialization preserves exact nested JSON numbers" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "payload", .path = "payload", .column_type = .json, .is_json = true, .json_kind = .any },
    };
    const schema: runtime_schema.TableSchema = .{
        .version = 10,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    const cells = [_]Cell{.{
        .ordinal = 0,
        .path = "payload",
        .value_type = .bytes_val,
        .is_json = true,
        .value = .{ .bytes_val = "{\"exact\":9007199254740993}" },
    }};
    const encoded = try serializeOrdinal(alloc, schema.version, &columns, &cells, @as([semantic_hash_len]u8, @splat(0x41)));
    defer alloc.free(encoded);
    var layout = try PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    var materialized = try materializeOrdinalRootWithLayoutAlloc(alloc, encoded, schema, &layout);
    defer materialized.deinit(alloc);
    const payload = materialized.root.object.get("payload").?;
    try std.testing.expectEqualStrings(
        "9007199254740993",
        payload.object.get("exact").?.number_string,
    );
}

fn testBorrowedCellMaterialization(alloc: Allocator) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const bytes = "{\"n\":9007199254740993,\"plain\":\"stable\",\"escaped\":\"line\\nbreak\"}";
    const column = runtime_schema.RelationalColumn{ .name = "payload", .path = "payload", .column_type = .json, .is_json = true, .json_kind = .any };
    const cell = Cell{ .ordinal = 0, .path = "payload", .is_json = true, .value_type = .bytes_val, .value = .{ .bytes_val = bytes } };
    const borrowed = try borrowedJsonValueFromCellAlloc(scratch, column, cell);
    const owned = try ownedJsonValueFromCellAlloc(scratch, column, cell);
    try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(scratch, owned, .{}), try std.json.Stringify.valueAlloc(scratch, borrowed, .{}));
    const stable = borrowed.object.get("plain").?.string;
    try std.testing.expect(@intFromPtr(stable.ptr) >= @intFromPtr(bytes.ptr) and @intFromPtr(stable.ptr) + stable.len <= @intFromPtr(bytes.ptr) + bytes.len);
    try std.testing.expect(owned.object.get("plain").?.string.ptr != stable.ptr);
    try std.testing.expectEqualStrings("9007199254740993", borrowed.object.get("n").?.number_string);
    try std.testing.expectEqualStrings("line\nbreak", borrowed.object.get("escaped").?.string);
}

test "ordinal borrowed cell materialization pins payloads and preserves exact JSON" {
    try testBorrowedCellMaterialization(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testBorrowedCellMaterialization, .{});
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const column = runtime_schema.RelationalColumn{ .name = "text", .path = "text", .column_type = .string };
    const cell = Cell{ .ordinal = 0, .path = "text", .value_type = .bytes_val, .value = .{ .bytes_val = "stable" } };
    try std.testing.expectEqualStrings("stable", (try borrowedJsonValueFromCellAlloc(failing.allocator(), column, cell)).string);
    try std.testing.expectError(error.OutOfMemory, ownedJsonValueFromCellAlloc(failing.allocator(), column, cell));
}

test "ordinal borrowed JSON matches validating parser for nested and malformed values" {
    const values = [_][]const u8{
        "null",                                                                                        "true",                                                                    "false", "-0", "1e300", "\"text\"", "[]", "{}",
        "[null,true,false,0,-0,18446744073709551616,1e-99,\"plain\",\"\\u00e9\\ud83d\\ude00\",{},[]]", "{\"\\u006b\":{\"a\":[{\"b\":[1,2,3]},[\"x\"]]},\"n\":-9007199254740993}",
    };
    for (values) |bytes| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const alloc = arena.allocator();
        const expected = try std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{ .parse_numbers = false });
        const actual = try borrowedJsonValueLeaky(alloc, bytes);
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(alloc, expected, .{}), try std.json.Stringify.valueAlloc(alloc, actual, .{}));
    }
    const invalid = [_][]const u8{ "", "[", "{", "[1,]", "{\"a\":}", "{\"a\" 1}", "true false", "01", "[1}", "{\"a\":1,\"\\u0061\":2}", "\"\\ud800\"" };
    for (invalid) |bytes| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const alloc = arena.allocator();
        const expected = std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{ .parse_numbers = false });
        if (expected) |_| return error.TestUnexpectedResult else |err| try std.testing.expectError(err, borrowedJsonValueLeaky(alloc, bytes));
    }
    // Heap-backed scanner/container stacks, not recursive parser frames.
    var nested: [2049]u8 = undefined;
    @memset(nested[0..1024], '[');
    nested[1024] = '0';
    @memset(nested[1025..], ']');
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    _ = try borrowedJsonValueLeaky(arena.allocator(), &nested);
}

test "ordinal rows store dense vectors as canonical binary values" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "embedding", .path = "embedding", .column_type = .dense_vector },
        .{ .name = "name", .path = "name", .column_type = .string },
    };
    const schema: runtime_schema.TableSchema = .{
        .version = 11,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "[1.5,-2,0.25]", .{});
    defer parsed.deinit();
    const vector_bytes = try encodeDenseVectorValueAlloc(alloc, parsed.value);
    defer alloc.free(vector_bytes);
    const cells = [_]Cell{
        .{
            .ordinal = 0,
            .path = "embedding",
            .value_type = .bytes_val,
            .is_dense_vector = true,
            .value = .{ .bytes_val = vector_bytes },
        },
        .{ .ordinal = 1, .path = "name", .value_type = .bytes_val, .value = .{ .bytes_val = "alpha" } },
    };

    const encoded = try serializeOrdinal(alloc, schema.version, &columns, &cells, @as([semantic_hash_len]u8, @splat(0x44)));
    defer alloc.free(encoded);
    const projected = (try findCellByOrdinal(encoded, schema, 0)).?;
    try std.testing.expect(projected.is_dense_vector);
    try std.testing.expect(!projected.is_json);
    try std.testing.expectEqualSlices(u8, vector_bytes, projected.value.bytes_val);
    const vector = try decodeDenseVectorValueAlloc(alloc, projected.value.bytes_val);
    defer alloc.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 1.5, -2, 0.25 }, vector);

    const reconstructed = try reconstructOrdinalValueAlloc(alloc, encoded, schema);
    defer alloc.free(reconstructed);
    try std.testing.expectEqualStrings("{\"embedding\":[1.5,-2,0.25],\"name\":\"alpha\"}", reconstructed);

    var layout = try PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    var materialized = try materializeOrdinalDocumentWithLayoutAlloc(alloc, encoded, schema, &layout);
    defer materialized.deinit(alloc);
    try std.testing.expectEqualStrings(reconstructed, materialized.json);
    try std.testing.expect(materialized.retainedBytes() > materialized.json.len);
    const materialized_vector = materialized.root.object.get("embedding") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(usize, 3), materialized_vector.array.items.len);
    try std.testing.expectEqual(@as(f64, -2), materialized_vector.array.items[1].float);
    try std.testing.expectEqualStrings("alpha", materialized.root.object.get("name").?.string);

    const non_finite = [_]u8{ 0, 0, 0x80, 0x7f };
    const invalid_cells = [_]Cell{.{
        .ordinal = 0,
        .path = "embedding",
        .value_type = .bytes_val,
        .is_dense_vector = true,
        .value = .{ .bytes_val = &non_finite },
    }};
    try std.testing.expectError(
        error.InvalidRelationalRow,
        serializeOrdinal(alloc, schema.version, &columns, &invalid_cells, @as([semantic_hash_len]u8, @splat(0x55))),
    );
}

test "public graph metric borrowed wire native SQL array writer matches logical envelopes across PostgreSQL goldens" {
    const a = std.testing.allocator;
    const arrays = @import("../../../sql/array/value.zig");
    const storage = @import("../../../sql/array/storage.zig");
    const Fixture = struct { entries: []const struct { element_type: arrays.ElementType, binary: []const u8 } };
    const fixture = try std.json.parseFromSlice(Fixture, a, @embedFile("../../../sql/fixtures/sql_array_binary_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    for (fixture.value.entries) |entry| {
        const binary = try a.alloc(u8, entry.binary.len / 2);
        defer a.free(binary);
        _ = try std.fmt.hexToBytes(binary, entry.binary);
        var original = try @import("../../../sql/array/binary.zig").decode(a, entry.element_type, binary, .{});
        defer original.deinit();
        const bytes = try storage.encodeAlloc(a, original.value, .{});
        defer a.free(bytes);
        const cell: Cell = .{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = entry.element_type, .value = .{ .bytes_val = bytes } };
        const column: runtime_schema.RelationalColumn = .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = entry.element_type };
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const legacy = try ownedJsonValueFromCellAlloc(arena.allocator(), column, cell);
        const expected = try std.json.Stringify.valueAlloc(a, legacy, .{});
        defer a.free(expected);
        for ([_]JsonMode{ .physical, .logical }) |mode| {
            var writer = std.Io.Writer.Allocating.init(a);
            defer writer.deinit();
            try writeCellValue(a, &writer.writer, cell, mode);
            try std.testing.expectEqualStrings(expected, writer.written());
        }
    }
}

test "ordinal native SQL projection owns arrays numeric and missing cells across cursor advance" {
    const a = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .int64 },
        .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric },
        .{ .name = "s", .path = "s", .column_type = .string },
        .{ .name = "j", .path = "j", .column_type = .json, .is_json = true, .json_kind = .any },
        .{ .name = "missing", .path = "missing", .column_type = .integer, .allows_null = true },
        .{ .name = "null", .path = "null", .column_type = .string, .allows_null = true },
    };
    const schema: runtime_schema.TableSchema = .{ .version = 2, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try PhysicalLayout.init(a, schema);
    defer layout.deinit();
    var array = try @import("../../../sql/array/text.zig").decode(a, .int64, "[0:2]={9007199254740993,NULL,-7}", .{});
    defer array.deinit();
    const payload = try @import("../../../sql/array/storage.zig").encodeAlloc(a, array.value, .{});
    defer a.free(payload);
    const number = try @import("../../../sql/numeric/storage.zig").encodeJsonAlloc(a, .{ .string = "9007199254740993.1200" });
    defer a.free(number);
    const cells = [_]Cell{
        .{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = .int64, .value = .{ .bytes_val = payload } },
        .{ .ordinal = 1, .path = "n", .value_type = .bytes_val, .is_numeric = true, .value = .{ .bytes_val = number } },
        .{ .ordinal = 2, .path = "s", .value_type = .bytes_val, .value = .{ .bytes_val = "retained" } },
        .{ .ordinal = 3, .path = "j", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = "null" } },
        .{ .ordinal = 5, .path = "null", .value_type = .bytes_val, .is_null = true, .value = .{ .bytes_val = "" } },
    };
    const encoded = try serializeOrdinal(a, schema.version, &columns, &cells, @splat(0));
    defer a.free(encoded);
    const row = try ordinalRowViewTrusted(encoded, schema, &layout);
    var plan = try OrdinalProjectionPlan.init(a, schema, &layout, &.{ "a", "n", "s", "j", "missing", "null" });
    defer plan.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const projection = try row.projectSqlDatumsAlloc(arena.allocator(), plan);
    @memset(encoded, 0);
    try std.testing.expectEqual(@as(i64, 9007199254740993), projection.values[0].array.?.flatCell(0).value.integer);
    try std.testing.expectEqual(@as(i32, 0), projection.values[0].array.?.dimensions[0].lower);
    try std.testing.expect(projection.values[0].array.?.flatCell(1).sql_null);
    var context: @import("../../../sql/numeric/value.zig").Context = .{ .alloc = a };
    const text = try @import("../../../sql/numeric/value.zig").format(&context, projection.values[1].numeric.?.*);
    defer a.free(text);
    try std.testing.expectEqualStrings("9007199254740993.1200", text);
    try std.testing.expectEqualStrings("retained", projection.values[2].value.string);
    try std.testing.expect(projection.values[3].value == .null and !projection.values[3].sql_null);
    try std.testing.expect(!projection.presence[4] and projection.values[4].sql_null);
    try std.testing.expect(projection.presence[5] and projection.values[5].sql_null);
}

test "ordinal native SQL projection avoids public array envelope allocations" {
    const a = std.testing.allocator;
    const arrays = @import("../../../sql/array/value.zig");
    const storage = @import("../../../sql/array/storage.zig");
    const test_alloc = @import("../../lite/test_allocator.zig");
    const elements = try a.alloc(arrays.Element, 32768);
    defer a.free(elements);
    @memset(elements, arrays.Element.json(.{ .integer = 42 }));
    const array = try arrays.Value.init(.int64, &.{.{ .length = 32768, .lower = 1 }}, elements, .{});
    const payload = try storage.encodeAlloc(a, array, .{});
    defer a.free(payload);
    const columns = [_]runtime_schema.RelationalColumn{.{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .int64 }};
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try PhysicalLayout.init(a, schema);
    defer layout.deinit();
    const encoded = try serializeOrdinal(a, 1, &columns, &.{.{ .ordinal = 0, .path = "a", .value_type = .bytes_val, .sql_array_element_type = .int64, .value = .{ .bytes_val = payload } }}, @splat(0));
    defer a.free(encoded);
    const row = try ordinalRowViewTrusted(encoded, schema, &layout);
    var plan = try OrdinalProjectionPlan.init(a, schema, &layout, &.{"a"});
    defer plan.deinit();
    var peaks: [2]usize = undefined;
    for ([_]bool{ false, true }, &peaks) |native, *peak| {
        var no_resize: test_alloc.NoResizeAllocator = .{ .backing = a };
        var budget: test_alloc.BudgetAllocator = .{ .backing = no_resize.allocator() };
        {
            var arena = std.heap.ArenaAllocator.init(budget.allocator());
            defer arena.deinit();
            if (native) {
                const projected = try row.projectSqlDatumsAlloc(arena.allocator(), plan);
                try std.testing.expectEqual(@as(usize, 32768), projected.values[0].array.?.cardinality());
                try std.testing.expectEqual(@as(i64, 42), projected.values[0].array.?.flatCell(32767).value.integer);
            } else {
                const projected = try row.projectSqlTypedAlloc(arena.allocator(), plan);
                try std.testing.expect(projected.value.object.get("a").? == .object);
            }
            peak.* = budget.peak;
        }
        try std.testing.expectEqual(@as(usize, 0), budget.live);
    }
    // A generous allocation bound guards against reintroducing envelopes,
    // independent of allocator size classes and exact arena growth policy.
    try std.testing.expect(peaks[1] < peaks[0] / 2);
    std.debug.print("SQL array boundary: stored={d} public_peak={d} native_peak={d}\n", .{ payload.len, peaks[0], peaks[1] });
}

test "backup preflight relational JSON admission measures expanded strings before allocation" {
    const a = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{.{ .name = "body", .path = "body", .column_type = .string }};
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    const text: [1024]u8 = @splat(1);
    const cells = [_]Cell{.{ .ordinal = 0, .path = "body", .value_type = .bytes_val, .value = .{ .bytes_val = &text } }};
    const encoded = try serializeOrdinal(a, schema.version, &columns, &cells, @as([semantic_hash_len]u8, @splat(0x44)));
    defer a.free(encoded);
    var layout = try PhysicalLayout.init(a, schema);
    defer layout.deinit();
    const expected = try reconstructOrdinalValueWithLayoutAlloc(a, encoded, schema, &layout);
    defer a.free(expected);
    try std.testing.expect(expected.len > encoded.len);
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.StreamTooLong, reconstructOrdinalValueWithLayoutLimitedAlloc(failing.allocator(), encoded, schema, &layout, expected.len - 1));
    const actual = try reconstructOrdinalValueWithLayoutLimitedAlloc(a, encoded, schema, &layout, expected.len);
    defer a.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectError(error.OutOfMemory, reconstructOrdinalValueWithLayoutLimitedAlloc(failing.allocator(), encoded, schema, &layout, expected.len));
}
