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
const schema_mod = @import("../schema.zig");
const persistence = @import("../../common/relation_persistence.zig");
const persistence_codec = @import("../../common/relation_persistence_codec.zig");
const row_codec = @import("algebraic/relational_row_codec.zig");

pub const key = "\x00\x00__metadata__:table_catalog";
pub const encoded_len: usize = 72;
pub const Encoded = struct {
    bytes: [encoded_len + 4 + persistence_codec.descriptor_bytes + persistence_codec.owner_bytes]u8 = @splat(0),
    len: usize = encoded_len,
    pub fn slice(self: *const Encoded) []const u8 {
        return self.bytes[0..self.len];
    }
};
const magic = "ATBL";
const format_version: u32 = 3;
pub const maximum_transaction_effect_format: u8 = 3;
pub const maximum_row_heap_format: u8 = 1;
pub const replication_source_apply_format: u8 = 3;
pub const maximum_logical_capture_format: u8 = replication_source_apply_format;
const logical_capture_catalog_version: u32 = 6;
const row_heap_catalog_version: u32 = 8;
pub const default_transaction_admission_bytes: u64 = 128 * 1024 * 1024;

pub const IndexState = enum(u8) {
    none = 0,
    pending = 1,
    building = 2,
    ready = 3,
    failed = 4,
};

pub const RowPolicyPhase = enum(u8) {
    disabled = 0,
    /// Metadata has announced a new generation, but owners are not yet all
    /// installed. External reads and writes fail closed in this phase.
    preparing = 1,
    /// The generation is active and every external operation needs a bound
    /// principal/setting/policy proof; raw DB entrypoints remain denied.
    active = 2,
};

/// Small transactional table facts used on hot control paths. This deliberately
/// contains no variable-length data, making catalog updates allocation-free.
pub const Catalog = struct {
    mode_initialized: bool = false,
    storage_mode: schema_mod.StorageMode = .document,
    active_schema_version: u32 = 0,
    schema_format_version: u32 = schema_mod.storage_format_version,
    row_format_version: u32 = row_codec.ordinal_version,
    /// Presence summary: zero means empty and one means user data is present.
    /// Exact cardinality lives in the identity visibility summary, avoiding a
    /// hot catalog rewrite on every mutation.
    row_count: u64 = 0,
    generation: u64 = 0,
    index_state: IndexState = .none,
    reconciled: bool = false,
    /// Logical command policy, replicated with the table rather than inferred
    /// from a replica's local memory envelope. Local pressure only delays apply.
    transaction_admission_bytes: u64 = default_transaction_admission_bytes,
    row_policy_phase: RowPolicyPhase = .disabled,
    /// The published restore receipt still pins the first policy program.
    /// Old owners must reject this catalog until a matching install commits.
    restore_policy_required: bool = false,
    row_policy_generation: u64 = 0,
    row_policy_catalog_epoch: u64 = 0,

    sql_persistence: ?persistence.Descriptor = null,
    /// Sticky graph-intent decoder fence. First admission updates this catalog
    /// in the same primary-store batch as the prepare vote and row intents.
    transaction_effect_format: u8 = 0,
    row_heap_format: u8 = 0,
    logical_capture_format: u8 = 0,

    /// The legacy image remains byte-identical for permanent tables. Callers
    /// persisting a potentially process-owned table must use encodeDurable.
    pub fn encode(self: Catalog) [encoded_len]u8 {
        std.debug.assert(self.sql_persistence == null and self.transaction_effect_format == 0 and self.row_heap_format == 0 and self.logical_capture_format == 0);
        var out: [encoded_len]u8 = @splat(0);
        @memcpy(out[0..4], magic);
        std.mem.writeInt(u32, out[4..8], format_version, .little);
        out[8] = @intFromBool(self.mode_initialized);
        out[9] = @backingInt(self.storage_mode);
        out[10] = @backingInt(self.index_state);
        out[11] = @intFromBool(self.reconciled);
        std.mem.writeInt(u32, out[12..16], self.active_schema_version, .little);
        std.mem.writeInt(u32, out[16..20], self.schema_format_version, .little);
        std.mem.writeInt(u32, out[20..24], self.row_format_version, .little);
        std.mem.writeInt(u64, out[24..32], self.row_count, .little);
        std.mem.writeInt(u64, out[32..40], self.generation, .little);
        std.mem.writeInt(u64, out[40..48], self.transaction_admission_bytes, .little);
        out[48] = @backingInt(self.row_policy_phase);
        // Older readers reject the marker. A flipped storage-mode byte on
        // a protected relational catalog cannot turn it into a document.
        if (self.row_policy_phase != .disabled and self.storage_mode == .document) out[49] = 1;
        out[50] = @intFromBool(self.restore_policy_required);
        std.mem.writeInt(u64, out[56..64], self.row_policy_generation, .little);
        std.mem.writeInt(u64, out[64..72], self.row_policy_catalog_epoch, .little);
        return out;
    }

    pub fn encodeDurable(self: Catalog) !Encoded {
        var base = self;
        base.sql_persistence = null;
        base.transaction_effect_format = 0;
        base.row_heap_format = 0;
        base.logical_capture_format = 0;
        var out: Encoded = .{};
        @memcpy(out.bytes[0..encoded_len], &base.encode());
        if (self.transaction_effect_format > maximum_transaction_effect_format) return error.UnsupportedTableCatalogVersion;
        if (self.row_heap_format > maximum_row_heap_format or self.logical_capture_format > maximum_logical_capture_format) return error.UnsupportedTableCatalogVersion;
        if (self.row_heap_format != 0) {
            std.mem.writeInt(u32, out.bytes[4..8], row_heap_catalog_version, .little);
            out.bytes[encoded_len] = self.transaction_effect_format;
            out.bytes[encoded_len + 1] = self.logical_capture_format;
            out.bytes[encoded_len + 3] = self.row_heap_format;
            out.len += 4;
        } else if (self.logical_capture_format != 0) {
            std.mem.writeInt(u32, out.bytes[4..8], logical_capture_catalog_version, .little);
            out.bytes[encoded_len] = self.transaction_effect_format;
            out.bytes[encoded_len + 1] = self.logical_capture_format;
            out.len += 2;
        } else if (self.transaction_effect_format != 0) {
            std.mem.writeInt(u32, out.bytes[4..8], 5, .little);
            out.bytes[encoded_len] = self.transaction_effect_format;
            out.len += 1;
        }
        if (self.sql_persistence) |descriptor| {
            const encoded = try persistence_codec.encodeFixed(descriptor);
            if (self.transaction_effect_format == 0 and self.row_heap_format == 0 and self.logical_capture_format == 0) std.mem.writeInt(u32, out.bytes[4..8], 4, .little);
            @memcpy(out.bytes[out.len..][0..encoded.len], encoded.slice());
            out.len += encoded.len;
        }
        return out;
    }

    pub fn decode(data: []const u8) !Catalog {
        return decodeWithLogicalCaptureMaximum(data, maximum_logical_capture_format);
    }

    pub fn decodeWithLogicalCaptureMaximum(data: []const u8, supported: u8) !Catalog {
        if (data.len < 48 or !std.mem.eql(u8, data[0..4], magic)) return error.InvalidTableCatalog;
        const version = std.mem.readInt(u32, data[4..8], .little);
        if (version != format_version and version != 2 and version != 4 and version != 5 and version != logical_capture_catalog_version and version != row_heap_catalog_version) return error.UnsupportedTableCatalogVersion;
        if ((version == 2 and data.len != 48) or (version == format_version and data.len != encoded_len) or (version == 4 and data.len <= encoded_len) or (version == 5 and data.len < encoded_len + 1) or (version == logical_capture_catalog_version and data.len < encoded_len + 2) or (version == row_heap_catalog_version and data.len < encoded_len + 4)) return error.InvalidTableCatalog;
        const row_count = std.mem.readInt(u64, data[24..32], .little);
        if (data[8] > 1 or data[9] > @backingInt(schema_mod.StorageMode.relational) or
            data[10] > @backingInt(IndexState.failed) or data[11] > 1 or row_count > 1)
            return error.InvalidTableCatalog;
        var catalog: Catalog = .{
            .mode_initialized = data[8] == 1,
            .storage_mode = @fromBackingInt(data[9]),
            .index_state = @fromBackingInt(data[10]),
            .reconciled = data[11] == 1,
            .active_schema_version = std.mem.readInt(u32, data[12..16], .little),
            .schema_format_version = std.mem.readInt(u32, data[16..20], .little),
            .row_format_version = std.mem.readInt(u32, data[20..24], .little),
            .row_count = row_count,
            .generation = std.mem.readInt(u64, data[32..40], .little),
            .transaction_admission_bytes = std.mem.readInt(u64, data[40..48], .little),
            .restore_policy_required = version != 2 and data[50] == 1,
            .row_policy_phase = if (version == 2) .disabled else std.enums.fromInt(RowPolicyPhase, data[48]) orelse return error.InvalidTableCatalog,
            .row_policy_generation = if (version == 2) 0 else std.mem.readInt(u64, data[56..64], .little),
            .row_policy_catalog_epoch = if (version == 2) 0 else std.mem.readInt(u64, data[64..72], .little),
        };
        if (version == 5 or version == logical_capture_catalog_version or version == row_heap_catalog_version) {
            catalog.transaction_effect_format = data[encoded_len];
            if ((version == 5 and catalog.transaction_effect_format == 0) or catalog.transaction_effect_format > maximum_transaction_effect_format) return error.UnsupportedTableCatalogVersion;
        }
        if (version == logical_capture_catalog_version or version == row_heap_catalog_version) {
            catalog.logical_capture_format = data[encoded_len + 1];
            if ((version == logical_capture_catalog_version and catalog.logical_capture_format == 0) or
                catalog.logical_capture_format > @min(supported, maximum_logical_capture_format)) return error.UnsupportedTableCatalogVersion;
        }
        if (version == row_heap_catalog_version) {
            if (data[encoded_len + 2] != 0) return error.UnsupportedTableCatalogVersion;
            catalog.row_heap_format = data[encoded_len + 3];
            if (catalog.row_heap_format == 0 or catalog.row_heap_format > maximum_row_heap_format) return error.UnsupportedTableCatalogVersion;
        }
        const extension: usize = switch (version) {
            5 => 1,
            logical_capture_catalog_version => 2,
            row_heap_catalog_version => 4,
            else => 0,
        };
        if (version == 4 or (extension != 0 and data.len > encoded_len + extension)) {
            var pos: usize = encoded_len + extension;
            catalog.sql_persistence = persistence_codec.read(data, &pos) catch return error.InvalidTableCatalog;
            if (pos != data.len) return error.InvalidTableCatalog;
        }
        // A disabled catalog retains the last generation as a revocation
        // high-water mark. Resetting it would allow an old signed view to be
        // replayed after a later re-enable at the same generation.
        if ((catalog.row_policy_generation == 0) != (catalog.row_policy_catalog_epoch == 0) or
            (catalog.restore_policy_required and catalog.row_policy_phase != .preparing) or
            (!catalog.restore_policy_required and catalog.row_policy_phase != .disabled and catalog.row_policy_generation == 0)) return error.InvalidTableCatalog;
        // Zero is the initial, durable relational schema epoch, not absence.
        // Generation/catalog epoch above still fence installed policy state.
        const document_policy = catalog.row_policy_phase != .disabled and catalog.storage_mode == .document;
        if (version >= format_version and data[49] != @intFromBool(document_policy)) return error.InvalidTableCatalog;
        if (version >= format_version and data[50] > 1) return error.InvalidTableCatalog;
        if (version >= format_version) for (data[51..56]) |reserved| {
            if (reserved != 0) return error.InvalidTableCatalog;
        };
        if (catalog.transaction_admission_bytes == 0) return error.InvalidTableCatalog;
        // The preceding deployed schema format remains readable. Merely
        // opening an owner must not rewrite it or make all document tables
        // unavailable when precise SQL descriptors are introduced.
        if ((catalog.schema_format_version < 15 or catalog.schema_format_version > schema_mod.storage_format_version) or
            catalog.row_format_version != row_codec.ordinal_version)
            return error.UnsupportedTableCapabilityVersion;
        return catalog;
    }

    /// Bind the transactional catalog to the runtime schema loaded from the
    /// same store snapshot. A mismatch is corruption (or an unsupported writer),
    /// never a state that request paths should attempt to repair implicitly.
    pub fn validateForSchema(self: Catalog, table_schema: ?schema_mod.TableSchema) !void {
        if (table_schema) |schema| {
            if (!self.mode_initialized or self.storage_mode != schema.storage_mode or
                self.active_schema_version != schema.version)
                return error.TableCatalogSchemaMismatch;
            if (self.schema_format_version < schema_mod.requiredReaderVersion(schema)) return error.UnsupportedTableCapabilityVersion;
            return;
        }
        if (self.storage_mode != .document or self.active_schema_version != 0)
            return error.TableCatalogSchemaMismatch;
    }
};

/// Raise an existing image's decoder requirement in the caller's atomic
/// transaction. This does not attest fleet readiness or grant any row effect.
pub fn stageReaderFormat(txn: anytype, required: u8) !Catalog {
    if (required == 0 or required > maximum_transaction_effect_format) return error.UnsupportedTransactionEffectFormat;
    var current = try Catalog.decode(try txn.get(key));
    if (current.transaction_effect_format >= required) return current;
    current.transaction_effect_format = required;
    const encoded = try current.encodeDurable();
    try txn.put(key, encoded.slice());
    return current;
}

/// The caller stages this with the capture guard. Compatibility can never
/// be lowered by canceling a publication or clearing owner state.
pub fn stageLogicalCaptureFormat(txn: anytype, required: u8) !Catalog {
    if (required == 0 or required > maximum_logical_capture_format) return error.UnsupportedLogicalCaptureFormat;
    var current = try Catalog.decode(try txn.get(key));
    if (current.logical_capture_format >= required) return current;
    current.logical_capture_format = required;
    const encoded = try current.encodeDurable();
    try txn.put(key, encoded.slice());
    return current;
}

pub fn load(alloc: std.mem.Allocator, store: anytype) !?Catalog {
    const raw = store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    defer alloc.free(raw);
    return try Catalog.decode(raw);
}

test "relational index system SQL catalog fences typed expression capability without precise columns" {
    const table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_typed_expressions = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer }} };
    var catalog: Catalog = .{ .schema_format_version = 17, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    catalog.schema_format_version = schema_mod.storage_format_version;
    try catalog.validateForSchema(table);
}

test "relational index system catalog fences exact NUMERIC programs with integral results" {
    const table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_exact_numeric_expressions = true };
    var catalog: Catalog = .{ .schema_format_version = 20, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    catalog.schema_format_version = schema_mod.storage_format_version;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system SQL durable text catalog fences expression readers" {
    var table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_text_expressions = true };
    var catalog: Catalog = .{ .schema_format_version = 26, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    table.requires_text_expressions = false;
    try catalog.validateForSchema(table);
    table.requires_text_expressions = true;
    catalog.schema_format_version = 27;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system JSON expression capability fences catalog readers independently of storage" {
    var table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_json_expressions = true };
    var catalog: Catalog = .{ .schema_format_version = 29, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    table.requires_json_expressions = false;
    try catalog.validateForSchema(table);
    table.requires_json_expressions = true;
    catalog.schema_format_version = 30;
    try catalog.validateForSchema(table);
    const loaded = try Catalog.decode(&catalog.encode());
    try loaded.validateForSchema(table);
}

test "relational index system JSONB display capability fences catalog readers" {
    var table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_jsonb_display = true };
    var catalog: Catalog = .{ .schema_format_version = 28, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    table.requires_jsonb_display = false;
    try catalog.validateForSchema(table);
    table.requires_jsonb_display = true;
    catalog.schema_format_version = 29;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system SQL durable numeric functions fence catalog readers" {
    var table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_numeric_functions = true };
    var catalog: Catalog = .{ .schema_format_version = 27, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    table.requires_numeric_functions = false;
    try catalog.validateForSchema(table);
    table.requires_numeric_functions = true;
    catalog.schema_format_version = 28;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system SQL immutable index catalog fences constant predicate readers" {
    var table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_constant_index_predicates = true };
    var catalog: Catalog = .{ .schema_format_version = 25, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    table.requires_constant_index_predicates = false;
    try catalog.validateForSchema(table);
    table.requires_constant_index_predicates = true;
    catalog.schema_format_version = schema_mod.storage_format_version;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system catalog fences array programs independently of physical columns" {
    var table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_array_expressions = true };
    var catalog: Catalog = .{ .schema_format_version = 23, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    table.requires_array_expressions = false;
    try catalog.validateForSchema(table);
    table.requires_array_expressions = true;
    catalog.schema_format_version = 24;
    try catalog.validateForSchema(table);
    table.requires_array_constructors = true;
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    catalog.schema_format_version = schema_mod.storage_format_version;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system catalog fences NUMERIC modifiers even on integer expression outputs" {
    const table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_numeric_modifiers = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer }} };
    var catalog: Catalog = .{ .schema_format_version = 22, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    catalog.schema_format_version = schema_mod.storage_format_version;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system catalog fences exact NUMERIC validation separately from its physical codec" {
    var table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_exact_numeric_validation = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric }} };
    var catalog: Catalog = .{ .schema_format_version = 21, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    table.requires_exact_numeric_validation = false;
    try catalog.validateForSchema(table);
    table.requires_exact_numeric_validation = true;
    catalog.schema_format_version = schema_mod.storage_format_version;
    try catalog.validateForSchema(table);
    const restored = try Catalog.decode(&catalog.encode());
    try restored.validateForSchema(table);
}

test "relational index system SQL catalog fences membership even without numeric types" {
    const table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_predicate_expressions = true, .relational_columns = &.{.{ .name = "label", .path = "label", .column_type = .string }} };
    var catalog: Catalog = .{ .schema_format_version = 18, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
    catalog.schema_format_version = schema_mod.storage_format_version;
    try catalog.validateForSchema(table);
}

test "relational index system SQL catalog admits deployed schemas but fences precise type capabilities" {
    const old: Catalog = .{ .schema_format_version = 15, .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    const raw = old.encode();
    const decoded = try Catalog.decode(&raw);
    const plain: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer }} };
    try decoded.validateForSchema(plain);
    var typed = plain;
    typed.relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer, .sql_element_type = .int32 }};
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, decoded.validateForSchema(typed));
    var current = old;
    current.schema_format_version = schema_mod.storage_format_version;
    const current_raw = current.encode();
    try (try Catalog.decode(&current_raw)).validateForSchema(typed);
    var unsupported = raw;
    std.mem.writeInt(u32, unsupported[16..20], 14, .little);
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, Catalog.decode(&unsupported));
}

test "relational index system SQL array catalog capabilities cannot be downgraded" {
    const array: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .int64 }} };
    var catalog: Catalog = .{ .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
    try catalog.validateForSchema(array);
    catalog.schema_format_version = 16;
    const bytes = catalog.encode();
    const deployed = try Catalog.decode(&bytes);
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, deployed.validateForSchema(array));
    var scalar = array;
    scalar.relational_columns = &.{.{ .name = "a", .path = "a", .column_type = .integer, .sql_element_type = .int64 }};
    try deployed.validateForSchema(scalar);
}

test "table catalog has a stable canonical representation" {
    for ([_]schema_mod.RelationalColumnType{ .numeric, .sql_array }) |kind| {
        const table: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = kind, .sql_element_type = .numeric }} };
        var catalog: Catalog = .{ .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 1 };
        try catalog.validateForSchema(table);
        for (16..20) |version| {
            catalog.schema_format_version = @intCast(version);
            try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(table));
        }
    }
    const expected = Catalog{
        .mode_initialized = true,
        .storage_mode = .relational,
        .active_schema_version = 19,
        .row_count = 1,
        .generation = 8,
        .index_state = .building,
        .reconciled = true,
    };
    const encoded = expected.encode();
    try std.testing.expectEqual(expected, try Catalog.decode(&encoded));

    var corrupt = encoded;
    corrupt[8] = 2;
    try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(&corrupt));
    corrupt = encoded;
    corrupt[4] = 99;
    try std.testing.expectError(error.UnsupportedTableCatalogVersion, Catalog.decode(&corrupt));
    corrupt = encoded;
    std.mem.writeInt(u64, corrupt[24..32], 2, .little);
    try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(&corrupt));
    corrupt = encoded;
    std.mem.writeInt(u32, corrupt[16..20], schema_mod.storage_format_version + 1, .little);
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, Catalog.decode(&corrupt));
    corrupt = encoded;
    std.mem.writeInt(u32, corrupt[20..24], row_codec.ordinal_version + 1, .little);
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, Catalog.decode(&corrupt));
    corrupt = encoded;
    corrupt[48] = 3;
    try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(&corrupt));
    corrupt = encoded;
    corrupt[48] = @backingInt(RowPolicyPhase.active);
    try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(&corrupt));

    const preparing: Catalog = .{ .mode_initialized = true, .storage_mode = .relational, .active_schema_version = 3, .row_policy_phase = .preparing, .row_policy_generation = 11, .row_policy_catalog_epoch = 19 };
    const preparing_bytes = preparing.encode();
    try std.testing.expectEqual(preparing, try Catalog.decode(&preparing_bytes));
    var initial = preparing;
    initial.active_schema_version = 0;
    for ([_]RowPolicyPhase{ .preparing, .active }) |phase| {
        initial.row_policy_phase = phase;
        const initial_bytes = initial.encode();
        try std.testing.expectEqual(initial, try Catalog.decode(&initial_bytes));
    }
    initial.storage_mode = .document;
    var document = initial.encode();
    try std.testing.expectEqual(initial, try Catalog.decode(&document));
    document[49] = 0;
    try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(&document));
    var revoked = preparing;
    revoked.row_policy_phase = .disabled;
    revoked.row_policy_generation += 1;
    const revoked_bytes = revoked.encode();
    try std.testing.expectEqual(revoked, try Catalog.decode(&revoked_bytes));
    var old: [48]u8 = undefined;
    @memcpy(&old, encoded[0..48]);
    std.mem.writeInt(u32, old[4..8], 2, .little);
    try std.testing.expectEqual(RowPolicyPhase.disabled, (try Catalog.decode(&old)).row_policy_phase);
}

test "table catalog is bound to its active runtime schema" {
    const runtime_schema: schema_mod.TableSchema = .{
        .version = 19,
        .storage_mode = .relational,
    };
    const catalog: Catalog = .{
        .mode_initialized = true,
        .storage_mode = .relational,
        .active_schema_version = 19,
    };
    try catalog.validateForSchema(runtime_schema);

    var mismatched = catalog;
    mismatched.active_schema_version += 1;
    try std.testing.expectError(error.TableCatalogSchemaMismatch, mismatched.validateForSchema(runtime_schema));
    mismatched = catalog;
    mismatched.storage_mode = .document;
    try std.testing.expectError(error.TableCatalogSchemaMismatch, mismatched.validateForSchema(runtime_schema));

    try (Catalog{}).validateForSchema(null);
    mismatched = .{ .mode_initialized = true, .storage_mode = .relational };
    try std.testing.expectError(error.TableCatalogSchemaMismatch, mismatched.validateForSchema(null));
}

test "SQL relation persistence physical catalog keeps permanent bytes and fences exact native epochs" {
    const permanent: Catalog = .{};
    const original = permanent.encode();
    const durable = try permanent.encodeDurable();
    try std.testing.expectEqualSlices(u8, &original, durable.slice());
    const descriptor: persistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = std.math.maxInt(u64), .owner_store_id = 17, .generation_instance = @splat(7), .data_generation = 3 };
    const owned: Catalog = .{ .sql_persistence = descriptor };
    const encoded = try owned.encodeDurable();
    const restored = try Catalog.decode(encoded.slice());
    try std.testing.expectEqualDeep(owned, restored);
    for (encoded_len..encoded.len) |length| try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(encoded.bytes[0..length]));
    var extra = encoded;
    extra.len += 1;
    try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(extra.slice()));
    var changed = restored;
    changed.sql_persistence.?.generation_instance[0] ^= 1;
    try std.testing.expect(!std.meta.eql(restored.sql_persistence, changed.sql_persistence));
}

test "graph intent reader fence is sticky and ordinary physical catalog bytes remain unchanged" {
    const ordinary: Catalog = .{};
    const before = try ordinary.encodeDurable();
    try std.testing.expectEqualSlices(u8, &ordinary.encode(), before.slice());
    var graph = ordinary;
    graph.transaction_effect_format = 1;
    const encoded = try graph.encodeDurable();
    try std.testing.expectEqual(@as(u32, 5), std.mem.readInt(u32, encoded.bytes[4..8], .little));
    var restored = try Catalog.decode(encoded.slice());
    try std.testing.expectEqual(@as(u8, 1), restored.transaction_effect_format);
    restored.generation += 1;
    const next = try restored.encodeDurable();
    try std.testing.expectEqual(@as(u8, 1), (try Catalog.decode(next.slice())).transaction_effect_format);
    var future = next;
    future.bytes[encoded_len] = maximum_transaction_effect_format + 1;
    try std.testing.expectError(error.UnsupportedTableCatalogVersion, Catalog.decode(future.slice()));
    var truncated = encoded;
    truncated.len = encoded_len;
    try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(truncated.slice()));
}

test "logical publication catalog floor preserves transaction and row heap profiles" {
    for ([_]u8{ 0, 1 }) |heap| {
        for ([_]u8{ 1, 2 }) |format| {
            const catalog: Catalog = .{ .transaction_effect_format = 3, .row_heap_format = heap, .logical_capture_format = format };
            const encoded = try catalog.encodeDurable();
            try std.testing.expectEqualDeep(catalog, try Catalog.decode(encoded.slice()));
            try std.testing.expectError(error.UnsupportedTableCatalogVersion, Catalog.decodeWithLogicalCaptureMaximum(encoded.slice(), format - 1));
            try std.testing.expectError(error.InvalidTableCatalog, Catalog.decode(encoded.slice()[0 .. encoded.len - 1]));
        }
    }
}
