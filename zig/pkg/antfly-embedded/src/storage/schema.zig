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

//! Schema management: TableSchema, DocumentSchema, field type validation.
//!
//! Matches Go antfly's lib/schema/ types:
//!   - AntflyType: text, keyword, numeric, embedding, link, boolean, datetime, geopoint, etc.
//!   - FieldMapping: type + index/store/doc_values/sortable/analyzer settings
//!   - DynamicTemplate: glob-based pattern matching for field names
//!   - TableSchema: version, TTL config, default type, dynamic templates

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const named_types = @import("../system_catalog/named_types.zig");
const max_named_type_bytes = 16 * 1024 * 1024;
const backend_erased = @import("backend_erased.zig");
const backend_scan = @import("backend_scan.zig");
const docstore = @import("docstore.zig");
const DocStore = docstore.DocStore;
const lsm_backend = @import("lsm_backend.zig");
const mem_backend = @import("mem_backend.zig");
const platform_time = @import("antfly_platform").time;

fn cleanupTestDir(path: []const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
}

var temp_test_path_nonce: u64 = 0;

fn tempTestPath(alloc: Allocator, label: []const u8) ![:0]u8 {
    const nonce = @atomicRmw(u64, &temp_test_path_nonce, .Add, 1, .monotonic);
    const path = try std.fmt.allocPrint(alloc, "/tmp/antfly-{s}-{d}-{d}", .{
        label,
        platform_time.monotonicNs(),
        nonce,
    });
    defer alloc.free(path);
    return try alloc.dupeSentinel(u8, path, 0);
}

// ============================================================================
// Types
// ============================================================================

pub const AntflyType = enum(u8) {
    text = 0,
    keyword = 1,
    numeric = 2,
    embedding = 3,
    link = 4,
    boolean = 5,
    datetime = 6,
    geopoint = 7,
    geoshape = 8,
    blob = 9,
    html = 10,
    search_as_you_type = 11,
    substring = 12,
};

pub const MissingNullPolicy = enum(u8) {
    missing_rejected = 0,
    nulls_ordered = 1,
};

pub fn missingNullPolicyName(policy: MissingNullPolicy) []const u8 {
    return switch (policy) {
        .missing_rejected => "missing_rejected",
        .nulls_ordered => "nulls_ordered",
    };
}

pub fn parseMissingNullPolicy(value: []const u8) ?MissingNullPolicy {
    if (std.mem.eql(u8, value, "missing_rejected")) return .missing_rejected;
    if (std.mem.eql(u8, value, "nulls_ordered")) return .nulls_ordered;
    return null;
}

pub fn parseAntflyType(value: []const u8) ?AntflyType {
    if (std.mem.eql(u8, value, "text")) return .text;
    if (std.mem.eql(u8, value, "keyword")) return .keyword;
    if (std.mem.eql(u8, value, "numeric") or std.mem.eql(u8, value, "number") or std.mem.eql(u8, value, "integer")) return .numeric;
    if (std.mem.eql(u8, value, "embedding")) return .embedding;
    if (std.mem.eql(u8, value, "link")) return .link;
    if (std.mem.eql(u8, value, "boolean") or std.mem.eql(u8, value, "bool")) return .boolean;
    if (std.mem.eql(u8, value, "datetime") or std.mem.eql(u8, value, "date") or std.mem.eql(u8, value, "timestamp")) return .datetime;
    if (std.mem.eql(u8, value, "geopoint") or std.mem.eql(u8, value, "geo_point")) return .geopoint;
    if (std.mem.eql(u8, value, "geoshape") or std.mem.eql(u8, value, "geo_shape")) return .geoshape;
    if (std.mem.eql(u8, value, "blob")) return .blob;
    if (std.mem.eql(u8, value, "html")) return .html;
    if (std.mem.eql(u8, value, "search_as_you_type")) return .search_as_you_type;
    if (std.mem.eql(u8, value, "substring")) return .substring;
    return null;
}

pub const FieldMapping = struct {
    field_type: AntflyType = .text,
    do_index: bool = true,
    store: bool = true,
    doc_values: bool = false,
    sortable: bool = false,
    missing_null_policy: MissingNullPolicy = .missing_rejected,
    include_in_all: bool = false,
    analyzer: []const u8 = "standard",
};

pub const DynamicTemplate = struct {
    name: []const u8,
    match_pattern: ?[]const u8 = null,
    unmatch_pattern: ?[]const u8 = null,
    path_match: ?[]const u8 = null,
    path_unmatch: ?[]const u8 = null,
    match_mapping_type: ?[]const u8 = null,
    mapping: FieldMapping = .{},
};

/// An exact field declaration used for schema introspection and request
/// diagnostics, but not as an executable indexing template. Document-schema
/// shorthand already has its own physical full-text/inference lowering.
pub const DeclaredField = struct {
    field: []const u8,
    mapping: FieldMapping = .{},
};

/// An executable mapping from one concrete dotted document source path to one
/// concrete emitted field. Direct mappings have identical source and emitted
/// paths; multi-fields retain their parent source so indexing never confuses a
/// nested JSON property with a generated dotted subfield. Exact fields are kept
/// sorted by `field`, allowing exact-first binary lookup without mixing
/// schema-sized property lists into the ordered wildcard rule scan.
pub const ExactField = struct {
    source_field: []const u8,
    field: []const u8,
    mapping: FieldMapping = .{},
};

pub const FullTextField = struct {
    path: []const u8,
    emitted_name: []const u8,
    analyzer: []const u8,
    include_in_all: bool = false,
};

pub const FullTextDynamicVariant = struct {
    suffix: []const u8,
    analyzer: []const u8,
    include_in_all: bool = false,
};

pub const FullTextDynamicRule = struct {
    parent_path: []const u8,
    segment_pattern: ?[]const u8 = null,
    relative_path: []const u8 = "",
    variants: []const FullTextDynamicVariant = &.{},
};

pub const FullTextDocument = struct {
    /// Projection-only rules rebound from the immutable public validator.
    /// ASCH remains the potential-source contract and never serializes these.
    physical_exact_fields: ?[]const ExactField = null,
    name: []const u8,
    fields: []const FullTextField = &.{},
    dynamic_rules: []const FullTextDynamicRule = &.{},
    open_dynamic_paths: []const []const u8 = &.{},
    infer_type_dynamic_paths: []const []const u8 = &.{},
    /// Every dotted path declared under `properties`, whether or not the
    /// declaration emits a text field. An explicit declaration owns its path:
    /// the dynamic mapper must never treat a declared path as an undeclared
    /// field, even when the enclosing object opts into dynamic indexing.
    declared_paths: []const []const u8 = &.{},
    /// Subtrees declared with `x-antfly-index: false`. Nothing at or below
    /// these paths is indexed by any dynamic rule, open path, or type
    /// inference.
    unindexed_paths: []const []const u8 = &.{},
};

/// Whether `path` is `prefix` itself or a dotted descendant of it. An empty
/// prefix covers every path.
pub fn pathFallsUnderPrefix(prefix: []const u8, path: []const u8) bool {
    if (prefix.len == 0) return true;
    if (!std.mem.startsWith(u8, path, prefix)) return false;
    return path.len == prefix.len or path[prefix.len] == '.';
}

pub fn pathFallsUnderAnyPrefix(prefixes: []const []const u8, path: []const u8) bool {
    for (prefixes) |prefix| {
        if (pathFallsUnderPrefix(prefix, path)) return true;
    }
    return false;
}

pub fn containsPath(paths: []const []const u8, path: []const u8) bool {
    for (paths) |candidate| {
        if (std.mem.eql(u8, candidate, path)) return true;
    }
    return false;
}

/// Storage profile for a table. Relational mode stores a self-describing packed
/// row as the authoritative document value instead of retaining a JSON blob.
pub const StorageMode = enum(u8) {
    document = 0,
    relational = 1,
};

/// Logical column type retained by the runtime schema. This remains separate
/// from AntflyType so signed integers do not collapse into the f64-backed
/// numeric representation used by legacy document indexes.
pub const RelationalColumnType = enum(u8) {
    string = 0,
    blob = 1,
    boolean = 2,
    datetime = 3,
    integer = 4,
    number = 5,
    geopoint = 6,
    geoshape = 7,
    json = 8,
    /// Canonical little-endian IEEE-754 f32 payload. The vector length is
    /// derived from the payload and index contracts validate their dimensions.
    dense_vector = 9,
    /// Schema-bound flat SQL array; sql_element_type is mandatory. This is
    /// neither a JSON list nor an embedding vector.
    sql_array = 10,
    /// Exact canonical PostgreSQL NUMERIC payload, not the legacy f64 number
    /// cell or the heterogeneous typed-doc-value numeric_val union.
    numeric = 11,
    numrange = 12,
    daterange = 13,
    tsrange = 14,
    tstzrange = 15,
    /// Four-byte immutable symbol ID; definition belongs to the schema epoch.
    enumeration = 16,
};

pub const RelationalJsonKind = enum(u8) {
    none = 0,
    any = 1,
    object = 2,
    array = 3,
};

pub const RelationalColumn = struct {
    name: []const u8,
    path: []const u8,
    column_type: RelationalColumnType,
    required: bool = false,
    allows_null: bool = false,
    is_json: bool = false,
    json_kind: RelationalJsonKind = .none,
    /// Exact SQL builtin identity, independent of the coarse physical cell.
    /// Null means no SQL declaration; never infer a width from stored values.
    sql_element_type: ?@import("../common/sql_builtin_type.zig").Type = null,
    numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null,
    named_type_id: ?u64 = null,
};

pub const IndexSortField = struct {
    field: []const u8,
    desc: bool = false,
};

pub const TableSchema = struct {
    /// Decoder provenance only; never part of schema semantics or serialized bytes.
    decoded_format_version: u32 = storage_format_version,
    version: u32 = 0,
    default_type: []const u8 = "_default",
    ttl_duration_ns: u64 = 0,
    ttl_field: []const u8 = "_timestamp",
    enforce_types: bool = false,
    storage_mode: StorageMode = .document,
    external_base_source: ?@import("../serverless/external_source/schema_binding.zig").OwnedExternalTableBinding = null,
    /// Immutable provenance of the validation contract, persisted per epoch.
    /// Runtime-only embedders have no public constraints to restore. A schema
    /// derived from the public API must never silently lose those constraints.
    requires_public_schema: bool = false,
    /// Typed numeric/cast/conditional semantics require capability 18 even if
    /// the table's physical columns use only older coarse scalar layouts.
    requires_typed_expressions: bool = false,
    /// Membership/remainder programs require reader capability 19.
    requires_predicate_expressions: bool = false,
    /// Exact NUMERIC programs may produce nonnumeric results. Readers must
    /// still support their logical value domain even without NUMERIC columns.
    requires_exact_numeric_expressions: bool = false,
    /// Public scalar NUMERIC validation is distinct from the older binary
    /// codec and VM capabilities: exact schema bounds/enum/domain admission.
    requires_exact_numeric_validation: bool = false,
    /// Modifier enforcement can also occur inside integer-valued expressions.
    requires_numeric_modifiers: bool = false,
    /// Array-valued inputs may appear in scalar/boolean programs. Their VM
    /// semantics require capability 24 independently of physical row columns.
    requires_array_expressions: bool = false,
    /// Constructor bytecode is newer than array comparisons and identity casts.
    /// Fence readers even when its array result is consumed by a scalar CHECK.
    requires_array_constructors: bool = false,
    /// Constant partial-index membership is a new public/native predicate
    /// variant. Readers must understand it even without typed expressions.
    requires_constant_index_predicates: bool = false,
    /// Bounded literal text functions in durable scalar programs.
    requires_text_expressions: bool = false,
    /// Typed numeric functions, independently of physical numeric columns.
    requires_numeric_functions: bool = false,
    /// Physical JSON keeps PostgreSQL numeric display scale independently of
    /// semantic content hashing. Readers must understand both representations.
    requires_jsonb_display: bool = false,
    /// Typed JSON literals/operands in durable programs require capability 30,
    /// independently of the display-preserving physical JSON storage policy.
    requires_json_expressions: bool = false,
    /// JSONB array elements preserve display scale independently of logical hashes.
    requires_jsonb_array_display: bool = false,
    /// Deferred PRIMARY KEY uniqueness and declared CHECK validity require
    /// the shared constraint-timing/validation reader contract.
    requires_deferred_constraints: bool = false,
    /// UUID generation is admitted only in owned default preparation.
    requires_uuid_defaults: bool = false,
    /// Owned transaction-clock defaults must never execute during restoration.
    requires_clock_defaults: bool = false,
    /// Typed range literals in durable programs also fence scalar-only layouts.
    requires_range_expressions: bool = false,
    /// Interval claims and their transaction gap fences require native readers.
    requires_temporal_keys: bool = false,
    /// Immutable owned-sequence references and preparation-only allocation.
    requires_sequence_defaults: bool = false,
    /// Document producers need public-schema authority and absent SQL NULLs.
    requires_document_expressions: bool = false,
    requires_enum_expressions: bool = false,
    requires_string_lengths: bool = false,
    exact_fields: []const ExactField = &.{},
    dynamic_templates: []const DynamicTemplate = &.{},
    declared_fields: []const DeclaredField = &.{},
    full_text_documents: []const FullTextDocument = &.{},
    relational_columns: []const RelationalColumn = &.{},
    /// Deduplicated immutable definitions sorted by local catalog ID.
    named_types: []const named_types.Record = &.{},
    index_sort: []const IndexSortField = &.{},
};

// ============================================================================
// Schema storage key
// ============================================================================

pub const schema_key = "\x00\x00__metadata__:schema";
const schema_version_prefix = "\x00\x00__metadata__:schema_v";
/// Owner-local validation records share a lexical prefix with layouts, but
/// are a separate durable family and never historical row decoders.
pub const schema_validation_job_prefix = "\x00\x00__metadata__:schema_validation_job:";

// ============================================================================
// Serialization
// ============================================================================

/// Current durable runtime-schema format. Catalog compatibility checks use the
/// same exported constant so a writer can never silently drift from the format
/// it advertises in transactional table metadata.
pub const storage_format_version: u32 = @import("../common/schema_readers.zig").current_encoding_version;

/// A reader's two independent ceilings. Zero/zero is an unknown legacy
/// observation, never evidence that a schema may be installed or restored.
/// This describes implementation support, not a schema identity or owner ACK.
pub const ReaderCapabilities = @import("../common/schema_readers.zig").ReaderCapabilities;

/// A monotonic cluster floor over all admitted schema identities, including
/// historical layouts. Zero/zero means inactive, not a schema requirement.
pub const ReaderFloor = @import("../common/schema_readers.zig").ReaderFloor;

/// Requirements attached to one immutable schema identity. Semantic feature
/// support and physical frame decoding are separate admission decisions.
pub const ReaderRequirements = @import("../common/schema_readers.zig").ReaderRequirements;

pub fn readerRequirementsForSchema(schema: TableSchema) ReaderRequirements {
    return .{ .semantic_version = requiredReaderVersion(schema), .encoding_version = schema.decoded_format_version };
}

test "relational index system schema reader floor joins independent dimensions without regression" {
    const inactive: ReaderFloor = .{};
    try std.testing.expect(inactive.valid());
    try std.testing.expect(!inactive.active());
    try std.testing.expect(inactive.admits(.{}, 0));
    const first = try inactive.include(.{ .semantic_version = 30, .encoding_version = 17 });
    const joined = try first.include(.{ .semantic_version = 13, .encoding_version = 31 });
    try std.testing.expectEqualDeep(@as(ReaderFloor, .{ .semantic_version = 30, .encoding_version = 31 }), joined);
    try std.testing.expectEqualDeep(joined, try joined.include(.{ .semantic_version = 13, .encoding_version = 11 }));
    try std.testing.expect(joined.covers(.{ .semantic_version = 30, .encoding_version = 31 }));
    try std.testing.expect(!joined.covers(.{ .semantic_version = 31, .encoding_version = 31 }));
    try std.testing.expect(!joined.admits(.{}, 7));
    try std.testing.expect(!joined.admits(ReaderCapabilities.current, 0));
    try std.testing.expect(joined.admits(ReaderCapabilities.current, 7));
    try std.testing.expect(!joined.admits(.{ .semantic_ceiling = 29, .encoding_ceiling = 31 }, 7));
    try std.testing.expect(!joined.admits(.{ .semantic_ceiling = 31, .encoding_ceiling = 30 }, 7));
    for ([_]ReaderRequirements{
        .{ .semantic_version = 0, .encoding_version = 0 },
        .{ .semantic_version = 30, .encoding_version = 0 },
        .{ .semantic_version = 0, .encoding_version = 31 },
        .{ .semantic_version = 10, .encoding_version = 31 },
        .{ .semantic_version = @import("../common/schema_readers.zig").current_semantic_version + 1, .encoding_version = 31 },
        .{ .semantic_version = 30, .encoding_version = @import("../common/schema_readers.zig").current_encoding_version + 1 },
    }) |bad| {
        try std.testing.expectError(error.InvalidSchemaReaderRequirements, joined.include(bad));
        try std.testing.expect(!joined.covers(bad));
    }
    const corrupt: ReaderFloor = .{ .semantic_version = 30 };
    try std.testing.expect(!corrupt.valid());
    try std.testing.expect(!corrupt.admits(ReaderCapabilities.current, 7));
}

test "relational index system schema reader capabilities distinguish semantics frames and unknown reporters" {
    const current = ReaderCapabilities.current;
    try std.testing.expect(current.validForReporter(42));
    try std.testing.expect(!current.validForReporter(0));
    const unknown: ReaderCapabilities = .{};
    try std.testing.expect(unknown.validForReporter(0));
    try std.testing.expect(!unknown.known());
    const requirement: ReaderRequirements = .{ .semantic_version = 30, .encoding_version = 31 };
    try std.testing.expect(current.supports(requirement));
    try std.testing.expect(!unknown.supports(requirement));
    const profiles = [_]ReaderCapabilities{
        .{ .semantic_ceiling = 29, .encoding_ceiling = 31 },
        .{ .semantic_ceiling = 31, .encoding_ceiling = 30 },
    };
    for (profiles) |profile| {
        try std.testing.expect(profile.validForReporter(42));
        try std.testing.expect(!profile.supports(requirement));
    }
    const invalid = [_]ReaderCapabilities{
        .{ .semantic_ceiling = 31 },
        .{ .encoding_ceiling = 31 },
        .{ .semantic_ceiling = 10, .encoding_ceiling = 31 },
        .{ .semantic_ceiling = 31, .encoding_ceiling = 10 },
        .{ .semantic_ceiling = @import("../common/schema_readers.zig").current_semantic_version + 1, .encoding_ceiling = 31 },
        .{ .semantic_ceiling = 31, .encoding_ceiling = @import("../common/schema_readers.zig").current_encoding_version + 1 },
    };
    for (invalid) |profile| {
        try std.testing.expect(profile.known());
        try std.testing.expect(!profile.validForReporter(42));
        try std.testing.expect(!profile.supports(requirement));
    }
    try std.testing.expect(!current.supports(.{ .semantic_version = 0, .encoding_version = 31 }));
    try std.testing.expect(!current.supports(.{ .semantic_version = 30, .encoding_version = 0 }));
}

/// Minimum schema capability needed to preserve this layout's semantics.
/// This is not a row/schema authentication token or a promise that a reader
/// can decode an arbitrary physical frame: transported ASCH bytes must also
/// satisfy their declared encoding version. Callers must validate the schema
/// before treating its requirements as authority.
pub fn requiredReaderVersion(schema: TableSchema) u32 {
    var version: u32 = 11;
    if (schema.declared_fields.len != 0 or schema.exact_fields.len != 0) version = 12;
    if (schema.storage_mode != .document or schema.requires_public_schema or schema.relational_columns.len != 0) version = 13;
    for (schema.full_text_documents) |document| {
        if (document.declared_paths.len != 0 or document.unindexed_paths.len != 0) version = @max(version, 14);
    }
    if (schema.external_base_source != null) version = @max(version, 15);
    inline for (.{
        .{ "requires_typed_expressions", 18 },
        .{ "requires_predicate_expressions", 19 },
        .{ "requires_exact_numeric_expressions", 21 },
        .{ "requires_exact_numeric_validation", 22 },
        .{ "requires_numeric_modifiers", 23 },
        .{ "requires_array_expressions", 24 },
        .{ "requires_array_constructors", 25 },
        .{ "requires_constant_index_predicates", 26 },
        .{ "requires_text_expressions", 27 },
        .{ "requires_numeric_functions", 28 },
        .{ "requires_jsonb_display", 29 },
        .{ "requires_json_expressions", 30 },
        .{ "requires_jsonb_array_display", 31 },
        .{ "requires_deferred_constraints", 32 },
        .{ "requires_uuid_defaults", 33 },
        .{ "requires_clock_defaults", 34 },
        .{ "requires_range_expressions", 35 },
        .{ "requires_temporal_keys", 36 },
        .{ "requires_sequence_defaults", 37 },
        .{ "requires_document_expressions", 38 },
        .{ "requires_enum_expressions", 40 },
        .{ "requires_string_lengths", 42 },
    }) |requirement| {
        if (@field(schema, requirement[0])) version = @max(version, requirement[1]);
    }
    for (schema.relational_columns) |column| {
        if (@import("../sql/range/value.zig").kindFromType(column.column_type) != null) version = @max(version, 35);
        if (column.sql_element_type != null) version = @max(version, 16);
        if (column.column_type == .sql_array) version = @max(version, 17);
        if (column.column_type == .numeric or column.sql_element_type == .numeric) version = @max(version, 20);
        if (column.numeric_modifier != null) version = @max(version, 23);
        if (column.named_type_id != null or column.column_type == .enumeration) version = @max(version, 39);
        if (column.column_type == .sql_array and column.sql_element_type == .jsonb) version = @max(version, 31);
    }
    if (schema.named_types.len != 0) version = @max(version, 39);
    for (schema.named_types) |record| if (record.definition == .domain) {
        version = @max(version, 41);
        break;
    };
    return version;
}

test "relational index system schema reader requirements cover every durable expression gate" {
    const a = std.testing.allocator;
    // Independent expected floors: adding another requires_* field must extend
    // this contract, not silently default to a predecessor reader profile.
    const cases = .{
        .{ "requires_public_schema", 13 },
        .{ "requires_typed_expressions", 18 },
        .{ "requires_predicate_expressions", 19 },
        .{ "requires_exact_numeric_expressions", 21 },
        .{ "requires_exact_numeric_validation", 22 },
        .{ "requires_numeric_modifiers", 23 },
        .{ "requires_array_expressions", 24 },
        .{ "requires_array_constructors", 25 },
        .{ "requires_constant_index_predicates", 26 },
        .{ "requires_text_expressions", 27 },
        .{ "requires_numeric_functions", 28 },
        .{ "requires_jsonb_display", 29 },
        .{ "requires_json_expressions", 30 },
        .{ "requires_jsonb_array_display", 31 },
        .{ "requires_deferred_constraints", 32 },
        .{ "requires_uuid_defaults", 33 },
        .{ "requires_clock_defaults", 34 },
        .{ "requires_range_expressions", 35 },
        .{ "requires_temporal_keys", 36 },
        .{ "requires_sequence_defaults", 37 },
        .{ "requires_document_expressions", 38 },
        .{ "requires_enum_expressions", 40 },
        .{ "requires_string_lengths", 42 },
    };
    comptime {
        @setEvalBranchQuota(10_000);
        for (@typeInfo(TableSchema).@"struct".field_names) |name| {
            if (!std.mem.startsWith(u8, name, "requires_")) continue;
            var matches: usize = 0;
            for (cases) |expected| if (std.mem.eql(u8, name, expected[0])) {
                matches += 1;
            };
            if (matches != 1) @compileError("extend the independent schema reader capability contract for " ++ name);
        }
    }
    inline for (cases) |expected| {
        var schema: TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true };
        @field(schema, expected[0]) = true;
        if (comptime std.mem.eql(u8, expected[0], "requires_document_expressions")) schema.storage_mode = .document;
        if (comptime std.mem.eql(u8, expected[0], "requires_array_constructors")) schema.requires_array_expressions = true;
        if (comptime std.mem.eql(u8, expected[0], "requires_exact_numeric_validation")) schema.relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric }};
        try std.testing.expectEqual(@as(u32, expected[1]), requiredReaderVersion(schema));
        try std.testing.expectError(if (expected[1] == 13) error.InvalidSchema else error.UnsupportedVersion, serializeSchemaFormat(a, schema, expected[1] - 1));
        const bytes = try serializeSchemaFormat(a, schema, expected[1]);
        defer a.free(bytes);
        const restored = try deserializeSchema(a, bytes);
        defer freeSchema(a, restored);
        try std.testing.expectEqual(@as(u32, expected[1]), requiredReaderVersion(restored));
        try std.testing.expectEqual(@as(u32, expected[1]), restored.decoded_format_version);
    }
}

test "relational index system schema reader requirements keep text projection independent from row authority" {
    const a = std.testing.allocator;
    const relational: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_json_expressions = true, .requires_jsonb_display = true };
    try std.testing.expectEqual(@as(u32, 30), requiredReaderVersion(relational));
    const projected = try serializeTextProjectionSchema(a, relational);
    defer a.free(projected);
    const restored = try deserializeSchema(a, projected);
    defer freeSchema(a, restored);
    try std.testing.expectEqual(StorageMode.document, restored.storage_mode);
    try std.testing.expect(!restored.requires_public_schema);
    try std.testing.expect(!restored.requires_json_expressions);
    try std.testing.expect(!restored.requires_jsonb_display);
    try std.testing.expectEqual(@as(u32, 11), requiredReaderVersion(restored));
    const document: TableSchema = .{};
    const expected = try serializeTextProjectionSchema(a, document);
    defer a.free(expected);
    try std.testing.expectEqualSlices(u8, expected, projected);
}

test "relational index system schema reader requirements preserve precise column and frame identity" {
    const a = std.testing.allocator;
    const unknown: ReaderRequirements = .{ .semantic_version = 0, .encoding_version = 0 };
    try std.testing.expect(!unknown.canInterpret(storage_format_version));
    try std.testing.expect(!unknown.canDecodeFrame(storage_format_version, storage_format_version));
    const unknown_frame: ReaderRequirements = .{ .semantic_version = 13, .encoding_version = 0 };
    try std.testing.expect(unknown_frame.canInterpret(13));
    try std.testing.expect(!unknown_frame.canDecodeFrame(storage_format_version, storage_format_version));
    for ([_]struct { column: RelationalColumn, version: u32 }{
        .{ .column = .{ .name = "v", .path = "v", .column_type = .integer }, .version = 13 },
        .{ .column = .{ .name = "v", .path = "v", .column_type = .integer, .sql_element_type = .int16 }, .version = 16 },
        .{ .column = .{ .name = "v", .path = "v", .column_type = .sql_array, .sql_element_type = .text }, .version = 17 },
        .{ .column = .{ .name = "v", .path = "v", .column_type = .numeric, .sql_element_type = .numeric }, .version = 20 },
        .{ .column = .{ .name = "v", .path = "v", .column_type = .sql_array, .sql_element_type = .numeric }, .version = 20 },
        .{ .column = .{ .name = "v", .path = "v", .column_type = .numeric, .sql_element_type = .numeric, .numeric_modifier = .{ .precision = 4, .scale = -2 } }, .version = 23 },
        .{ .column = .{ .name = "v", .path = "v", .column_type = .sql_array, .sql_element_type = .jsonb }, .version = 31 },
    }) |expected| {
        const schema: TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_numeric_modifiers = expected.column.numeric_modifier != null, .relational_columns = &.{expected.column} };
        try std.testing.expectEqual(expected.version, requiredReaderVersion(schema));
        const bytes = try serializeSchemaFormat(a, schema, expected.version);
        defer a.free(bytes);
        const restored = try deserializeSchema(a, bytes);
        defer freeSchema(a, restored);
        try std.testing.expectEqual(expected.version, requiredReaderVersion(restored));
        // The same semantic layout can occupy a newer ASCH frame. A receiver
        // must check the frame decoder ceiling as well as semantic capability.
        const current_bytes = try serializeSchema(a, schema);
        defer a.free(current_bytes);
        const current = try deserializeSchema(a, current_bytes);
        defer freeSchema(a, current);
        try std.testing.expectEqual(expected.version, requiredReaderVersion(current));
        try std.testing.expectEqual(storage_format_version, current.decoded_format_version);
        const original_requirements = readerRequirementsForSchema(restored);
        try std.testing.expect(original_requirements.canDecodeFrame(expected.version, expected.version));
        try std.testing.expect(!original_requirements.canInterpret(expected.version - 1));
        const current_requirements = readerRequirementsForSchema(current);
        try std.testing.expect(current_requirements.canInterpret(expected.version));
        try std.testing.expect(current_requirements.canDecodeFrame(storage_format_version, expected.version));
        if (expected.version < storage_format_version) try std.testing.expect(!current_requirements.canDecodeFrame(expected.version, expected.version));
        try std.testing.expect(!current_requirements.canDecodeFrame(storage_format_version, expected.version - 1));
    }
}

test "relational index system deferred CHECK reader preserves the v31 and v32 schema frames" {
    const a = std.testing.allocator;
    var schema: TableSchema = .{
        .storage_mode = .relational,
        .requires_public_schema = true,
        .requires_deferred_constraints = true,
    };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, schema, 31));
    const bytes = try serializeSchemaFormat(a, schema, 32);
    defer a.free(bytes);
    const restored = try deserializeSchema(a, bytes);
    defer freeSchema(a, restored);
    try std.testing.expect(restored.requires_deferred_constraints);
    try std.testing.expectEqual(@as(u32, 32), restored.decoded_format_version);
    const requirements = readerRequirementsForSchema(restored);
    try std.testing.expect(!(ReaderCapabilities{ .semantic_ceiling = 31, .encoding_ceiling = 32 }).supports(requirements));
    try std.testing.expect(!(ReaderCapabilities{ .semantic_ceiling = 32, .encoding_ceiling = 31 }).supports(requirements));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(a, corrupt));

    schema.requires_deferred_constraints = false;
    const legacy_bytes = try serializeSchemaFormat(a, schema, 31);
    defer a.free(legacy_bytes);
    try std.testing.expectEqual(legacy_bytes.len + 1, bytes.len);
    try std.testing.expectEqualSlices(u8, legacy_bytes[8..], bytes[8 .. bytes.len - 1]);
    const legacy = try deserializeSchema(a, legacy_bytes);
    defer freeSchema(a, legacy);
    try std.testing.expectEqual(@as(u32, 31), legacy.decoded_format_version);
    try std.testing.expect(!legacy.requires_deferred_constraints);
}

/// Serialize a TableSchema to bytes. Caller owns the returned slice.
pub fn serializeSchema(alloc: Allocator, schema: TableSchema) ![]u8 {
    return serializeSchemaFormat(alloc, schema, storage_format_version);
}

pub const released_restore_schema_version: u32 = 25;

/// A restored scope commits the complete runtime schema as encoded by its
/// admitting writer. New plans always pin serializeSchema. During replay of
/// a released archive job we can also verify the exact v0.3.10–v0.3.12 ASCH
/// bytes. Never accept a projection that loses a newer schema feature.
pub fn matchesRestoreSchemaDigest(
    alloc: Allocator,
    schema: TableSchema,
    expected: [32]u8,
    policy: enum { current, released_archive },
) !bool {
    const current = try serializeSchema(alloc, schema);
    defer alloc.free(current);
    var actual: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(current, &actual, .{});
    if (std.mem.eql(u8, &actual, &expected)) return true;

    const released_encoding = released_restore_schema_version;
    if (policy != .released_archive or requiredReaderVersion(schema) > released_encoding) return false;
    const previous = try serializeSchemaFormat(alloc, schema, released_encoding);
    defer alloc.free(previous);
    std.crypto.hash.Blake3.hash(previous, &actual, .{});
    if (!std.mem.eql(u8, &actual, &expected)) return false;
    const decoded = try deserializeSchema(alloc, previous);
    defer freeSchema(alloc, decoded);
    const round_trip = try serializeSchema(alloc, decoded);
    defer alloc.free(round_trip);
    return std.mem.eql(u8, current, round_trip);
}

pub const testing = if (@import("builtin").is_test) struct {
    // Freeze the ASCH v25 layout independently of serializeSchemaFormat.
    // Version 7, public relational table, one required BIGINT named id.
    pub const released_bigint = "ASCH\x19\x00\x00\x00\x07\x00\x00\x00" ++
        "\x03\x00\x00\x00row\x00\x00\x00\x00\x00\x00\x00\x00" ++
        "\x0a\x00\x00\x00_timestamp\x00" ++
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" ++
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" ++
        "\x01\x01\x01\x00\x00\x00\x02\x00\x00\x00id\x02\x00\x00\x00id" ++
        "\x04\x01\x00\x00\x00\x04\x00\x00\x00\x00\x00\x00\x00\x00\x00";
} else struct {};

test "relational index system released restore schema pins the v0.3.12 typed frame independently" {
    const released = testing.released_bigint;
    const a = std.testing.allocator;
    var columns = [_]RelationalColumn{.{ .name = "id", .path = "id", .column_type = .integer, .required = true, .sql_element_type = .int64 }};
    const schema: TableSchema = .{ .version = 7, .default_type = "row", .storage_mode = .relational, .requires_public_schema = true, .relational_columns = &columns };
    var expected: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(released, &expected, .{});
    try std.testing.expect(try matchesRestoreSchemaDigest(a, schema, expected, .released_archive));
    try std.testing.expect(!try matchesRestoreSchemaDigest(a, schema, expected, .current));
    // The physical integer tag is unchanged. Its SQL width is still committed.
    columns[0].sql_element_type = .int32;
    try std.testing.expect(!try matchesRestoreSchemaDigest(a, schema, expected, .released_archive));
}

test "relational index system released restore schema accepts only exact archive commitments" {
    const a = std.testing.allocator;
    for ([_]TableSchema{ .{}, .{ .storage_mode = .relational, .requires_public_schema = true } }) |schema| {
        for ([_]u32{ 24, 25, 26, storage_format_version }) |encoding| {
            const bytes = try serializeSchemaFormat(a, schema, encoding);
            defer a.free(bytes);
            var expected: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(bytes, &expected, .{});
            try std.testing.expectEqual(encoding == storage_format_version, try matchesRestoreSchemaDigest(a, schema, expected, .current));
            try std.testing.expectEqual(encoding == 25 or encoding == storage_format_version, try matchesRestoreSchemaDigest(a, schema, expected, .released_archive));
            var changed = schema;
            changed.version += 1;
            try std.testing.expect(!try matchesRestoreSchemaDigest(a, changed, expected, .released_archive));
            if (schema.storage_mode == .relational) {
                var newer = schema;
                newer.requires_constant_index_predicates = true;
                try std.testing.expect(!try matchesRestoreSchemaDigest(a, newer, expected, .released_archive));
            }
            expected[0] ^= 1;
            try std.testing.expect(!try matchesRestoreSchemaDigest(a, schema, expected, .released_archive));
        }
    }
}

/// Compare complete runtime schemas through their canonical durable encoding.
/// This is intended for cold control-plane paths such as startup and restore,
/// where accepting a partially matching public/runtime schema pair would make
/// subsequent reads and index maintenance depend on which representation won.
pub fn schemasEqual(alloc: Allocator, a: TableSchema, b: TableSchema) !bool {
    const encoded_a = try serializeSchema(alloc, a);
    defer alloc.free(encoded_a);
    const encoded_b = try serializeSchema(alloc, b);
    defer alloc.free(encoded_b);
    return std.mem.eql(u8, encoded_a, encoded_b);
}

/// PR #1286 briefly omitted disabled leaf sources from ASCH while retaining
/// the same public schema version. Accept only that complete deterministic
/// producer output, never arbitrary subsets or any other runtime-schema drift.
/// Keep the immutable stored epoch intact; physical projection policy is fenced
/// independently by posting-generation provenance.
pub fn matchesExcludedSourceEpoch(alloc: Allocator, actual: TableSchema, canonical: TableSchema) !bool {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var known = canonical;
    const documents = try a.dupe(FullTextDocument, canonical.full_text_documents);
    var removed = false;
    for (documents) |*document| {
        var fields: std.ArrayList(FullTextField) = .empty;
        for (document.fields) |field| {
            if (resolveDeclaredFieldType(canonical, field.path)) |mapping| if (!mapping.do_index) {
                removed = true;
                continue;
            };
            try fields.append(a, field);
        }
        document.fields = try fields.toOwnedSlice(a);
    }
    known.full_text_documents = documents;
    return removed and try schemasEqual(alloc, actual, known);
}

/// Bind schemas actually emitted by v0.2.1-v0.2.5 (ASCH v12) to their
/// public validator. Only metadata absent from that writer may be recovered;
/// every field it wrote must still match. Modern epochs remain strictly equal.
pub fn schemasEqualForPublicBinding(alloc: Allocator, stored: TableSchema, derived: TableSchema) !bool {
    if (try schemasEqual(alloc, stored, derived)) return true;
    if (stored.decoded_format_version != 12 or stored.storage_mode != .document or
        derived.storage_mode != .document or derived.requires_public_schema or
        derived.external_base_source != null or
        derived.requires_typed_expressions or derived.requires_predicate_expressions or
        derived.requires_exact_numeric_expressions or derived.requires_exact_numeric_validation or
        derived.requires_numeric_modifiers or derived.requires_array_expressions or
        derived.requires_array_constructors or derived.requires_constant_index_predicates or derived.requires_text_expressions or derived.requires_numeric_functions or derived.requires_jsonb_display or derived.requires_json_expressions or derived.requires_jsonb_array_display or derived.requires_deferred_constraints or derived.requires_uuid_defaults or derived.requires_clock_defaults or derived.requires_range_expressions or derived.requires_temporal_keys or derived.requires_sequence_defaults or derived.requires_document_expressions or derived.requires_enum_expressions or derived.requires_string_lengths) return false;
    var projection = derived;
    projection.relational_columns = &.{};
    const documents = try alloc.dupe(FullTextDocument, derived.full_text_documents);
    defer alloc.free(documents);
    for (documents) |*document| {
        document.declared_paths = &.{};
        document.unindexed_paths = &.{};
    }
    projection.full_text_documents = documents;
    const old_bytes = try serializeSchemaFormat(alloc, stored, 12);
    defer alloc.free(old_bytes);
    const projected_bytes = try serializeSchemaFormat(alloc, projection, 12);
    defer alloc.free(projected_bytes);
    return std.mem.eql(u8, old_bytes, projected_bytes);
}

/// Recover additive runtime metadata from an authenticated public contract
/// without rewriting the released writer's active or historical schema bytes.
fn deserializeStoredSchema(alloc: Allocator, data: []const u8, public_json: ?[]const u8) !TableSchema {
    var stored = try deserializeSchema(alloc, data);
    errdefer freeSchema(alloc, stored);
    if (public_json == null) return stored;
    if (stored.decoded_format_version != 12) {
        if (stored.full_text_documents.len > 1) {
            const public_schema = @import("../schema/mod.zig");
            var parsed = try public_schema.parseValidatedTableSchema(alloc, public_json.?);
            defer parsed.deinit(alloc);
            const derived = try public_schema.deriveRuntimeTableSchema(alloc, parsed);
            defer freeSchema(alloc, derived);
            if (!try schemasEqual(alloc, stored, derived) and !try matchesExcludedSourceEpoch(alloc, stored, derived)) return error.InvalidSchemaUpdateRequest;
            try public_schema.bindTextProjectionPolicies(alloc, &stored, parsed);
        }
        return stored;
    }
    const public_schema = @import("../schema/mod.zig");
    var parsed = try public_schema.parseValidatedTableSchema(alloc, public_json.?);
    defer parsed.deinit(alloc);
    var derived = try public_schema.deriveRuntimeTableSchema(alloc, parsed);
    errdefer freeSchema(alloc, derived);
    if (!try schemasEqualForPublicBinding(alloc, stored, derived)) return error.InvalidSchemaUpdateRequest;
    derived.decoded_format_version = stored.decoded_format_version;
    freeSchema(alloc, stored);
    return derived;
}

fn encodedSchemasEqual(alloc: Allocator, existing: []const u8, incoming: []const u8) !bool {
    if (std.mem.eql(u8, existing, incoming)) return true;
    if (existing.len < 12 or incoming.len < 12 or
        !std.mem.eql(u8, existing[0..4], "ASCH") or
        !std.mem.eql(u8, incoming[0..4], "ASCH")) return false;
    // A logical epoch is independent of its durable encoding version. Decode
    // only a format transition; ordinary retries retain the byte-comparison
    // fast path. Compare every field, including the public-validator contract.
    if (std.mem.eql(u8, existing[4..8], incoming[4..8]) or
        !std.mem.eql(u8, existing[8..12], incoming[8..12])) return false;
    const old_schema = try deserializeSchema(alloc, existing);
    defer freeSchema(alloc, old_schema);
    const next_schema = try deserializeSchema(alloc, incoming);
    defer freeSchema(alloc, next_schema);
    return schemasEqualForPublicBinding(alloc, old_schema, next_schema);
}

/// Serialize only the schema state that changes a full-text generation's
/// physical projection. This encoding is deliberately independent of the
/// current schema storage format: schemas without executable exact mappings
/// retain the deployed v11 byte representation, while exact mappings use the
/// v12 extension. Capability-only declarations are excluded because changing
/// query diagnostics must not make existing postings unavailable. The v14
/// declared/unindexed path lists are excluded for the same reason: they are
/// derived from the same public schema whose logical version already
/// participates in projection provenance, so encoding them here would only
/// re-fingerprint every existing generation on upgrade.
pub fn serializeTextProjectionSchema(alloc: Allocator, schema: TableSchema) ![]u8 {
    var projection_schema = schema;
    projection_schema.declared_fields = &.{};
    projection_schema.storage_mode = .document;
    projection_schema.requires_public_schema = false;
    projection_schema.external_base_source = null;
    projection_schema.relational_columns = &.{};
    // Text postings are over logical labels. Row-only executable registries
    // cannot survive after their columns and public-schema contract are
    // removed, or alter the retained v11/v12 text projection identity.
    projection_schema.named_types = &.{};
    projection_schema.requires_typed_expressions = false;
    projection_schema.requires_predicate_expressions = false;
    projection_schema.requires_exact_numeric_expressions = false;
    projection_schema.requires_exact_numeric_validation = false;
    projection_schema.requires_numeric_modifiers = false;
    projection_schema.requires_array_expressions = false;
    projection_schema.requires_array_constructors = false;
    projection_schema.requires_constant_index_predicates = false;
    projection_schema.requires_text_expressions = false;
    projection_schema.requires_numeric_functions = false;
    projection_schema.requires_jsonb_display = false;
    projection_schema.requires_json_expressions = false;
    projection_schema.requires_jsonb_array_display = false;
    projection_schema.requires_deferred_constraints = false;
    projection_schema.requires_uuid_defaults = false;
    projection_schema.requires_clock_defaults = false;
    projection_schema.requires_range_expressions = false;
    projection_schema.requires_temporal_keys = false;
    projection_schema.requires_sequence_defaults = false;
    projection_schema.requires_document_expressions = false;
    projection_schema.requires_enum_expressions = false;
    projection_schema.requires_string_lengths = false;
    const projection_documents = try alloc.dupe(FullTextDocument, schema.full_text_documents);
    defer alloc.free(projection_documents);
    for (projection_documents) |*doc| {
        doc.declared_paths = &.{};
        doc.unindexed_paths = &.{};
    }
    projection_schema.full_text_documents = projection_documents;
    const projection_format_version: u32 = if (projection_schema.exact_fields.len == 0) 11 else 12;
    return serializeSchemaFormat(alloc, projection_schema, projection_format_version);
}

pub const test_support = if (@import("builtin").is_test) struct {
    pub const serializeSchemaAtVersion = serializeSchemaFormat;
} else struct {};

fn serializeSchemaFormat(alloc: Allocator, schema: TableSchema, format_version: u32) ![]u8 {
    std.debug.assert(format_version >= 11 and format_version <= storage_format_version);
    if (!exactFieldsValid(schema.exact_fields)) return error.InvalidSchema;
    try validateRelationalSchema(alloc, schema);
    if (schema.external_base_source) |source| {
        if (schema.storage_mode != .relational) return error.InvalidSchema;
        try source.binding.validateSupported();
    }
    if (format_version < 12 and (schema.declared_fields.len != 0 or schema.exact_fields.len != 0)) {
        return error.InvalidSchema;
    }
    if (format_version < 13 and
        (schema.storage_mode != .document or schema.requires_public_schema or schema.relational_columns.len != 0))
    {
        return error.InvalidSchema;
    }
    if (format_version < 14) {
        for (schema.full_text_documents) |doc| {
            if (doc.declared_paths.len != 0 or doc.unindexed_paths.len != 0) return error.InvalidSchema;
        }
    }
    if (format_version < requiredReaderVersion(schema)) return error.UnsupportedVersion;

    var buf = std.ArrayListUnmanaged(u8).empty;
    errdefer buf.deinit(alloc);

    // Header
    try buf.appendSlice(alloc, "ASCH"); // magic
    try appendU32(&buf, alloc, format_version);
    try appendU32(&buf, alloc, schema.version);
    try appendStr(&buf, alloc, schema.default_type);
    try appendU64(&buf, alloc, schema.ttl_duration_ns);
    try appendStr(&buf, alloc, schema.ttl_field);
    try buf.append(alloc, if (schema.enforce_types) 1 else 0);

    // Dynamic templates
    try appendU32(&buf, alloc, @intCast(schema.dynamic_templates.len));
    for (schema.dynamic_templates) |tmpl| {
        try appendStr(&buf, alloc, tmpl.name);
        try appendOptStr(&buf, alloc, tmpl.match_pattern);
        try appendOptStr(&buf, alloc, tmpl.unmatch_pattern);
        try appendOptStr(&buf, alloc, tmpl.path_match);
        try appendOptStr(&buf, alloc, tmpl.path_unmatch);
        try appendOptStr(&buf, alloc, tmpl.match_mapping_type);
        try buf.append(alloc, @backingInt(tmpl.mapping.field_type));
        try buf.append(alloc, if (tmpl.mapping.do_index) 1 else 0);
        try buf.append(alloc, if (tmpl.mapping.store) 1 else 0);
        try buf.append(alloc, if (tmpl.mapping.doc_values) 1 else 0);
        try buf.append(alloc, if (tmpl.mapping.sortable) 1 else 0);
        try buf.append(alloc, @backingInt(tmpl.mapping.missing_null_policy));
        try buf.append(alloc, if (tmpl.mapping.include_in_all) 1 else 0);
        try appendStr(&buf, alloc, tmpl.mapping.analyzer);
    }

    if (format_version >= 12) {
        // Capability-only exact declarations. These intentionally remain
        // separate from executable dynamic templates.
        try appendU32(&buf, alloc, @intCast(schema.declared_fields.len));
        for (schema.declared_fields) |field| {
            try appendStr(&buf, alloc, field.field);
            try buf.append(alloc, @backingInt(field.mapping.field_type));
            try buf.append(alloc, if (field.mapping.do_index) 1 else 0);
            try buf.append(alloc, if (field.mapping.store) 1 else 0);
            try buf.append(alloc, if (field.mapping.doc_values) 1 else 0);
            try buf.append(alloc, if (field.mapping.sortable) 1 else 0);
            try buf.append(alloc, @backingInt(field.mapping.missing_null_policy));
            try buf.append(alloc, if (field.mapping.include_in_all) 1 else 0);
            try appendStr(&buf, alloc, field.mapping.analyzer);
        }

        // Executable exact document-property mappings. The slice is serialized
        // in lexical path order and retains that order after deserialization so
        // lookup stays allocation-free and logarithmic.
        try appendU32(&buf, alloc, @intCast(schema.exact_fields.len));
        for (schema.exact_fields) |field| {
            try appendStr(&buf, alloc, field.source_field);
            try appendStr(&buf, alloc, field.field);
            try buf.append(alloc, @backingInt(field.mapping.field_type));
            try buf.append(alloc, if (field.mapping.do_index) 1 else 0);
            try buf.append(alloc, if (field.mapping.store) 1 else 0);
            try buf.append(alloc, if (field.mapping.doc_values) 1 else 0);
            try buf.append(alloc, if (field.mapping.sortable) 1 else 0);
            try buf.append(alloc, @backingInt(field.mapping.missing_null_policy));
            try buf.append(alloc, if (field.mapping.include_in_all) 1 else 0);
            try appendStr(&buf, alloc, field.mapping.analyzer);
        }
    }

    try appendU32(&buf, alloc, @intCast(schema.full_text_documents.len));
    for (schema.full_text_documents) |doc| {
        try appendStr(&buf, alloc, doc.name);
        try appendU32(&buf, alloc, @intCast(doc.fields.len));
        for (doc.fields) |field| {
            try appendStr(&buf, alloc, field.path);
            try appendStr(&buf, alloc, field.emitted_name);
            try appendStr(&buf, alloc, field.analyzer);
            try buf.append(alloc, if (field.include_in_all) 1 else 0);
        }
        try appendU32(&buf, alloc, @intCast(doc.dynamic_rules.len));
        for (doc.dynamic_rules) |rule| {
            try appendStr(&buf, alloc, rule.parent_path);
            try appendOptStr(&buf, alloc, rule.segment_pattern);
            try appendStr(&buf, alloc, rule.relative_path);
            try appendU32(&buf, alloc, @intCast(rule.variants.len));
            for (rule.variants) |variant| {
                try appendStr(&buf, alloc, variant.suffix);
                try appendStr(&buf, alloc, variant.analyzer);
                try buf.append(alloc, if (variant.include_in_all) 1 else 0);
            }
        }
        try appendU32(&buf, alloc, @intCast(doc.open_dynamic_paths.len));
        for (doc.open_dynamic_paths) |path| try appendStr(&buf, alloc, path);
        try appendU32(&buf, alloc, @intCast(doc.infer_type_dynamic_paths.len));
        for (doc.infer_type_dynamic_paths) |path| try appendStr(&buf, alloc, path);
        if (format_version >= 14) {
            try appendU32(&buf, alloc, @intCast(doc.declared_paths.len));
            for (doc.declared_paths) |path| try appendStr(&buf, alloc, path);
            try appendU32(&buf, alloc, @intCast(doc.unindexed_paths.len));
            for (doc.unindexed_paths) |path| try appendStr(&buf, alloc, path);
        }
    }

    try appendU32(&buf, alloc, @intCast(schema.index_sort.len));
    for (schema.index_sort) |field| {
        try appendStr(&buf, alloc, field.field);
        try buf.append(alloc, if (field.desc) 1 else 0);
    }

    if (format_version >= 13) {
        try buf.append(alloc, @backingInt(schema.storage_mode));
        try buf.append(alloc, @intFromBool(schema.requires_public_schema));
        try appendU32(&buf, alloc, @intCast(schema.relational_columns.len));
        for (schema.relational_columns) |column| {
            try appendStr(&buf, alloc, column.name);
            try appendStr(&buf, alloc, column.path);
            try buf.append(alloc, @backingInt(column.column_type));
            try buf.append(alloc, if (column.required) 1 else 0);
            try buf.append(alloc, if (column.allows_null) 1 else 0);
            try buf.append(alloc, if (column.is_json) 1 else 0);
            try buf.append(alloc, @backingInt(column.json_kind));
            if (format_version >= 16) try buf.append(alloc, if (column.sql_element_type) |kind| @backingInt(kind) + 1 else 0);
            if (format_version >= 23) {
                try buf.append(alloc, @intFromBool(column.numeric_modifier != null));
                if (column.numeric_modifier) |modifier| {
                    var bytes: [4]u8 = undefined;
                    std.mem.writeInt(u16, bytes[0..2], modifier.precision, .little);
                    std.mem.writeInt(i16, bytes[2..4], modifier.scale, .little);
                    try buf.appendSlice(alloc, &bytes);
                }
            }
            if (format_version >= 39) try appendU64(&buf, alloc, column.named_type_id orelse 0);
        }
    }

    if (format_version >= 15) {
        try buf.append(alloc, @intFromBool(schema.external_base_source != null));
        if (schema.external_base_source) |source| {
            const bytes = try std.json.Stringify.valueAlloc(alloc, source.binding, .{});
            defer alloc.free(bytes);
            try appendStr(&buf, alloc, bytes);
        }
    } else if (schema.external_base_source != null) return error.UnsupportedVersion;

    if (format_version >= 18) try buf.append(alloc, @intFromBool(schema.requires_typed_expressions));
    if (format_version >= 19) try buf.append(alloc, @intFromBool(schema.requires_predicate_expressions));
    if (format_version >= 21) try buf.append(alloc, @intFromBool(schema.requires_exact_numeric_expressions));
    if (format_version >= 22) try buf.append(alloc, @intFromBool(schema.requires_exact_numeric_validation));
    if (format_version >= 23) try buf.append(alloc, @intFromBool(schema.requires_numeric_modifiers));
    if (format_version >= 24) try buf.append(alloc, @intFromBool(schema.requires_array_expressions));
    if (format_version >= 25) try buf.append(alloc, @intFromBool(schema.requires_array_constructors));
    if (format_version >= 26) try buf.append(alloc, @intFromBool(schema.requires_constant_index_predicates));
    if (format_version >= 27) try buf.append(alloc, @intFromBool(schema.requires_text_expressions));
    if (format_version >= 28) try buf.append(alloc, @intFromBool(schema.requires_numeric_functions));
    if (format_version >= 29) try buf.append(alloc, @intFromBool(schema.requires_jsonb_display));
    if (format_version >= 30) try buf.append(alloc, @intFromBool(schema.requires_json_expressions));
    if (format_version >= 31) try buf.append(alloc, @intFromBool(schema.requires_jsonb_array_display));
    if (format_version >= 32) try buf.append(alloc, @intFromBool(schema.requires_deferred_constraints));
    if (format_version >= 33) try buf.append(alloc, @intFromBool(schema.requires_uuid_defaults));
    if (format_version >= 34) try buf.append(alloc, @intFromBool(schema.requires_clock_defaults));
    if (format_version >= 35) try buf.append(alloc, @intFromBool(schema.requires_range_expressions));
    if (format_version >= 36) try buf.append(alloc, @intFromBool(schema.requires_temporal_keys));
    if (format_version >= 37) try buf.append(alloc, @intFromBool(schema.requires_sequence_defaults));
    if (format_version >= 38) try buf.append(alloc, @intFromBool(schema.requires_document_expressions));
    if (format_version >= 40) try buf.append(alloc, @intFromBool(schema.requires_enum_expressions));
    if (format_version >= 42) try buf.append(alloc, @intFromBool(schema.requires_string_lengths));
    if (format_version >= 39) {
        try appendU32(&buf, alloc, @intCast(schema.named_types.len));
        const registry_start = buf.items.len;
        for (schema.named_types) |record| {
            const bytes = try record.encode(alloc);
            defer alloc.free(bytes);
            if (buf.items.len - registry_start +| bytes.len +| 4 > max_named_type_bytes) return error.InvalidSchema;
            try appendStr(&buf, alloc, bytes);
        }
    }
    return buf.toOwnedSlice(alloc);
}

/// Deserialize a TableSchema from bytes. Dupes all string data so the result
/// is independent of the source buffer. Call `freeSchema` to release.
pub fn deserializeSchema(alloc: Allocator, data: []const u8) !TableSchema {
    const result = try deserializeSchemaOwned(alloc, data);
    errdefer freeSchema(alloc, result);
    // Ownership has transferred out of the decoder's partial-allocation
    // cleanup scopes before validation can allocate or fail.
    try validateRelationalSchema(alloc, result);
    if (result.decoded_format_version < 41) for (result.named_types) |record| {
        if (record.definition == .domain) return error.UnsupportedVersion;
    };
    return result;
}

fn deserializeSchemaOwned(alloc: Allocator, data: []const u8) !TableSchema {
    // Persisted schemas are also accepted from portable backups and HA logs.
    // Validate the complete byte stream before any unchecked legacy decoding
    // or input-sized allocation so corruption is always a typed error.
    try validateSerializedSchema(data);
    if (data.len < 4) return error.InvalidFormat;
    if (!std.mem.eql(u8, data[0..4], "ASCH")) return error.InvalidFormat;

    var pos: usize = 4;
    const fmt_version = readU32(data, &pos);
    if (fmt_version < 1 or fmt_version > storage_format_version) return error.UnsupportedVersion;

    const version = readU32(data, &pos);
    const default_type = try alloc.dupe(u8, readStr(data, &pos));
    errdefer alloc.free(default_type);
    const ttl_duration_ns = readU64(data, &pos);
    const ttl_field = try alloc.dupe(u8, readStr(data, &pos));
    errdefer alloc.free(ttl_field);
    const enforce_types = data[pos] == 1;
    pos += 1;

    const num_templates = readU32(data, &pos);
    const templates = try alloc.alloc(DynamicTemplate, num_templates);
    var templates_initialized: usize = 0;
    errdefer {
        for (templates[0..templates_initialized]) |t| {
            alloc.free(t.name);
            if (t.match_pattern) |p| alloc.free(p);
            if (t.unmatch_pattern) |p| alloc.free(p);
            if (t.path_match) |p| alloc.free(p);
            if (t.path_unmatch) |p| alloc.free(p);
            if (t.match_mapping_type) |p| alloc.free(p);
            alloc.free(t.mapping.analyzer);
        }
        alloc.free(templates);
    }

    for (templates) |*tmpl| {
        const name = try alloc.dupe(u8, readStr(data, &pos));
        errdefer alloc.free(name);

        const has_match = data[pos] == 1;
        pos += 1;
        const match_pattern: ?[]const u8 = if (has_match) try alloc.dupe(u8, readStr(data, &pos)) else null;
        errdefer if (match_pattern) |p| alloc.free(p);

        const has_unmatch = if (fmt_version >= 7) data[pos] == 1 else false;
        if (fmt_version >= 7) pos += 1;
        const unmatch_pattern: ?[]const u8 = if (has_unmatch) try alloc.dupe(u8, readStr(data, &pos)) else null;
        errdefer if (unmatch_pattern) |p| alloc.free(p);

        const has_path = data[pos] == 1;
        pos += 1;
        const path_match: ?[]const u8 = if (has_path) try alloc.dupe(u8, readStr(data, &pos)) else null;
        errdefer if (path_match) |p| alloc.free(p);

        const has_path_unmatch = if (fmt_version >= 7) data[pos] == 1 else false;
        if (fmt_version >= 7) pos += 1;
        const path_unmatch: ?[]const u8 = if (has_path_unmatch) try alloc.dupe(u8, readStr(data, &pos)) else null;
        errdefer if (path_unmatch) |p| alloc.free(p);

        const has_match_mapping_type = if (fmt_version >= 7) data[pos] == 1 else false;
        if (fmt_version >= 7) pos += 1;
        const match_mapping_type: ?[]const u8 = if (has_match_mapping_type) try alloc.dupe(u8, readStr(data, &pos)) else null;
        errdefer if (match_mapping_type) |p| alloc.free(p);

        const field_type: AntflyType = @fromBackingInt(@intCast(data[pos]));
        pos += 1;
        const do_index = data[pos] == 1;
        pos += 1;
        const store_val = data[pos] == 1;
        pos += 1;
        const doc_values = data[pos] == 1;
        pos += 1;
        const sortable = if (fmt_version >= 9) blk: {
            const value = data[pos] == 1;
            pos += 1;
            break :blk value;
        } else defaultSortableForMapping(field_type, doc_values);
        const missing_null_policy: MissingNullPolicy = if (fmt_version >= 11) blk: {
            const value: MissingNullPolicy = switch (data[pos]) {
                0 => .missing_rejected,
                1 => .nulls_ordered,
                else => return error.InvalidSchema,
            };
            pos += 1;
            break :blk value;
        } else .missing_rejected;
        const include_in_all = data[pos] == 1;
        pos += 1;
        const analyzer = try alloc.dupe(u8, readStr(data, &pos));

        tmpl.* = .{
            .name = name,
            .match_pattern = match_pattern,
            .unmatch_pattern = unmatch_pattern,
            .path_match = path_match,
            .path_unmatch = path_unmatch,
            .match_mapping_type = match_mapping_type,
            .mapping = .{
                .field_type = field_type,
                .do_index = do_index,
                .store = store_val,
                .doc_values = doc_values,
                .sortable = sortable,
                .missing_null_policy = missing_null_policy,
                .include_in_all = include_in_all,
                .analyzer = analyzer,
            },
        };
        templates_initialized += 1;
    }

    const declared_fields: []DeclaredField = if (fmt_version >= 12) blk: {
        const field_count = readU32(data, &pos);
        const fields = try alloc.alloc(DeclaredField, field_count);
        var fields_initialized: usize = 0;
        errdefer {
            for (fields[0..fields_initialized]) |field| {
                alloc.free(field.field);
                alloc.free(field.mapping.analyzer);
            }
            alloc.free(fields);
        }
        for (fields) |*field| {
            const field_name = try alloc.dupe(u8, readStr(data, &pos));
            errdefer alloc.free(field_name);
            const field_type: AntflyType = @fromBackingInt(@intCast(data[pos]));
            pos += 1;
            const do_index = data[pos] == 1;
            pos += 1;
            const store = data[pos] == 1;
            pos += 1;
            const doc_values = data[pos] == 1;
            pos += 1;
            const sortable = data[pos] == 1;
            pos += 1;
            const missing_null_policy: MissingNullPolicy = switch (data[pos]) {
                0 => .missing_rejected,
                1 => .nulls_ordered,
                else => return error.InvalidSchema,
            };
            pos += 1;
            const include_in_all = data[pos] == 1;
            pos += 1;
            field.* = .{
                .field = field_name,
                .mapping = .{
                    .field_type = field_type,
                    .do_index = do_index,
                    .store = store,
                    .doc_values = doc_values,
                    .sortable = sortable,
                    .missing_null_policy = missing_null_policy,
                    .include_in_all = include_in_all,
                    .analyzer = try alloc.dupe(u8, readStr(data, &pos)),
                },
            };
            fields_initialized += 1;
        }
        break :blk fields;
    } else &.{};
    errdefer {
        for (declared_fields) |field| {
            alloc.free(field.field);
            alloc.free(field.mapping.analyzer);
        }
        if (declared_fields.len > 0) alloc.free(declared_fields);
    }

    const exact_fields: []ExactField = if (fmt_version >= 12) blk: {
        const field_count = readU32(data, &pos);
        const fields = try alloc.alloc(ExactField, field_count);
        var fields_initialized: usize = 0;
        errdefer {
            for (fields[0..fields_initialized]) |field| {
                alloc.free(field.source_field);
                alloc.free(field.field);
                alloc.free(field.mapping.analyzer);
            }
            alloc.free(fields);
        }
        for (fields) |*field| {
            const source_field = try alloc.dupe(u8, readStr(data, &pos));
            errdefer alloc.free(source_field);
            const field_name = try alloc.dupe(u8, readStr(data, &pos));
            errdefer alloc.free(field_name);
            const field_type: AntflyType = @fromBackingInt(@intCast(data[pos]));
            pos += 1;
            const do_index = data[pos] == 1;
            pos += 1;
            const store = data[pos] == 1;
            pos += 1;
            const doc_values = data[pos] == 1;
            pos += 1;
            const sortable = data[pos] == 1;
            pos += 1;
            const missing_null_policy: MissingNullPolicy = switch (data[pos]) {
                0 => .missing_rejected,
                1 => .nulls_ordered,
                else => return error.InvalidSchema,
            };
            pos += 1;
            const include_in_all = data[pos] == 1;
            pos += 1;
            field.* = .{
                .source_field = source_field,
                .field = field_name,
                .mapping = .{
                    .field_type = field_type,
                    .do_index = do_index,
                    .store = store,
                    .doc_values = doc_values,
                    .sortable = sortable,
                    .missing_null_policy = missing_null_policy,
                    .include_in_all = include_in_all,
                    .analyzer = try alloc.dupe(u8, readStr(data, &pos)),
                },
            };
            fields_initialized += 1;
        }
        if (!exactFieldsValid(fields)) return error.InvalidSchema;
        break :blk fields;
    } else &.{};
    errdefer {
        for (exact_fields) |field| {
            alloc.free(field.source_field);
            alloc.free(field.field);
            alloc.free(field.mapping.analyzer);
        }
        if (exact_fields.len > 0) alloc.free(exact_fields);
    }

    const full_text_documents: []FullTextDocument = if (fmt_version >= 2) blk: {
        const doc_count = readU32(data, &pos);
        const docs = try alloc.alloc(FullTextDocument, doc_count);
        var initialized: usize = 0;
        errdefer {
            for (docs[0..initialized]) |doc| freeFullTextDocument(alloc, doc);
            alloc.free(docs);
        }
        for (docs) |*doc| {
            doc.* = try readFullTextDocument(alloc, data, &pos, fmt_version);
            initialized += 1;
        }
        break :blk docs;
    } else &.{};

    errdefer freeFullTextDocuments(alloc, full_text_documents);

    const index_sort: []IndexSortField = if (fmt_version >= 10) blk: {
        const field_count = readU32(data, &pos);
        const fields = try alloc.alloc(IndexSortField, field_count);
        var fields_initialized: usize = 0;
        errdefer {
            for (fields[0..fields_initialized]) |field| alloc.free(field.field);
            alloc.free(fields);
        }
        for (fields) |*field| {
            field.* = .{
                .field = try alloc.dupe(u8, readStr(data, &pos)),
                .desc = data[pos] == 1,
            };
            pos += 1;
            fields_initialized += 1;
        }
        break :blk fields;
    } else &.{};

    errdefer {
        for (index_sort) |field| alloc.free(field.field);
        if (index_sort.len != 0) alloc.free(index_sort);
    }

    if (fmt_version >= 13 and pos >= data.len) return error.InvalidFormat;
    const storage_mode: StorageMode = if (fmt_version >= 13) switch (data[pos]) {
        0 => .document,
        1 => .relational,
        else => return error.InvalidSchema,
    } else .document;
    if (fmt_version >= 13) pos += 1;
    const requires_public_schema = if (fmt_version >= 13) data[pos] == 1 else false;
    if (fmt_version >= 13) pos += 1;

    const relational_columns: []RelationalColumn = if (fmt_version >= 13) blk: {
        const column_count = readU32(data, &pos);
        const columns = try alloc.alloc(RelationalColumn, column_count);
        var columns_initialized: usize = 0;
        errdefer {
            for (columns[0..columns_initialized]) |column| {
                alloc.free(column.name);
                alloc.free(column.path);
            }
            alloc.free(columns);
        }
        for (columns) |*column| {
            var name: ?[]u8 = try alloc.dupe(u8, readStr(data, &pos));
            errdefer if (name) |owned_name| alloc.free(owned_name);
            var path: ?[]u8 = try alloc.dupe(u8, readStr(data, &pos));
            errdefer if (path) |owned_path| alloc.free(owned_path);
            if (pos + 5 > data.len) return error.InvalidFormat;
            const column_type: RelationalColumnType = switch (data[pos]) {
                0 => .string,
                1 => .blob,
                2 => .boolean,
                3 => .datetime,
                4 => .integer,
                5 => .number,
                6 => .geopoint,
                7 => .geoshape,
                8 => .json,
                9 => .dense_vector,
                10 => if (fmt_version >= 17) .sql_array else return error.UnsupportedVersion,
                11 => if (fmt_version >= 20) .numeric else return error.UnsupportedVersion,
                12 => if (fmt_version >= 35) .numrange else return error.UnsupportedVersion,
                13 => if (fmt_version >= 35) .daterange else return error.UnsupportedVersion,
                14 => if (fmt_version >= 35) .tsrange else return error.UnsupportedVersion,
                15 => if (fmt_version >= 35) .tstzrange else return error.UnsupportedVersion,
                16 => if (fmt_version >= 39) .enumeration else return error.UnsupportedVersion,
                else => return error.InvalidSchema,
            };
            pos += 1;
            const required = data[pos] == 1;
            pos += 1;
            const allows_null = data[pos] == 1;
            pos += 1;
            const is_json = data[pos] == 1;
            pos += 1;
            const json_kind: RelationalJsonKind = switch (data[pos]) {
                0 => .none,
                1 => .any,
                2 => .object,
                3 => .array,
                else => return error.InvalidSchema,
            };
            pos += 1;
            const sql_element_type: ?@import("../common/sql_builtin_type.zig").Type = if (fmt_version >= 16) sql_type: {
                const tag = data[pos];
                pos += 1;
                break :sql_type if (tag == 0) null else @fromBackingInt(@intCast(tag - 1));
            } else null;
            const numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = if (fmt_version >= 23) modifier: {
                const present = data[pos] == 1;
                pos += 1;
                if (!present) break :modifier null;
                const constraint: @import("../common/sql_builtin_type.zig").NumericModifier = .{
                    .precision = std.mem.readInt(u16, data[pos..][0..2], .little),
                    .scale = std.mem.readInt(i16, data[pos + 2 ..][0..2], .little),
                };
                pos += 4;
                break :modifier constraint;
            } else null;
            const named_type_id: ?u64 = if (fmt_version >= 39) id: {
                const value = readU64(data, &pos);
                break :id if (value == 0) null else value;
            } else null;
            column.* = .{
                .named_type_id = named_type_id,
                .name = name.?,
                .path = path.?,
                .column_type = column_type,
                .required = required,
                .allows_null = allows_null,
                .is_json = is_json,
                .json_kind = json_kind,
                .sql_element_type = sql_element_type,
                .numeric_modifier = numeric_modifier,
            };
            columns_initialized += 1;
            name = null;
            path = null;
        }
        break :blk columns;
    } else &.{};

    errdefer {
        for (relational_columns) |column| {
            alloc.free(column.name);
            alloc.free(column.path);
        }
        if (relational_columns.len > 0) alloc.free(relational_columns);
    }
    const external = if (fmt_version >= 15 and data[pos] == 1) blk: {
        pos += 1;
        const bytes = readStr(data, &pos);
        var parsed = try record_reader.parseFromSlice(@import("../serverless/external_source/catalog_binding.zig").Binding, alloc, bytes, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        if (storage_mode != .relational) return error.InvalidSchema;
        try parsed.value.validateSupported();
        const borrowed: @import("../serverless/external_source/schema_binding.zig").OwnedExternalTableBinding = .{ .binding = parsed.value, .table_id = undefined, .source_uri = undefined, .schema_fingerprint = undefined };
        break :blk try @import("../serverless/external_source/schema_binding.zig").cloneAlloc(alloc, borrowed);
    } else blk: {
        if (fmt_version >= 15) pos += 1;
        break :blk null;
    };

    errdefer if (external) |source| {
        var owned = source;
        owned.deinit(alloc);
    };
    const type_records: []named_types.Record = if (fmt_version >= 39) records: {
        var registry_pos = pos + @as(usize, if (fmt_version >= 42) 22 else if (fmt_version >= 40) 21 else 20);
        const count = readU32(data, &registry_pos);
        const records = try alloc.alloc(named_types.Record, count);
        var initialized: usize = 0;
        errdefer {
            for (records[0..initialized]) |*record| record.deinitOwned(alloc);
            alloc.free(records);
        }
        for (records) |*record| {
            var parsed = try named_types.Record.decode(alloc, readStr(data, &registry_pos));
            defer parsed.deinit();
            if (fmt_version < 41 and parsed.value.definition == .domain) return error.UnsupportedVersion;
            record.* = try parsed.value.cloneOwned(alloc);
            initialized += 1;
        }
        break :records records;
    } else &.{};
    const result: TableSchema = .{
        .named_types = type_records,
        .decoded_format_version = fmt_version,
        .version = version,
        .external_base_source = external,
        .default_type = default_type,
        .ttl_duration_ns = ttl_duration_ns,
        .ttl_field = ttl_field,
        .enforce_types = enforce_types,
        .storage_mode = storage_mode,
        .requires_public_schema = requires_public_schema,
        .requires_typed_expressions = if (fmt_version >= 18) data[pos] == 1 else false,
        .requires_predicate_expressions = if (fmt_version >= 19) data[pos + 1] == 1 else false,
        .requires_exact_numeric_expressions = if (fmt_version >= 21) data[pos + 2] == 1 else false,
        .requires_exact_numeric_validation = if (fmt_version >= 22) data[pos + 3] == 1 else false,
        .requires_numeric_modifiers = if (fmt_version >= 23) data[pos + 4] == 1 else false,
        .requires_array_expressions = if (fmt_version >= 24) data[pos + 5] == 1 else false,
        .requires_array_constructors = if (fmt_version >= 25) data[pos + 6] == 1 else false,
        .requires_constant_index_predicates = if (fmt_version >= 26) data[pos + 7] == 1 else false,
        .requires_text_expressions = if (fmt_version >= 27) data[pos + 8] == 1 else false,
        .requires_numeric_functions = if (fmt_version >= 28) data[pos + 9] == 1 else false,
        .requires_jsonb_display = if (fmt_version >= 29) data[pos + 10] == 1 else false,
        .requires_json_expressions = if (fmt_version >= 30) data[pos + 11] == 1 else false,
        .requires_jsonb_array_display = if (fmt_version >= 31) data[pos + 12] == 1 else false,
        .requires_deferred_constraints = if (fmt_version >= 32) data[pos + 13] == 1 else false,
        .requires_uuid_defaults = if (fmt_version >= 33) data[pos + 14] == 1 else false,
        .requires_clock_defaults = if (fmt_version >= 34) data[pos + 15] == 1 else false,
        .requires_range_expressions = if (fmt_version >= 35) data[pos + 16] == 1 else false,
        .requires_temporal_keys = if (fmt_version >= 36) data[pos + 17] == 1 else false,
        .requires_sequence_defaults = if (fmt_version >= 37) data[pos + 18] == 1 else false,
        .requires_document_expressions = if (fmt_version >= 38) data[pos + 19] == 1 else false,
        .requires_enum_expressions = if (fmt_version >= 40) data[pos + 20] == 1 else false,
        .requires_string_lengths = if (fmt_version >= 42) data[pos + 21] == 1 else false,
        .exact_fields = exact_fields,
        .dynamic_templates = templates,
        .declared_fields = declared_fields,
        .full_text_documents = full_text_documents,
        .relational_columns = relational_columns,
        .index_sort = index_sort,
    };
    return result;
}

const SchemaValidationCursor = struct {
    data: []const u8,
    pos: usize = 0,

    fn remaining(self: *const @This()) usize {
        return self.data.len - self.pos;
    }

    fn ensure(self: *const @This(), len: usize) !void {
        if (len > self.remaining()) return error.InvalidFormat;
    }

    fn readU8(self: *@This()) !u8 {
        try self.ensure(1);
        const value = self.data[self.pos];
        self.pos += 1;
        return value;
    }

    fn readBool(self: *@This()) !void {
        switch (try self.readU8()) {
            0, 1 => {},
            else => return error.InvalidSchema,
        }
    }

    fn readU32(self: *@This()) !u32 {
        try self.ensure(4);
        const value = std.mem.readInt(u32, self.data[self.pos..][0..4], .little);
        self.pos += 4;
        return value;
    }

    fn readU64(self: *@This()) !void {
        try self.ensure(8);
        self.pos += 8;
    }

    fn readStr(self: *@This()) !void {
        const len = try self.readU32();
        try self.ensure(len);
        self.pos += len;
    }

    fn readOptStr(self: *@This()) !void {
        switch (try self.readU8()) {
            0 => {},
            1 => try self.readStr(),
            else => return error.InvalidSchema,
        }
    }

    fn ensureCount(self: *const @This(), count: u32, minimum_encoded_size: usize) !void {
        if (@as(usize, count) > self.remaining() / minimum_encoded_size) return error.InvalidFormat;
    }

    fn finish(self: *const @This()) !void {
        if (self.pos != self.data.len) return error.InvalidFormat;
    }
};

/// Validate the complete ASCH frame without allocating a runtime schema.
pub fn validateSerializedSchema(data: []const u8) !void {
    var cursor: SchemaValidationCursor = .{ .data = data };
    try cursor.ensure(4);
    if (!std.mem.eql(u8, data[0..4], "ASCH")) return error.InvalidFormat;
    cursor.pos = 4;

    const format_version = try cursor.readU32();
    if (format_version < 1 or format_version > storage_format_version) return error.UnsupportedVersion;
    _ = try cursor.readU32(); // logical schema version
    try cursor.readStr(); // default type
    try cursor.readU64(); // TTL duration
    try cursor.readStr(); // TTL field
    try cursor.readBool(); // enforce types

    const template_count = try cursor.readU32();
    const minimum_template_size: usize = 4 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 4 +
        @as(usize, @intFromBool(format_version >= 7)) * 3 +
        @as(usize, @intFromBool(format_version >= 9)) +
        @as(usize, @intFromBool(format_version >= 11));
    try cursor.ensureCount(template_count, minimum_template_size);
    for (0..template_count) |_| {
        try cursor.readStr();
        try cursor.readOptStr();
        if (format_version >= 7) try cursor.readOptStr();
        try cursor.readOptStr();
        if (format_version >= 7) try cursor.readOptStr();
        if (format_version >= 7) try cursor.readOptStr();
        if ((try cursor.readU8()) >= std.meta.fieldNames(AntflyType).len) return error.InvalidSchema;
        try cursor.readBool();
        try cursor.readBool();
        try cursor.readBool();
        if (format_version >= 9) try cursor.readBool();
        if (format_version >= 11 and (try cursor.readU8()) >= std.meta.fieldNames(MissingNullPolicy).len)
            return error.InvalidSchema;
        try cursor.readBool();
        try cursor.readStr();
    }

    if (format_version >= 12) {
        const declared_count = try cursor.readU32();
        try cursor.ensureCount(declared_count, 15);
        for (0..declared_count) |_| {
            try cursor.readStr();
            if ((try cursor.readU8()) >= std.meta.fieldNames(AntflyType).len) return error.InvalidSchema;
            inline for (0..4) |_| try cursor.readBool();
            if ((try cursor.readU8()) >= std.meta.fieldNames(MissingNullPolicy).len) return error.InvalidSchema;
            try cursor.readBool();
            try cursor.readStr();
        }

        const exact_count = try cursor.readU32();
        try cursor.ensureCount(exact_count, 19);
        for (0..exact_count) |_| {
            try cursor.readStr();
            try cursor.readStr();
            if ((try cursor.readU8()) >= std.meta.fieldNames(AntflyType).len) return error.InvalidSchema;
            inline for (0..4) |_| try cursor.readBool();
            if ((try cursor.readU8()) >= std.meta.fieldNames(MissingNullPolicy).len) return error.InvalidSchema;
            try cursor.readBool();
            try cursor.readStr();
        }
    }

    if (format_version >= 2) {
        const document_count = try cursor.readU32();
        var minimum_document_size: usize = 8;
        if (format_version >= 3) minimum_document_size += 4;
        if (format_version >= 6) minimum_document_size += 4;
        if (format_version >= 8) minimum_document_size += 4;
        if (format_version >= 14) minimum_document_size += 8;
        try cursor.ensureCount(document_count, minimum_document_size);
        for (0..document_count) |_| {
            try cursor.readStr();
            const field_count = try cursor.readU32();
            try cursor.ensureCount(field_count, 13);
            for (0..field_count) |_| {
                try cursor.readStr();
                try cursor.readStr();
                try cursor.readStr();
                try cursor.readBool();
            }
            if (format_version >= 3) {
                const rule_count = try cursor.readU32();
                const minimum_rule_size: usize = 8 +
                    @as(usize, @intFromBool(format_version >= 4)) * 4 +
                    @as(usize, @intFromBool(format_version >= 5));
                try cursor.ensureCount(rule_count, minimum_rule_size);
                for (0..rule_count) |_| {
                    try cursor.readStr();
                    if (format_version >= 5) try cursor.readOptStr();
                    if (format_version >= 4) try cursor.readStr();
                    const variant_count = try cursor.readU32();
                    try cursor.ensureCount(variant_count, 9);
                    for (0..variant_count) |_| {
                        try cursor.readStr();
                        try cursor.readStr();
                        try cursor.readBool();
                    }
                }
            }
            if (format_version >= 6) {
                const open_path_count = try cursor.readU32();
                try cursor.ensureCount(open_path_count, 4);
                for (0..open_path_count) |_| try cursor.readStr();
            }
            if (format_version >= 8) {
                const infer_path_count = try cursor.readU32();
                try cursor.ensureCount(infer_path_count, 4);
                for (0..infer_path_count) |_| try cursor.readStr();
            }
            if (format_version >= 14) {
                const declared_path_count = try cursor.readU32();
                try cursor.ensureCount(declared_path_count, 4);
                for (0..declared_path_count) |_| try cursor.readStr();
                const unindexed_path_count = try cursor.readU32();
                try cursor.ensureCount(unindexed_path_count, 4);
                for (0..unindexed_path_count) |_| try cursor.readStr();
            }
        }
    }

    if (format_version >= 10) {
        const sort_count = try cursor.readU32();
        try cursor.ensureCount(sort_count, 5);
        for (0..sort_count) |_| {
            try cursor.readStr();
            try cursor.readBool();
        }
    }

    if (format_version >= 13) {
        switch (try cursor.readU8()) {
            @backingInt(StorageMode.document), @backingInt(StorageMode.relational) => {},
            else => return error.InvalidSchema,
        }
        try cursor.readBool(); // immutable public-validation provenance
        const column_count = try cursor.readU32();
        try cursor.ensureCount(column_count, if (format_version >= 39) 23 else if (format_version >= 23) 15 else if (format_version >= 16) 14 else 13);
        for (0..column_count) |_| {
            try cursor.readStr();
            try cursor.readStr();
            const column_tag = try cursor.readU8();
            if (column_tag >= std.meta.fieldNames(RelationalColumnType).len) return error.InvalidSchema;
            if (column_tag == @backingInt(RelationalColumnType.sql_array) and format_version < 17) return error.UnsupportedVersion;
            if (column_tag == @backingInt(RelationalColumnType.numeric) and format_version < 20) return error.UnsupportedVersion;
            if (column_tag >= @backingInt(RelationalColumnType.numrange) and format_version < 35) return error.UnsupportedVersion;
            if (column_tag == @backingInt(RelationalColumnType.enumeration) and format_version < 39) return error.UnsupportedVersion;
            try cursor.readBool();
            try cursor.readBool();
            try cursor.readBool();
            if ((try cursor.readU8()) >= std.meta.fieldNames(RelationalJsonKind).len) return error.InvalidSchema;
            if (format_version >= 16) {
                const sql_tag = try cursor.readU8();
                if (sql_tag > std.meta.fieldNames(@import("../common/sql_builtin_type.zig").Type).len) return error.InvalidSchema;
                if (sql_tag == @backingInt(@import("../common/sql_builtin_type.zig").Type.numeric) + 1 and format_version < 20) return error.UnsupportedVersion;
                if (column_tag == @backingInt(RelationalColumnType.sql_array) and sql_tag == @backingInt(@import("../common/sql_builtin_type.zig").Type.jsonb) + 1 and format_version < 31) return error.UnsupportedVersion;
            }
            if (format_version >= 23) {
                const present = try cursor.readU8();
                if (present > 1) return error.InvalidSchema;
                if (present == 1) {
                    try cursor.ensure(4);
                    const modifier: @import("../common/sql_builtin_type.zig").NumericModifier = .{
                        .precision = std.mem.readInt(u16, data[cursor.pos..][0..2], .little),
                        .scale = std.mem.readInt(i16, data[cursor.pos + 2 ..][0..2], .little),
                    };
                    modifier.validate() catch return error.InvalidSchema;
                    cursor.pos += 4;
                }
            }
            if (format_version >= 39) {
                try cursor.ensure(8);
                cursor.pos += 8;
            }
        }
    }
    if (format_version >= 15) {
        if (try cursor.readU8() > 1) return error.InvalidSchema;
        if (data[cursor.pos - 1] == 1) try cursor.readStr();
    }
    if (format_version >= 18) try cursor.readBool();
    if (format_version >= 19) try cursor.readBool();
    if (format_version >= 21) try cursor.readBool();
    if (format_version >= 22) try cursor.readBool();
    if (format_version >= 23) try cursor.readBool();
    if (format_version >= 24) try cursor.readBool();
    if (format_version >= 25) try cursor.readBool();
    if (format_version >= 26) try cursor.readBool();
    if (format_version >= 27) try cursor.readBool();
    if (format_version >= 28) try cursor.readBool();
    if (format_version >= 29) try cursor.readBool();
    if (format_version >= 30) try cursor.readBool();
    if (format_version >= 31) try cursor.readBool();
    if (format_version >= 32) try cursor.readBool();
    if (format_version >= 33) try cursor.readBool();
    if (format_version >= 34) try cursor.readBool();
    if (format_version >= 35) try cursor.readBool();
    if (format_version >= 36) try cursor.readBool();
    if (format_version >= 37) try cursor.readBool();
    if (format_version >= 38) try cursor.readBool();
    if (format_version >= 40) try cursor.readBool();
    if (format_version >= 42) try cursor.readBool();
    if (format_version >= 39) {
        const count = try cursor.readU32();
        if (count > 4096) return error.InvalidSchema;
        const registry_start = cursor.pos;
        try cursor.ensureCount(count, 4);
        for (0..count) |_| {
            const start = cursor.pos;
            try cursor.readStr();
            if (cursor.pos - start - 4 > named_types.max_encoded_bytes or cursor.pos - registry_start > max_named_type_bytes) return error.InvalidSchema;
        }
    }
    try cursor.finish();
}

/// O(log n) lookup against the canonical schema-owned type directory.
pub fn namedType(schema: TableSchema, id: u64) ?*const named_types.Record {
    var lower: usize = 0;
    var upper = schema.named_types.len;
    while (lower < upper) {
        const middle = lower + (upper - lower) / 2;
        const record = &schema.named_types[middle];
        if (record.identity.id == id) return record;
        if (record.identity.id < id) lower = middle + 1 else upper = middle;
    }
    return null;
}

/// Resolve only the immutable physical base. Domain rules and SQL provenance
/// remain the prepared row validator's responsibility, not the byte codec's.
pub fn namedTypeBase(table: TableSchema, id: u64) !RelationalColumn {
    var record = namedType(table, id) orelse return error.InvalidSchema;
    for (0..65) |depth| {
        try record.validateHeader();
        switch (record.definition) {
            .labels => return .{ .name = "value", .path = "value", .column_type = .enumeration, .allows_null = true, .named_type_id = record.identity.id },
            .domain => |definition| {
                if (depth == 64) return error.InvalidSchema;
                switch (definition.base) {
                    .builtin => |kind| return builtinTypeColumn(kind, definition.numeric_modifier),
                    .named => |reference| {
                        record = namedType(table, reference.id) orelse return error.InvalidSchema;
                        if (record.identity.generation != reference.generation or !std.mem.eql(u8, &record.identity.origin_id, &reference.origin_id)) return error.InvalidSchema;
                    },
                }
            },
        }
    }
    return error.InvalidSchema;
}

pub fn namedEnumBaseRecord(table: TableSchema, id: u64) !*const named_types.Record {
    const base = try namedTypeBase(table, id);
    if (base.column_type != .enumeration) return error.InvalidSchema;
    return namedType(table, base.named_type_id orelse return error.InvalidSchema) orelse error.InvalidSchema;
}

/// Physical projections do not re-coerce a domain. They retain its identity
/// and exact immutable base, while logical rule changes belong to activation.
pub fn sameNamedPhysicalType(previous: TableSchema, next: TableSchema, id: u64, require_superset: bool) !bool {
    const before = namedType(previous, id) orelse return error.InvalidSchema;
    const after = namedType(next, id) orelse return error.InvalidSchema;
    if (std.meta.activeTag(before.definition) != std.meta.activeTag(after.definition) or !std.mem.eql(u8, &before.identity.origin_id, &after.identity.origin_id)) return false;
    const left = try namedTypeBase(previous, id);
    const right = try namedTypeBase(next, id);
    if (left.column_type != right.column_type or left.sql_element_type != right.sql_element_type or
        !@import("../common/sql_builtin_type.zig").NumericModifier.eql(left.numeric_modifier, right.numeric_modifier)) return false;
    if (left.column_type == .enumeration) {
        const old = try namedEnumBaseRecord(previous, id);
        const current = try namedEnumBaseRecord(next, id);
        if (!old.sameValueDomain(current.*)) return false;
        if (require_superset and old.definition.labels.len > current.definition.labels.len) return false;
    }
    return true;
}

pub fn builtinTypeColumn(kind: @import("../common/sql_builtin_type.zig").Type, modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier) RelationalColumn {
    return .{
        .name = "value",
        .path = "value",
        .allows_null = true,
        .column_type = switch (kind) {
            .text, .uuid => .string,
            .int16, .int32, .int64 => .integer,
            .float32, .float64 => .number,
            .numeric => .numeric,
            .boolean => .boolean,
            .jsonb => .json,
        },
        .sql_element_type = kind,
        .numeric_modifier = modifier,
        .is_json = kind == .jsonb,
        .json_kind = if (kind == .jsonb) .any else .none,
    };
}

fn validateRelationalSchema(alloc: Allocator, schema: TableSchema) !void {
    if (schema.named_types.len > 4096) return error.InvalidSchema;
    if (schema.named_types.len != 0 and (schema.storage_mode != .relational or !schema.requires_public_schema)) return error.InvalidSchema;
    var origins = std.AutoHashMapUnmanaged([16]u8, void).empty;
    defer origins.deinit(alloc);
    var previous_id: u64 = 0;
    var registry_bytes: usize = 0;
    for (schema.named_types) |record| {
        try record.validate(alloc);
        if (record.definition == .labels) {
            for (record.definition.labels) |label| {
                registry_bytes = std.math.add(usize, registry_bytes, label.text.len + label.order_key.len) catch return error.InvalidSchema;
                if (registry_bytes > max_named_type_bytes) return error.InvalidSchema;
            }
        } else {
            const bytes = try record.encode(alloc);
            defer alloc.free(bytes);
            registry_bytes = std.math.add(usize, registry_bytes, bytes.len) catch return error.InvalidSchema;
            if (registry_bytes > max_named_type_bytes) return error.InvalidSchema;
        }
        if (record.identity.id <= previous_id) return error.InvalidSchema;
        previous_id = record.identity.id;
        if ((try origins.getOrPut(alloc, record.identity.origin_id)).found_existing) return error.InvalidSchema;
    }
    const domain_values = @import("../schema/domain_value.zig");
    var domains: ?domain_values.Registry = null;
    defer if (domains) |*registry| registry.deinit();
    for (schema.named_types) |record| if (record.definition == .domain) {
        domains = domain_values.Registry.init(alloc, schema.named_types) catch |err| return if (err == error.OutOfMemory) err else error.InvalidSchema;
        break;
    };
    for (schema.relational_columns) |column| {
        if (column.named_type_id) |id| {
            const record = namedType(schema, id) orelse return error.InvalidSchema;
            if (record.definition == .domain) {
                const base = (domains orelse return error.InvalidSchema).byId(id).?.executable.?.domain.column;
                if (column.column_type != base.column_type or column.sql_element_type != base.sql_element_type or
                    !@import("../common/sql_builtin_type.zig").NumericModifier.eql(column.numeric_modifier, base.numeric_modifier) or
                    column.is_json != base.is_json or column.json_kind != base.json_kind) return error.InvalidSchema;
            } else if (column.column_type != .enumeration or column.sql_element_type != null or column.numeric_modifier != null or column.is_json or column.json_kind != .none) return error.InvalidSchema;
        } else if (column.column_type == .enumeration) return error.InvalidSchema;
    }
    if (schema.requires_document_expressions and (schema.storage_mode != .document or !schema.requires_public_schema)) return error.InvalidSchema;
    const expressions_authorized = schema.requires_public_schema and (schema.storage_mode == .relational or schema.requires_document_expressions);
    if (schema.requires_enum_expressions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_string_lengths and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_sequence_defaults and (schema.storage_mode != .relational or !schema.requires_public_schema)) return error.InvalidSchema;
    if (schema.requires_jsonb_array_display and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_deferred_constraints and (schema.storage_mode != .relational or !schema.requires_public_schema)) return error.InvalidSchema;
    if (schema.requires_uuid_defaults and (schema.storage_mode != .relational or !schema.requires_public_schema)) return error.InvalidSchema;
    if (schema.requires_temporal_keys and (schema.storage_mode != .relational or !schema.requires_public_schema)) return error.InvalidSchema;
    if (schema.requires_range_expressions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_clock_defaults and (schema.storage_mode != .relational or !schema.requires_public_schema)) return error.InvalidSchema;
    if (schema.requires_json_expressions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_jsonb_display and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_numeric_functions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_text_expressions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_constant_index_predicates and (schema.storage_mode != .relational or !schema.requires_public_schema)) return error.InvalidSchema;
    if (schema.requires_array_constructors and !schema.requires_array_expressions) return error.InvalidSchema;
    if (schema.requires_array_expressions and !expressions_authorized)
        return error.InvalidSchema;
    if (schema.requires_numeric_modifiers and !expressions_authorized)
        return error.InvalidSchema;
    for (schema.relational_columns) |column| if (column.numeric_modifier) |modifier| {
        if (!schema.requires_numeric_modifiers or column.sql_element_type != .numeric or
            (column.column_type != .numeric and column.column_type != .sql_array)) return error.InvalidSchema;
        modifier.validate() catch return error.InvalidSchema;
    };
    for (schema.relational_columns) |column| if (@import("../sql/range/value.zig").kindFromType(column.column_type) != null) {
        if (schema.storage_mode != .relational or !schema.requires_public_schema or column.is_json or column.json_kind != .none or column.sql_element_type != null)
            return error.InvalidSchema;
    };
    for (schema.relational_columns) |column| if (column.column_type == .numeric) {
        if ((!expressions_authorized and schema.storage_mode != .relational) or column.sql_element_type != .numeric or column.is_json or column.json_kind != .none)
            return error.InvalidSchema;
    };
    if (schema.requires_typed_expressions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_predicate_expressions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_exact_numeric_expressions and !expressions_authorized) return error.InvalidSchema;
    if (schema.requires_exact_numeric_validation) {
        if (!expressions_authorized) return error.InvalidSchema;
        var scalar_numeric = false;
        for (schema.relational_columns) |column| if (column.column_type == .numeric) {
            scalar_numeric = true;
            break;
        };
        if (!scalar_numeric) return error.InvalidSchema;
    }
    for (schema.relational_columns) |column| if (column.column_type == .sql_array) {
        if ((!expressions_authorized and schema.storage_mode != .relational) or column.sql_element_type == null or column.is_json or column.json_kind != .none)
            return error.InvalidSchema;
    };
    for (schema.relational_columns) |column| if (column.sql_element_type) |kind| {
        if (column.column_type == .sql_array) continue;
        const physical: RelationalColumnType = switch (kind) {
            .text, .uuid => .string,
            .int16, .int32, .int64 => .integer,
            .float32, .float64 => .number,
            .boolean => .boolean,
            .jsonb => .json,
            .numeric => .numeric,
        };
        if (column.column_type != physical) return error.InvalidSchema;
    };
    // Document-mode schemas retain derived column capability metadata for
    // planning, but only relational mode uses this catalog as the physical row
    // contract and therefore requires uniqueness/encoding invariants.
    if (schema.storage_mode == .document) return;

    var names = std.StringHashMapUnmanaged(void).empty;
    defer names.deinit(alloc);
    var paths = std.StringHashMapUnmanaged(void).empty;
    defer paths.deinit(alloc);
    const capacity = std.math.cast(u32, schema.relational_columns.len) orelse return error.InvalidSchema;
    try names.ensureTotalCapacity(alloc, capacity);
    try paths.ensureTotalCapacity(alloc, capacity);

    for (schema.relational_columns) |column| {
        if (column.name.len == 0 or column.path.len == 0 or
            !std.unicode.utf8ValidateSlice(column.name) or
            !std.unicode.utf8ValidateSlice(column.path)) return error.InvalidSchema;
        if ((column.column_type == .json) != column.is_json) return error.InvalidSchema;
        if (column.is_json != (column.json_kind != .none)) return error.InvalidSchema;
        if ((try names.getOrPut(alloc, column.name)).found_existing) return error.InvalidSchema;
        if ((try paths.getOrPut(alloc, column.path)).found_existing) return error.InvalidSchema;
    }
}

/// Free a schema returned by deserializeSchema.
pub fn freeSchema(alloc: Allocator, s: TableSchema) void {
    for (s.named_types) |record| {
        var owned = record;
        owned.deinitOwned(alloc);
    }
    if (s.named_types.len != 0) alloc.free(s.named_types);
    if (s.external_base_source) |source| {
        var owned = source;
        owned.deinit(alloc);
    }
    alloc.free(s.default_type);
    alloc.free(s.ttl_field);
    for (s.exact_fields) |field| {
        alloc.free(field.source_field);
        alloc.free(field.field);
        alloc.free(field.mapping.analyzer);
    }
    if (s.exact_fields.len > 0) alloc.free(s.exact_fields);
    for (s.dynamic_templates) |t| {
        alloc.free(t.name);
        if (t.match_pattern) |p| alloc.free(p);
        if (t.unmatch_pattern) |p| alloc.free(p);
        if (t.path_match) |p| alloc.free(p);
        if (t.path_unmatch) |p| alloc.free(p);
        if (t.match_mapping_type) |p| alloc.free(p);
        alloc.free(t.mapping.analyzer);
    }
    if (s.dynamic_templates.len > 0) alloc.free(s.dynamic_templates);
    for (s.declared_fields) |field| {
        alloc.free(field.field);
        alloc.free(field.mapping.analyzer);
    }
    if (s.declared_fields.len > 0) alloc.free(s.declared_fields);
    freeFullTextDocuments(alloc, s.full_text_documents);
    for (s.relational_columns) |column| {
        alloc.free(column.name);
        alloc.free(column.path);
    }
    if (s.relational_columns.len > 0) alloc.free(s.relational_columns);
    for (s.index_sort) |field| alloc.free(field.field);
    if (s.index_sort.len > 0) alloc.free(s.index_sort);
}

fn freeFullTextRule(alloc: Allocator, rule: FullTextDynamicRule) void {
    alloc.free(rule.parent_path);
    if (rule.segment_pattern) |pattern| alloc.free(pattern);
    alloc.free(rule.relative_path);
    for (rule.variants) |variant| {
        alloc.free(variant.suffix);
        alloc.free(variant.analyzer);
    }
    if (rule.variants.len > 0) alloc.free(rule.variants);
}

fn freeFullTextDocument(alloc: Allocator, doc: FullTextDocument) void {
    alloc.free(doc.name);
    if (doc.physical_exact_fields) |fields| {
        for (fields) |field| {
            alloc.free(field.source_field);
            alloc.free(field.field);
            alloc.free(field.mapping.analyzer);
        }
        if (fields.len != 0) alloc.free(fields);
    }
    for (doc.fields) |field| {
        alloc.free(field.path);
        alloc.free(field.emitted_name);
        alloc.free(field.analyzer);
    }
    if (doc.fields.len > 0) alloc.free(doc.fields);
    for (doc.dynamic_rules) |rule| freeFullTextRule(alloc, rule);
    if (doc.dynamic_rules.len > 0) alloc.free(doc.dynamic_rules);
    freeOwnedPaths(alloc, doc.open_dynamic_paths);
    freeOwnedPaths(alloc, doc.infer_type_dynamic_paths);
    freeOwnedPaths(alloc, doc.declared_paths);
    freeOwnedPaths(alloc, doc.unindexed_paths);
}

fn freeFullTextDocuments(alloc: Allocator, documents: []const FullTextDocument) void {
    for (documents) |doc| freeFullTextDocument(alloc, doc);
    if (documents.len > 0) alloc.free(documents);
}

/// Completed children transfer to their parent immediately. The parent then
/// owns cleanup if a later child fails; partially built children stay local.
fn readFullTextRule(alloc: Allocator, data: []const u8, pos: *usize, version: u32) !FullTextDynamicRule {
    var rule: FullTextDynamicRule = .{ .parent_path = try alloc.dupe(u8, readStr(data, pos)) };
    errdefer freeFullTextRule(alloc, rule);
    const has_pattern = if (version >= 5) data[pos.*] == 1 else false;
    if (version >= 5) pos.* += 1;
    if (has_pattern) rule.segment_pattern = try alloc.dupe(u8, readStr(data, pos));
    rule.relative_path = if (version >= 4) try alloc.dupe(u8, readStr(data, pos)) else try alloc.dupe(u8, "");
    rule.variants = variants: {
        const count = readU32(data, pos);
        const variants = try alloc.alloc(FullTextDynamicVariant, count);
        var initialized: usize = 0;
        errdefer {
            for (variants[0..initialized]) |variant| {
                alloc.free(variant.suffix);
                alloc.free(variant.analyzer);
            }
            alloc.free(variants);
        }
        for (variants) |*variant| {
            const suffix = try alloc.dupe(u8, readStr(data, pos));
            errdefer alloc.free(suffix);
            const analyzer = try alloc.dupe(u8, readStr(data, pos));
            variant.* = .{ .suffix = suffix, .analyzer = analyzer, .include_in_all = data[pos.*] == 1 };
            pos.* += 1;
            initialized += 1;
        }
        break :variants variants;
    };
    return rule;
}

fn readFullTextDocument(alloc: Allocator, data: []const u8, pos: *usize, version: u32) !FullTextDocument {
    var doc: FullTextDocument = .{ .name = try alloc.dupe(u8, readStr(data, pos)) };
    errdefer freeFullTextDocument(alloc, doc);
    doc.fields = fields: {
        const count = readU32(data, pos);
        const fields = try alloc.alloc(FullTextField, count);
        var initialized: usize = 0;
        errdefer {
            for (fields[0..initialized]) |field| {
                alloc.free(field.path);
                alloc.free(field.emitted_name);
                alloc.free(field.analyzer);
            }
            alloc.free(fields);
        }
        for (fields) |*field| {
            const path = try alloc.dupe(u8, readStr(data, pos));
            errdefer alloc.free(path);
            const emitted_name = try alloc.dupe(u8, readStr(data, pos));
            errdefer alloc.free(emitted_name);
            const analyzer = try alloc.dupe(u8, readStr(data, pos));
            field.* = .{ .path = path, .emitted_name = emitted_name, .analyzer = analyzer, .include_in_all = data[pos.*] == 1 };
            pos.* += 1;
            initialized += 1;
        }
        break :fields fields;
    };
    if (version >= 3) doc.dynamic_rules = rules: {
        const count = readU32(data, pos);
        const rules = try alloc.alloc(FullTextDynamicRule, count);
        var initialized: usize = 0;
        errdefer {
            for (rules[0..initialized]) |rule| freeFullTextRule(alloc, rule);
            alloc.free(rules);
        }
        for (rules) |*rule| {
            rule.* = try readFullTextRule(alloc, data, pos, version);
            initialized += 1;
        }
        break :rules rules;
    };
    if (version >= 6) doc.open_dynamic_paths = try readOwnedPaths(alloc, data, pos);
    if (version >= 8) doc.infer_type_dynamic_paths = try readOwnedPaths(alloc, data, pos);
    if (version >= 14) {
        doc.declared_paths = try readOwnedPaths(alloc, data, pos);
        doc.unindexed_paths = try readOwnedPaths(alloc, data, pos);
    }
    return doc;
}

fn readOwnedPaths(alloc: Allocator, data: []const u8, pos: *usize) ![]const []const u8 {
    const count = readU32(data, pos);
    if (count == 0) return &.{};
    const paths = try alloc.alloc([]const u8, count);
    var initialized: usize = 0;
    errdefer {
        for (paths[0..initialized]) |path| alloc.free(path);
        alloc.free(paths);
    }
    for (paths) |*path| {
        path.* = try alloc.dupe(u8, readStr(data, pos));
        initialized += 1;
    }
    return paths;
}

pub fn freeOwnedPaths(alloc: Allocator, paths: []const []const u8) void {
    for (paths) |path| alloc.free(path);
    if (paths.len > 0) alloc.free(paths);
}

/// Save a schema to DocStore. Returns whether durable state changed.
pub fn saveSchema(store: anytype, alloc: Allocator, schema: TableSchema) !bool {
    return try saveSchemaWithMetadata(store, alloc, schema, &.{}, &.{});
}

/// Save the runtime schema and caller-owned metadata in one store transaction.
///
/// The extra writes/deletes are deliberately part of the same transaction as
/// the active and versioned runtime schema keys. Public schema validators and
/// other schema-generation metadata must never become observable from a
/// different durable generation than the physical schema they describe.
pub fn saveSchemaWithMetadata(
    store: anytype,
    alloc: Allocator,
    schema: TableSchema,
    metadata_writes: []const docstore.KVPair,
    metadata_deletes: []const []const u8,
) !bool {
    const data = try serializeSchema(alloc, schema);
    defer alloc.free(data);
    return try saveEncodedSchemaWithMetadata(
        store,
        alloc,
        schema.version,
        data,
        metadata_writes,
        metadata_deletes,
    );
}

/// Commit a schema which was serialized and validated before entering the
/// caller's mutation fence. Runtime schema bytes begin with format and logical
/// version u32 values, so immutable-version checks need no deserialization.
pub fn saveEncodedSchemaWithMetadata(
    store: anytype,
    alloc: Allocator,
    schema_version: u32,
    data: []const u8,
    metadata_writes: []const docstore.KVPair,
    metadata_deletes: []const []const u8,
) !bool {
    return saveEncodedSchemaWithMetadataAndStage(store, alloc, schema_version, data, metadata_writes, metadata_deletes, null);
}

/// A prepared participant may CAS/stage schema-dependent metadata after the
/// schema puts, but before the SAME transaction commits. The caller publishes
/// its already-compiled runtime state only after this function succeeds.
/// Prove an idempotent metadata installation without acquiring write authority.
/// A participant must expose the same effects without its mutation gate. The
/// adapter stops at the first differing effect, so it never needs an overlay.
pub fn encodedSchemaMetadataUnchanged(
    store: anytype,
    alloc: Allocator,
    schema_version: u32,
    data: []const u8,
    metadata_writes: []const docstore.KVPair,
    metadata_deletes: []const []const u8,
    participant: anytype,
) !bool {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    var probe = try runtime.store.beginRead();
    defer probe.abort();
    const Compare = struct {
        probe: *@TypeOf(probe),

        pub fn get(self: @This(), key: []const u8) ![]const u8 {
            return self.probe.get(key);
        }
        pub fn openCursor(self: @This()) !backend_erased.Cursor {
            return self.probe.openCursor();
        }
        pub fn put(self: @This(), key: []const u8, value: []const u8) !void {
            const existing = self.get(key) catch |err| switch (err) {
                error.NotFound => return error.SchemaMetadataChanged,
                else => return err,
            };
            if (!std.mem.eql(u8, existing, value)) return error.SchemaMetadataChanged;
        }
        pub fn delete(self: @This(), key: []const u8) !void {
            _ = self.get(key) catch |err| switch (err) {
                error.NotFound => return,
                else => return err,
            };
            return error.SchemaMetadataChanged;
        }
        fn compare(self: *@This(), version: u32, encoded: []const u8, writes: []const docstore.KVPair, deletes: []const []const u8, stage: @TypeOf(participant), allocator: Allocator) !void {
            try self.put(schema_key, encoded);
            const version_key = try schemaVersionKeyAlloc(allocator, version);
            defer allocator.free(version_key);
            try self.put(version_key, encoded);
            for (writes) |write| try self.put(write.key, write.value);
            for (deletes) |key| try self.delete(key);
            try stage.stageChanges(self);
        }
    };
    var comparison = Compare{ .probe = &probe };
    comparison.compare(schema_version, data, metadata_writes, metadata_deletes, participant, alloc) catch |err| switch (err) {
        error.SchemaMetadataChanged => return false,
        else => return err,
    };
    return true;
}

/// Optional validateBefore(txn) observes the durable predecessor inside the
/// SAME write transaction, before schema/metadata puts or deletes. stage(txn)
/// then observes the proposed schema and stages dependent effects. Both are
/// fallible; every failure aborts all effects, including version-history puts.
/// Runtime publication remains the caller's non-fallible post-commit step.
pub fn saveEncodedSchemaWithMetadataAndStage(
    store: anytype,
    alloc: Allocator,
    schema_version: u32,
    data: []const u8,
    metadata_writes: []const docstore.KVPair,
    metadata_deletes: []const []const u8,
    participant: anytype,
) !bool {
    if (data.len < 12 or !std.mem.eql(u8, data[0..4], "ASCH") or
        std.mem.readInt(u32, data[8..12], .little) != schema_version)
        return error.InvalidSchema;
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    const versioned_key = try schemaVersionKeyAlloc(alloc, schema_version);
    defer alloc.free(versioned_key);
    var previous_version: ?u32 = null;
    var previous_versioned_data: ?[]u8 = null;
    defer if (previous_versioned_data) |encoded| alloc.free(encoded);
    const schema_changed = changed_blk: {
        var probe = try runtime.store.beginProbe();
        defer probe.abort();
        const previous_data = probe.get(schema_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        // Reopening an unchanged epoch with a newer serializer must not rewrite
        // either its active or historical bytes. Other metadata can still be
        // committed below, including an identical public-validator backfill.
        const changed = if (previous_data) |loaded| !try encodedSchemasEqual(alloc, loaded, data) else true;
        if (!changed) break :changed_blk false;

        if (previous_data) |loaded| {
            if (loaded.len < 12 or !std.mem.eql(u8, loaded[0..4], "ASCH")) return error.InvalidSchema;
            previous_version = std.mem.readInt(u32, loaded[8..12], .little);
            if (schema_version < previous_version.?) return error.SchemaVersionRegression;
        }
        const existing_version = probe.get(versioned_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (existing_version) |existing|
            if (!std.mem.eql(u8, existing, data)) return error.ImmutableSchemaVersionConflict;

        if (previous_data) |loaded| if (previous_version.? != schema_version) {
            const previous_versioned_key = try schemaVersionKeyAlloc(alloc, previous_version.?);
            defer alloc.free(previous_versioned_key);
            const existing_previous = probe.get(previous_versioned_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (existing_previous == null) previous_versioned_data = try alloc.dupe(u8, loaded);
        };
        break :changed_blk true;
    };
    if (comptime @TypeOf(participant) == @TypeOf(null)) {
        if (!schema_changed and metadata_writes.len == 0 and metadata_deletes.len == 0) return false;
    }

    var txn = try runtime.store.beginWrite();
    errdefer txn.abort();
    if (comptime @TypeOf(participant) != @TypeOf(null)) {
        const Participant = switch (@typeInfo(@TypeOf(participant))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(participant),
        };
        if (comptime @hasDecl(Participant, "validateBefore")) try participant.validateBefore(&txn);
    }
    if (schema_changed) {
        if (previous_versioned_data) |encoded| {
            const previous_versioned_key = try schemaVersionKeyAlloc(alloc, previous_version.?);
            defer alloc.free(previous_versioned_key);
            try txn.put(previous_versioned_key, encoded);
        }
        try txn.put(schema_key, data);
        try txn.put(versioned_key, data);
    }
    for (metadata_writes) |write| try txn.put(write.key, write.value);
    for (metadata_deletes) |key| txn.delete(key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    if (comptime @TypeOf(participant) != @TypeOf(null)) _ = try participant.stage(&txn);
    try txn.commit();
    return schema_changed;
}

/// Load a schema from DocStore. Returns null if no schema exists.
pub fn loadSchema(store: anytype, alloc: Allocator) !?TableSchema {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginProbe();
    defer txn.abort();
    const raw = txn.get(schema_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    const data = try alloc.dupe(u8, raw);
    defer alloc.free(data);
    const public_json = txn.get("\x00\x00__metadata__:schema_json") catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    return try deserializeStoredSchema(alloc, data, public_json);
}

pub fn loadSchemaVersion(store: anytype, alloc: Allocator, version: u32) !?TableSchema {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginProbe();
    defer txn.abort();
    return loadSchemaVersionTxn(&txn, alloc, version);
}

pub fn loadSchemaVersionTxn(txn: anytype, alloc: Allocator, version: u32) !?TableSchema {
    const versioned_key = try schemaVersionKeyAlloc(alloc, version);
    defer alloc.free(versioned_key);
    const raw = txn.get(versioned_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    const data = try alloc.dupe(u8, raw);
    defer alloc.free(data);
    const public_key = try @import("../schema/mod.zig").versionedSchemaKeyAlloc(alloc, version);
    defer alloc.free(public_key);
    const public_json = txn.get(public_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    return try deserializeStoredSchema(alloc, data, public_json);
}

/// Load every immutable schema layout stored for row decoding. The returned
/// schemas and slice are owned by the caller. This is intentionally performed
/// once at open/publication time so row scans never perform metadata I/O.
pub fn loadSchemaHistory(store: anytype, alloc: Allocator) ![]TableSchema {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    const entries = try backend_scan.scanPrefixCurrent(alloc, &runtime.store, schema_version_prefix);
    defer backend_scan.freeResults(alloc, entries);
    const schemas = try alloc.alloc(TableSchema, entries.len);
    var seen = std.AutoHashMapUnmanaged(u32, void).empty;
    defer seen.deinit(alloc);
    var initialized: usize = 0;
    errdefer {
        for (schemas[0..initialized]) |schema| freeSchema(alloc, schema);
        alloc.free(schemas);
    }
    for (entries) |entry| {
        const key_version = (try schemaVersionFromKey(entry.key)) orelse continue;
        const schema = try deserializeSchema(alloc, entry.value);
        var schema_owned = true;
        errdefer if (schema_owned) freeSchema(alloc, schema);
        if (key_version != schema.version) return error.InvalidSchema;
        const inserted = try seen.getOrPut(alloc, schema.version);
        if (inserted.found_existing) return error.InvalidSchema;
        schemas[initialized] = schema;
        schema_owned = false;
        initialized += 1;
    }
    return try alloc.realloc(schemas, initialized);
}

pub fn freeSchemaHistory(alloc: Allocator, schemas: []TableSchema) void {
    for (schemas) |schema| freeSchema(alloc, schema);
    alloc.free(schemas);
}

pub fn copySchemas(source_store: anytype, dest_store: anytype, alloc: Allocator) !void {
    var source_runtime = try initRuntimeStore(alloc, source_store);
    defer source_runtime.deinit();
    var source_txn = try source_runtime.store.beginProbe();
    defer source_txn.abort();

    var dest_runtime = try initRuntimeStore(alloc, dest_store);
    defer dest_runtime.deinit();
    var dest_txn = try dest_runtime.store.beginWrite();
    errdefer dest_txn.abort();

    if (source_txn.get(schema_key)) |raw| {
        try dest_txn.put(schema_key, raw);
    } else |err| switch (err) {
        error.NotFound => {},
        else => return err,
    }

    const entries = try backend_scan.scanPrefixCurrent(alloc, &source_runtime.store, schema_version_prefix);
    defer backend_scan.freeResults(alloc, entries);
    for (entries) |entry| {
        const version = (try schemaVersionFromKey(entry.key)) orelse continue;
        const layout = try deserializeSchema(alloc, entry.value);
        defer freeSchema(alloc, layout);
        if (layout.version != version) return error.InvalidSchema;
        try dest_txn.put(entry.key, entry.value);
    }

    try dest_txn.commit();
}

const RuntimeStoreHandle = struct {
    store: backend_erased.Store,
    owned: bool,

    pub fn deinit(self: *@This()) void {
        if (self.owned) self.store.deinit();
    }
};

fn initRuntimeStore(alloc: Allocator, store: anytype) !RuntimeStoreHandle {
    const T = @TypeOf(store);
    if (T == backend_erased.Store) return .{ .store = store, .owned = false };
    if (T == *backend_erased.Store) return .{ .store = store.*, .owned = false };

    switch (@typeInfo(T)) {
        .pointer => |ptr| {
            if (@hasDecl(ptr.child, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
        else => {
            if (@hasDecl(T, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
    }
    return .{
        .store = try backend_erased.storeFrom(alloc, store),
        .owned = true,
    };
}

/// Decode only canonical immutable layout keys. Validation jobs own a
/// distinct durable family despite sharing the historical lexical prefix.
/// Unknown/malformed numeric aliases fail closed; job records are not layouts.
pub fn schemaVersionFromKey(key: []const u8) !?u32 {
    if (std.mem.startsWith(u8, key, schema_validation_job_prefix)) return null;
    if (!std.mem.startsWith(u8, key, schema_version_prefix)) return error.InvalidSchema;
    const suffix = key[schema_version_prefix.len..];
    if (suffix.len == 0 or suffix.len > 10 or (suffix.len > 1 and suffix[0] == '0')) return error.InvalidSchema;
    for (suffix) |byte| if (!std.ascii.isDigit(byte)) return error.InvalidSchema;
    return std.fmt.parseInt(u32, suffix, 10) catch return error.InvalidSchema;
}

pub fn schemaVersionKeyAlloc(alloc: Allocator, version: u32) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{d}", .{ schema_version_prefix, version });
}

// ============================================================================
// Field type resolution
// ============================================================================

/// Resolve the field type for a field/path using dynamic templates without a
/// runtime value. Templates using `match_mapping_type` will not match.
pub fn resolveFieldType(schema: TableSchema, field_name: []const u8) ?FieldMapping {
    return resolveFieldTypeForValue(schema, field_name, null);
}

/// Physical policy of a declared source. Dynamic templates are evaluated only
/// against dynamic runtime values, never as unconditional declaration policy.
pub fn declaredTextSourceDisabled(schema: TableSchema, path: []const u8) bool {
    const field = findExactField(schema.exact_fields, path) orelse return false;
    return std.mem.eql(u8, field.source_field, path) and !field.mapping.do_index;
}
/// Whole-document projections whose exclusions or named subfields differed
/// under the former table-wide policy. A semantic witness fences old postings.
pub fn hasCrossDocumentTextExclusions(schema: TableSchema) bool {
    for (schema.full_text_documents) |document| {
        const rules = document.physical_exact_fields orelse continue;
        // Undeclared values must not inherit another type's exact mapping,
        // including its root analyzer, exclusion or generated aliases.
        if (document.open_dynamic_paths.len != 0 or document.infer_type_dynamic_paths.len != 0 or document.dynamic_rules.len != 0 or schema.dynamic_templates.len != 0) {
            for (schema.exact_fields) |global| {
                if (!containsPath(document.declared_paths, global.source_field) and
                    !pathFallsUnderAnyPrefix(document.unindexed_paths, global.source_field) and
                    findExactField(rules, global.field) == null) return true;
            }
        }
        for (document.fields) |field| {
            var scoped = schema;
            scoped.exact_fields = rules;
            if (declaredTextSourceDisabled(schema, field.path) != declaredTextSourceDisabled(scoped, field.path)) return true;
            for (schema.exact_fields) |global| {
                if (!global.mapping.do_index or std.mem.eql(u8, global.field, global.source_field) or !std.mem.eql(u8, global.source_field, field.path)) continue;
                const rule = findExactField(rules, global.field) orelse return true;
                if (!rule.mapping.do_index or !std.mem.eql(u8, rule.source_field, global.source_field)) return true;
            }
        }
    }
    return false;
}
pub fn hasHistoricalDeclaredTextExclusions(schema: TableSchema) bool {
    for (schema.full_text_documents) |document| for (document.fields) |field| {
        if (declaredTextSourceDisabled(schema, field.path)) continue;
        if (resolveDeclaredFieldType(schema, field.path)) |mapping| if (!mapping.do_index) return true;
    };
    return false;
}

/// Only exact numeric fields bound to their own source path can use a
/// projection witness. Inferred and generated fields retain existing admission rules.
pub fn supportsNumericRangeCoverage(field: ExactField) bool {
    return field.mapping.field_type == .numeric and field.mapping.doc_values and
        std.mem.eql(u8, field.field, field.source_field) and
        field.field.len != 0 and field.field[0] != '/' and field.field[0] != '_';
}

pub fn hasNumericRangeCoverageMapping(schema: TableSchema, path: []const u8) bool {
    return supportsNumericRangeCoverage(findExactField(schema.exact_fields, path) orelse return false);
}

/// Resolve a declared mapping for a concrete field path without requiring a
/// sample value for `match_mapping_type`. Use this only for schema/config
/// validation paths that still require physical coverage before queryability.
pub fn resolveDeclaredFieldType(schema: TableSchema, path: []const u8) ?FieldMapping {
    if (findExactField(schema.exact_fields, path)) |field| return field.mapping;
    const field_name = fieldNameFromPath(path);
    for (schema.dynamic_templates) |tmpl| {
        if (dynamicTemplateMatchesDeclaredPath(tmpl, path, field_name)) return tmpl.mapping;
    }
    for (schema.declared_fields) |field| {
        if (std.mem.eql(u8, field.field, path)) return field.mapping;
    }
    return null;
}

/// Resolve the field type for a field/path using dynamic templates and an
/// optional runtime value for `match_mapping_type` matching.
pub fn resolveFieldTypeForValue(schema: TableSchema, path: []const u8, value: ?std.json.Value) ?FieldMapping {
    if (findExactField(schema.exact_fields, path)) |field| return field.mapping;
    return resolveDynamicTemplateForValue(schema, path, value);
}

/// Resolve a mapping while consuming a JSON source path. Unlike public/query
/// lookup, this excludes multi-fields whose emitted name happens to equal a
/// nested JSON path; those are emitted only by the explicit source fan-out.
pub fn resolveSourceFieldTypeForValue(schema: TableSchema, path: []const u8, value: ?std.json.Value) ?FieldMapping {
    if (findExactField(schema.exact_fields, path)) |field| {
        if (std.mem.eql(u8, field.source_field, path)) return field.mapping;
        // The emitted name is reserved by an exact multi-field. Do not let a
        // wildcard template reinterpret a coincident nested JSON path as the
        // same physical column with different semantics.
        return null;
    }
    return resolveDynamicTemplateForValue(schema, path, value);
}

pub fn resolveSourceFieldType(schema: TableSchema, path: []const u8) ?FieldMapping {
    return resolveSourceFieldTypeForValue(schema, path, null);
}

/// Resolve only table-level wildcard templates. This is used by legacy leaf
/// name fallback call sites; concrete document-schema paths must never be
/// reinterpreted as leaf-name rules for a different dotted path.
pub fn resolveDynamicTemplateForValue(schema: TableSchema, path: []const u8, value: ?std.json.Value) ?FieldMapping {
    const field_name = fieldNameFromPath(path);
    for (schema.dynamic_templates) |tmpl| {
        if (dynamicTemplateMatches(tmpl, path, field_name, value)) return tmpl.mapping;
    }
    return null;
}

/// Return the insertion point for `path` in a lexically sorted exact-field
/// slice. Callers can use this both for exact lookup and prefix-range scans.
pub fn exactFieldLowerBound(fields: []const ExactField, path: []const u8) usize {
    var low: usize = 0;
    var high: usize = fields.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        if (std.mem.order(u8, fields[mid].field, path) == .lt) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    return low;
}

fn exactFieldsStrictlySorted(fields: []const ExactField) bool {
    if (fields.len < 2) return true;
    for (fields[1..], fields[0 .. fields.len - 1]) |field, previous| {
        if (std.mem.order(u8, previous.field, field.field) != .lt) return false;
    }
    return true;
}

fn exactFieldsValid(fields: []const ExactField) bool {
    if (!exactFieldsStrictlySorted(fields)) return false;
    for (fields) |field| {
        if (!exactFieldSourceRouteIsValid(field)) return false;
    }
    return true;
}

fn exactFieldSourceRouteIsValid(field: ExactField) bool {
    if (field.source_field.len == 0 or field.field.len == 0) return false;
    if (std.mem.eql(u8, field.source_field, field.field)) return true;
    if (field.field.len <= field.source_field.len + 1) return false;
    if (!std.mem.startsWith(u8, field.field, field.source_field)) return false;
    if (field.field[field.source_field.len] != '.') return false;
    return std.mem.indexOfScalar(u8, field.field[field.source_field.len + 1 ..], '.') == null;
}

/// Lower bound for the virtual `path ++ "."` prefix without allocating that
/// temporary string on the per-document mapping path.
pub fn exactSubfieldLowerBound(fields: []const ExactField, path: []const u8) usize {
    var low: usize = 0;
    var high: usize = fields.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        if (exactFieldSortsBeforeSubfieldPrefix(fields[mid].field, path)) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    return low;
}

fn exactFieldSortsBeforeSubfieldPrefix(field: []const u8, path: []const u8) bool {
    const shared_len = @min(field.len, path.len);
    const order = std.mem.order(u8, field[0..shared_len], path[0..shared_len]);
    if (order != .eq) return order == .lt;
    if (field.len <= path.len) return true;
    return field[path.len] < '.';
}

pub fn findExactField(fields: []const ExactField, path: []const u8) ?ExactField {
    const index = exactFieldLowerBound(fields, path);
    if (index >= fields.len or !std.mem.eql(u8, fields[index].field, path)) return null;
    return fields[index];
}

pub fn defaultSortableForMapping(field_type: AntflyType, doc_values: bool) bool {
    if (!doc_values) return false;
    return fieldTypeIsSortableScalar(field_type);
}

pub fn fieldTypeIsSortableScalar(field_type: AntflyType) bool {
    return switch (field_type) {
        .keyword, .numeric, .boolean, .datetime, .link => true,
        else => false,
    };
}

pub fn mappingIsFilterable(mapping: FieldMapping) bool {
    return switch (mapping.field_type) {
        .geopoint => mapping.doc_values,
        else => fieldTypeIsSortableScalar(mapping.field_type) and (mapping.do_index or mapping.doc_values),
    };
}

pub fn mappingIsAggregatable(mapping: FieldMapping) bool {
    return fieldTypeIsSortableScalar(mapping.field_type) and mapping.doc_values;
}

pub fn mappingHasNativeDocValues(mapping: FieldMapping) bool {
    if (!mapping.doc_values) return false;
    return switch (mapping.field_type) {
        .keyword, .numeric, .boolean, .datetime, .link, .geopoint => true,
        else => false,
    };
}

pub fn mappingIsSortable(mapping: FieldMapping) bool {
    return fieldTypeIsSortableScalar(mapping.field_type) and mapping.doc_values and mapping.sortable;
}

pub fn mappingQueryabilityStateName(mapping: FieldMapping) []const u8 {
    if (mappingIsSortable(mapping)) return "declared";
    if (mapping.field_type == .geopoint) {
        if (mapping.doc_values) return "declared";
        return "missing_doc_values";
    }
    if (!fieldTypeIsSortableScalar(mapping.field_type)) return "non_scalar";
    if (!mapping.doc_values) return "missing_doc_values";
    if (!mapping.sortable) return "non_sortable";
    return "unsupported";
}

pub fn conservativeDocValueCoverage(left: []const u8, right: []const u8) []const u8 {
    return if (docValueCoverageRank(left) <= docValueCoverageRank(right)) left else right;
}

fn docValueCoverageRank(value: []const u8) u8 {
    if (std.mem.eql(u8, value, "identity_metadata")) return 5;
    if (std.mem.eql(u8, value, "covered")) return 4;
    if (std.mem.eql(u8, value, "schema_declared")) return 3;
    if (std.mem.eql(u8, value, "observed_declared")) return 2;
    if (std.mem.eql(u8, value, "not_declared")) return 1;
    return 0;
}

pub fn conservativeQueryabilityState(left: []const u8, right: []const u8) []const u8 {
    return if (queryabilityStateRank(left) <= queryabilityStateRank(right)) left else right;
}

fn queryabilityStateRank(value: []const u8) u8 {
    if (std.mem.eql(u8, value, "queryable")) return 6;
    if (std.mem.eql(u8, value, "declared")) return 5;
    if (std.mem.eql(u8, value, "text_search_only")) return 4;
    if (std.mem.eql(u8, value, "missing_doc_values")) return 3;
    if (std.mem.eql(u8, value, "non_sortable")) return 2;
    if (std.mem.eql(u8, value, "non_scalar")) return 1;
    return 0;
}

pub fn sortLifecycleStateName(capability: FieldCapability) []const u8 {
    if (!capability.sortable) return "unsupported";
    if (std.mem.eql(u8, capability.queryability_state, "queryable")) {
        return if (capability.index_sort != null) "accelerated" else "queryable";
    }
    if (std.mem.eql(u8, capability.doc_value_coverage, "covered") or
        std.mem.eql(u8, capability.doc_value_coverage, "identity_metadata"))
    {
        return "covered";
    }
    if (capability.doc_values and std.mem.eql(u8, capability.doc_value_coverage, "observed_declared")) return "indexed";
    return "declared";
}

pub fn refreshSortLifecycleState(capability: *FieldCapability) void {
    capability.sort_lifecycle_state = sortLifecycleStateName(capability.*);
}

pub fn conservativeSortLifecycleState(left: []const u8, right: []const u8) []const u8 {
    return if (sortLifecycleStateRank(left) <= sortLifecycleStateRank(right)) left else right;
}

fn sortLifecycleStateRank(value: []const u8) u8 {
    if (std.mem.eql(u8, value, "accelerated")) return 5;
    if (std.mem.eql(u8, value, "queryable")) return 4;
    if (std.mem.eql(u8, value, "covered")) return 3;
    if (std.mem.eql(u8, value, "indexed")) return 2;
    if (std.mem.eql(u8, value, "declared")) return 1;
    return 0;
}

pub const IndexSortMembership = struct {
    position: usize,
    desc: bool,
};

pub const FieldCapability = struct {
    logical_field: ?[]const u8 = null,
    name: ?[]const u8 = null,
    field: ?[]const u8 = null,
    path_pattern: ?[]const u8 = null,
    field_pattern: ?[]const u8 = null,
    match_mapping_type: ?[]const u8 = null,
    emitted_name: ?[]const u8 = null,
    document_schema: ?[]const u8 = null,
    field_type: AntflyType,
    searchable: bool,
    filterable: bool,
    aggregatable: bool,
    doc_values: bool,
    sortable: bool,
    doc_value_coverage: []const u8,
    provenance: []const u8,
    missing_null_policy: []const u8,
    queryability_state: []const u8,
    sort_lifecycle_state: []const u8,
    analyzer: ?[]const u8 = null,
    index_sort: ?IndexSortMembership = null,
};

pub fn indexSortMembership(schema: TableSchema, field: []const u8) ?IndexSortMembership {
    for (schema.index_sort, 0..) |sort_field, idx| {
        if (std.mem.eql(u8, sort_field.field, field)) {
            return .{ .position = idx, .desc = sort_field.desc };
        }
    }
    return null;
}

pub fn reservedIdFieldCapability(schema: TableSchema) FieldCapability {
    const index_sort = indexSortMembership(schema, "_id");
    return .{
        .field = "_id",
        .field_type = .keyword,
        .searchable = true,
        .filterable = true,
        .aggregatable = false,
        .doc_values = false,
        .sortable = true,
        .doc_value_coverage = "identity_metadata",
        .provenance = "reserved",
        .missing_null_policy = "not_null",
        .queryability_state = "queryable",
        .sort_lifecycle_state = lifecycleStateFromParts(true, false, "identity_metadata", "queryable", index_sort),
        .index_sort = index_sort,
    };
}

pub fn dynamicTemplateFieldCapability(schema: TableSchema, tmpl: DynamicTemplate) FieldCapability {
    const mapping = tmpl.mapping;
    const exact_path = exactDynamicTemplatePath(tmpl);
    const index_sort = if (exact_path) |field| indexSortMembership(schema, field) else null;
    const sortable = mappingIsSortable(mapping);
    const queryability_state = mappingQueryabilityStateName(mapping);
    const doc_value_coverage = if (mapping.doc_values) "schema_declared" else "not_declared";
    return .{
        .name = tmpl.name,
        .field = exact_path,
        .path_pattern = tmpl.path_match,
        .field_pattern = tmpl.match_pattern,
        .match_mapping_type = tmpl.match_mapping_type,
        .field_type = mapping.field_type,
        .searchable = mapping.do_index,
        .filterable = mappingIsFilterable(mapping),
        .aggregatable = mappingIsAggregatable(mapping),
        .doc_values = mapping.doc_values,
        .sortable = sortable,
        .doc_value_coverage = doc_value_coverage,
        .provenance = "dynamic_template",
        .missing_null_policy = missingNullPolicyName(mapping.missing_null_policy),
        .queryability_state = queryability_state,
        .sort_lifecycle_state = lifecycleStateFromParts(sortable, mapping.doc_values, doc_value_coverage, queryability_state, index_sort),
        .analyzer = mapping.analyzer,
        .index_sort = index_sort,
    };
}

pub fn declaredFieldCapability(schema: TableSchema, field: DeclaredField) FieldCapability {
    const mapping = field.mapping;
    const index_sort = indexSortMembership(schema, field.field);
    const sortable = mappingIsSortable(mapping);
    const queryability_state = mappingQueryabilityStateName(mapping);
    const doc_value_coverage = if (mapping.doc_values) "schema_declared" else "not_declared";
    return .{
        .field = field.field,
        .logical_field = declaredLogicalSource(schema, field.field) orelse field.field,
        .field_type = mapping.field_type,
        .searchable = mapping.do_index,
        .filterable = mappingIsFilterable(mapping),
        .aggregatable = mappingIsAggregatable(mapping),
        .doc_values = mapping.doc_values,
        .sortable = sortable,
        .doc_value_coverage = doc_value_coverage,
        .provenance = "document_schema",
        .missing_null_policy = missingNullPolicyName(mapping.missing_null_policy),
        .queryability_state = queryability_state,
        .sort_lifecycle_state = lifecycleStateFromParts(sortable, mapping.doc_values, doc_value_coverage, queryability_state, index_sort),
        .analyzer = mapping.analyzer,
        .index_sort = index_sort,
    };
}

pub fn exactFieldCapability(schema: TableSchema, field: ExactField) FieldCapability {
    const mapping = field.mapping;
    const index_sort = indexSortMembership(schema, field.field);
    const sortable = mappingIsSortable(mapping);
    const queryability_state = mappingQueryabilityStateName(mapping);
    const doc_value_coverage = if (mapping.doc_values) "schema_declared" else "not_declared";
    return .{
        .field = field.field,
        .logical_field = field.source_field,
        .field_type = mapping.field_type,
        .searchable = mapping.do_index,
        .filterable = mappingIsFilterable(mapping),
        .aggregatable = mappingIsAggregatable(mapping),
        .doc_values = mapping.doc_values,
        .sortable = sortable,
        .doc_value_coverage = doc_value_coverage,
        .provenance = "document_schema",
        .missing_null_policy = missingNullPolicyName(mapping.missing_null_policy),
        .queryability_state = queryability_state,
        .sort_lifecycle_state = lifecycleStateFromParts(sortable, mapping.doc_values, doc_value_coverage, queryability_state, index_sort),
        .analyzer = mapping.analyzer,
        .index_sort = index_sort,
    };
}

pub fn fullTextFieldCapability(schema: TableSchema, document_name: []const u8, field: FullTextField) FieldCapability {
    const exact_keyword = std.mem.eql(u8, field.analyzer, "keyword");
    const capability_field = if (exact_keyword) field.emitted_name else field.path;
    return .{
        .field = capability_field,
        .logical_field = field.path,
        .emitted_name = field.emitted_name,
        .document_schema = document_name,
        .field_type = if (exact_keyword) .keyword else if (std.mem.eql(u8, field.analyzer, "substring")) .substring else if (std.mem.startsWith(u8, field.analyzer, "search_as_you_type")) .search_as_you_type else .text,
        .searchable = true,
        .filterable = exact_keyword,
        .aggregatable = false,
        .doc_values = false,
        .sortable = false,
        .doc_value_coverage = "not_declared",
        .provenance = "document_schema",
        .missing_null_policy = "not_applicable",
        .queryability_state = if (exact_keyword) "missing_doc_values" else "text_search_only",
        .sort_lifecycle_state = "unsupported",
        .analyzer = field.analyzer,
        .index_sort = indexSortMembership(schema, capability_field),
    };
}

pub fn observedDynamicFieldCapability(schema: ?TableSchema, field: []const u8, mapping: FieldMapping) FieldCapability {
    const index_sort = if (schema) |runtime_schema| indexSortMembership(runtime_schema, field) else null;
    const sortable = mappingIsSortable(mapping);
    const queryability_state = mappingQueryabilityStateName(mapping);
    const doc_value_coverage = if (mapping.doc_values) "observed_declared" else "not_declared";
    return .{
        .field = field,
        .logical_field = if (schema) |declared| declaredLogicalSource(declared, field) else null,
        .field_type = mapping.field_type,
        .searchable = mapping.do_index,
        .filterable = mappingIsFilterable(mapping),
        .aggregatable = mappingIsAggregatable(mapping),
        .doc_values = mapping.doc_values,
        .sortable = sortable,
        .doc_value_coverage = doc_value_coverage,
        .provenance = "observed_dynamic",
        .missing_null_policy = missingNullPolicyName(mapping.missing_null_policy),
        .queryability_state = queryability_state,
        .sort_lifecycle_state = lifecycleStateFromParts(sortable, mapping.doc_values, doc_value_coverage, queryability_state, index_sort),
        .analyzer = mapping.analyzer,
        .index_sort = index_sort,
    };
}

fn lifecycleStateFromParts(
    sortable: bool,
    doc_values: bool,
    doc_value_coverage: []const u8,
    queryability_state: []const u8,
    index_sort: ?IndexSortMembership,
) []const u8 {
    if (!sortable) return "unsupported";
    if (std.mem.eql(u8, queryability_state, "queryable")) {
        return if (index_sort != null) "accelerated" else "queryable";
    }
    if (std.mem.eql(u8, doc_value_coverage, "covered") or
        std.mem.eql(u8, doc_value_coverage, "identity_metadata"))
    {
        return "covered";
    }
    if (doc_values and std.mem.eql(u8, doc_value_coverage, "observed_declared")) return "indexed";
    return "declared";
}

pub fn fieldCapabilitiesAlloc(alloc: Allocator, schema: TableSchema) ![]FieldCapability {
    var count: usize = 1 + schema.exact_fields.len + schema.dynamic_templates.len + schema.declared_fields.len;
    for (schema.full_text_documents) |doc| {
        for (doc.fields) |field| {
            if (std.mem.eql(u8, field.path, "_id")) continue;
            if (resolveDeclaredFieldType(schema, field.emitted_name) != null) continue;
            count += 1;
        }
    }

    const capabilities = try alloc.alloc(FieldCapability, count);
    errdefer alloc.free(capabilities);

    var index: usize = 0;
    capabilities[index] = reservedIdFieldCapability(schema);
    index += 1;

    for (schema.exact_fields) |field| {
        capabilities[index] = exactFieldCapability(schema, field);
        index += 1;
    }

    for (schema.dynamic_templates) |tmpl| {
        capabilities[index] = dynamicTemplateFieldCapability(schema, tmpl);
        index += 1;
    }

    for (schema.declared_fields) |field| {
        capabilities[index] = declaredFieldCapability(schema, field);
        index += 1;
    }

    for (schema.full_text_documents) |doc| {
        for (doc.fields) |field| {
            if (std.mem.eql(u8, field.path, "_id")) continue;
            if (resolveDeclaredFieldType(schema, field.emitted_name) != null) continue;
            capabilities[index] = fullTextFieldCapability(schema, doc.name, field);
            index += 1;
        }
    }

    std.debug.assert(index == capabilities.len);
    return capabilities;
}

pub fn freeFieldCapabilities(alloc: Allocator, capabilities: []FieldCapability) void {
    if (capabilities.len > 0) alloc.free(capabilities);
}

pub fn cloneFieldCapabilityAlloc(alloc: Allocator, capability: FieldCapability) !FieldCapability {
    var cloned = capability;
    cloned.logical_field = if (capability.logical_field) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.logical_field) |value| alloc.free(value);
    cloned.name = if (capability.name) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.name) |value| alloc.free(value);
    cloned.field = if (capability.field) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.field) |value| alloc.free(value);
    cloned.path_pattern = if (capability.path_pattern) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.path_pattern) |value| alloc.free(value);
    cloned.field_pattern = if (capability.field_pattern) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.field_pattern) |value| alloc.free(value);
    cloned.match_mapping_type = if (capability.match_mapping_type) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.match_mapping_type) |value| alloc.free(value);
    cloned.emitted_name = if (capability.emitted_name) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.emitted_name) |value| alloc.free(value);
    cloned.document_schema = if (capability.document_schema) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cloned.document_schema) |value| alloc.free(value);
    cloned.doc_value_coverage = try alloc.dupe(u8, capability.doc_value_coverage);
    errdefer alloc.free(cloned.doc_value_coverage);
    cloned.provenance = try alloc.dupe(u8, capability.provenance);
    errdefer alloc.free(cloned.provenance);
    cloned.missing_null_policy = try alloc.dupe(u8, capability.missing_null_policy);
    errdefer alloc.free(cloned.missing_null_policy);
    cloned.queryability_state = try alloc.dupe(u8, capability.queryability_state);
    errdefer alloc.free(cloned.queryability_state);
    cloned.sort_lifecycle_state = try alloc.dupe(u8, capability.sort_lifecycle_state);
    errdefer alloc.free(cloned.sort_lifecycle_state);
    cloned.analyzer = if (capability.analyzer) |value| try alloc.dupe(u8, value) else null;
    return cloned;
}

pub fn cloneFieldCapabilitiesAlloc(alloc: Allocator, capabilities: []const FieldCapability) ![]FieldCapability {
    const cloned = try alloc.alloc(FieldCapability, capabilities.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |item| freeOwnedFieldCapability(alloc, item);
        alloc.free(cloned);
    }

    for (capabilities, 0..) |capability, i| {
        cloned[i] = try cloneFieldCapabilityAlloc(alloc, capability);
        initialized += 1;
    }
    return cloned;
}

pub fn freeOwnedFieldCapability(alloc: Allocator, capability: FieldCapability) void {
    if (capability.logical_field) |value| alloc.free(value);
    if (capability.name) |value| alloc.free(value);
    if (capability.field) |value| alloc.free(value);
    if (capability.path_pattern) |value| alloc.free(value);
    if (capability.field_pattern) |value| alloc.free(value);
    if (capability.match_mapping_type) |value| alloc.free(value);
    if (capability.emitted_name) |value| alloc.free(value);
    if (capability.document_schema) |value| alloc.free(value);
    alloc.free(capability.doc_value_coverage);
    alloc.free(capability.provenance);
    alloc.free(capability.missing_null_policy);
    alloc.free(capability.queryability_state);
    alloc.free(capability.sort_lifecycle_state);
    if (capability.analyzer) |value| alloc.free(value);
}

pub fn freeOwnedFieldCapabilities(alloc: Allocator, capabilities: []FieldCapability) void {
    for (capabilities) |capability| freeOwnedFieldCapability(alloc, capability);
    if (capabilities.len > 0) alloc.free(capabilities);
}

pub fn exactDynamicTemplatePath(tmpl: DynamicTemplate) ?[]const u8 {
    const path_match = tmpl.path_match orelse return null;
    if (std.mem.indexOfAny(u8, path_match, "*?") != null) return null;
    if (tmpl.path_unmatch != null) return null;
    if (tmpl.match_pattern) |pattern| {
        if (std.mem.indexOfAny(u8, pattern, "*?") != null) return null;
        if (!std.mem.eql(u8, pattern, fieldNameFromPath(path_match))) return null;
    }
    if (tmpl.unmatch_pattern) |pattern| {
        if (std.mem.eql(u8, pattern, fieldNameFromPath(path_match))) return null;
    }
    return path_match;
}

fn dynamicTemplateMatches(
    tmpl: DynamicTemplate,
    path: []const u8,
    field_name: []const u8,
    value: ?std.json.Value,
) bool {
    if (tmpl.match_pattern) |pattern| {
        if (!globMatch(pattern, field_name)) return false;
    }
    if (tmpl.unmatch_pattern) |pattern| {
        if (globMatch(pattern, field_name)) return false;
    }
    if (tmpl.path_match) |pattern| {
        if (!globMatch(pattern, path)) return false;
    }
    if (tmpl.path_unmatch) |pattern| {
        if (globMatch(pattern, path)) return false;
    }
    if (tmpl.match_mapping_type) |expected| {
        const actual = if (value) |v| inferDynamicTemplateMatchType(v) else null;
        if (actual == null or !std.mem.eql(u8, expected, actual.?)) return false;
    }
    return true;
}

fn dynamicTemplateMatchesDeclaredPath(
    tmpl: DynamicTemplate,
    path: []const u8,
    field_name: []const u8,
) bool {
    if (tmpl.match_pattern) |pattern| {
        if (!globMatch(pattern, field_name)) return false;
    }
    if (tmpl.unmatch_pattern) |pattern| {
        if (globMatch(pattern, field_name)) return false;
    }
    if (tmpl.path_match) |pattern| {
        if (!globMatch(pattern, path)) return false;
    }
    if (tmpl.path_unmatch) |pattern| {
        if (globMatch(pattern, path)) return false;
    }
    return true;
}

/// Public wrapper exposing the canonical `match_mapping_type` inference so other
/// indexes (e.g. the algebraic sidecar) evaluate dynamic-template selectors with
/// identical semantics instead of re-implementing type detection.
pub fn matchMappingTypeName(value: std.json.Value) ?[]const u8 {
    return inferDynamicTemplateMatchType(value);
}

fn inferDynamicTemplateMatchType(value: std.json.Value) ?[]const u8 {
    return switch (value) {
        .string => |text| if (datetime.parseDateTimeToSignedNs(text) != null) "date" else "string",
        .integer, .float, .number_string => "number",
        .bool => "boolean",
        .object => "object",
        else => null,
    };
}

pub fn fieldNameFromPath(path: []const u8) []const u8 {
    const last_dot = std.mem.lastIndexOfScalar(u8, path, '.') orelse return path;
    return path[last_dot + 1 ..];
}

/// Simple glob matching: supports '*' (any chars) and '?' (single char).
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

/// Validate that all field names resolve to known types (when enforce_types=true).
pub fn validateFields(schema: TableSchema, field_names: []const []const u8) !void {
    if (!schema.enforce_types) return;
    for (field_names) |name| {
        if (resolveFieldType(schema, name) == null) {
            return error.UnknownFieldType;
        }
    }
}

pub fn parseDateTimeToNs(text: []const u8) ?u64 {
    if (parseRfc3339ToNs(text)) |ns| return ns;
    return parseDateToNs(text);
}

/// Whether a present JSON value can be represented by the physical mapping.
/// This is shared by schema write validation and the mapper so accepted values
/// cannot later disappear from a declared native column.
pub fn fieldTypeAcceptsRuntimeValue(field_type: AntflyType, value: std.json.Value) bool {
    return switch (field_type) {
        .text, .keyword, .link, .blob, .html, .search_as_you_type, .substring => value == .string,
        .numeric => jsonNumberIsFinite(value),
        .boolean => value == .bool,
        .datetime => switch (value) {
            .string => |text| datetime.parseDateTimeToSignedNs(text) != null,
            .integer => true,
            .number_string => |timestamp_ns| (std.fmt.parseInt(i128, timestamp_ns, 10) catch null) != null,
            else => false,
        },
        .geopoint => jsonValueIsMappedGeoPoint(value),
        .geoshape => value == .object,
        .embedding => jsonValueIsFiniteNumericArray(value),
    };
}

fn jsonNumberIsFinite(value: std.json.Value) bool {
    const number = switch (value) {
        .integer => return true,
        .float => |float| float,
        .number_string => |text| std.fmt.parseFloat(f64, text) catch return false,
        else => return false,
    };
    return std.math.isFinite(number);
}

fn jsonValueIsFiniteNumericArray(value: std.json.Value) bool {
    if (value != .array) return false;
    for (value.array.items) |item| {
        if (!jsonNumberIsFinite(item)) return false;
    }
    return true;
}

fn jsonValueIsMappedGeoPoint(value: std.json.Value) bool {
    if (value != .object) return false;
    const lat = jsonValueToFiniteF64(value.object.get("lat") orelse return false) orelse return false;
    const lon = jsonValueToFiniteF64(value.object.get("lon") orelse return false) orelse return false;
    return lat >= -90.0 and lat <= 90.0 and lon >= -180.0 and lon <= 180.0;
}

fn jsonValueToFiniteF64(value: std.json.Value) ?f64 {
    const number = switch (value) {
        .integer => |integer| @as(f64, @floatFromInt(integer)),
        .float => |float| float,
        .number_string => |text| std.fmt.parseFloat(f64, text) catch return null,
        else => return null,
    };
    return if (std.math.isFinite(number)) number else null;
}

const datetime = @import("../datetime.zig");
pub const formatDateTimeNsAlloc = datetime.formatDateTimeNsAlloc;
pub const parseRfc3339ToNs = datetime.parseRfc3339ToNs;
pub const parseDateToNs = datetime.parseDateToNs;
pub const parseRfc3339ToSignedNs = datetime.parseRfc3339ToSignedNs;

fn isValidDate(value: []const u8) bool {
    return parseDateToNs(value) != null;
}

// ============================================================================
// Serialization helpers
// ============================================================================

fn appendU32(buf: *std.ArrayListUnmanaged(u8), alloc: Allocator, val: u32) !void {
    var bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &bytes, val, .little);
    try buf.appendSlice(alloc, &bytes);
}

fn appendU64(buf: *std.ArrayListUnmanaged(u8), alloc: Allocator, val: u64) !void {
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, val, .little);
    try buf.appendSlice(alloc, &bytes);
}

fn appendStr(buf: *std.ArrayListUnmanaged(u8), alloc: Allocator, s: []const u8) !void {
    try appendU32(buf, alloc, @intCast(s.len));
    try buf.appendSlice(alloc, s);
}

fn appendOptStr(buf: *std.ArrayListUnmanaged(u8), alloc: Allocator, s: ?[]const u8) !void {
    if (s) |str| {
        try buf.append(alloc, 1);
        try appendStr(buf, alloc, str);
    } else {
        try buf.append(alloc, 0);
    }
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

fn readStr(data: []const u8, pos: *usize) []const u8 {
    const len = readU32(data, pos);
    const s = data[pos.*..][0..len];
    pos.* += len;
    return s;
}

// ============================================================================
// Tests
// ============================================================================

test "schema serialize/deserialize round-trip" {
    const alloc = std.testing.allocator;

    const schema = TableSchema{
        .version = 42,
        .default_type = "my_type",
        .ttl_duration_ns = 86400_000_000_000,
        .ttl_field = "_created",
        .enforce_types = true,
        .exact_fields = &.{
            .{
                .source_field = "created_at",
                .field = "created_at",
                .mapping = .{
                    .field_type = .datetime,
                    .do_index = true,
                    .store = false,
                    .doc_values = true,
                    .sortable = true,
                    .analyzer = "standard",
                },
            },
        },
        .dynamic_templates = &.{
            .{
                .name = "dates",
                .match_pattern = "*_at",
                .unmatch_pattern = "skip_*",
                .path_match = "meta.*",
                .path_unmatch = "meta.private.*",
                .match_mapping_type = "date",
                .mapping = .{
                    .field_type = .datetime,
                    .do_index = false,
                    .store = false,
                    .doc_values = true,
                    .sortable = true,
                    .missing_null_policy = .nulls_ordered,
                    .include_in_all = false,
                    .analyzer = "keyword",
                },
            },
        },
        .declared_fields = &.{
            .{
                .field = "title.keyword",
                .mapping = .{
                    .field_type = .keyword,
                    .do_index = true,
                    .store = false,
                    .doc_values = false,
                    .sortable = false,
                    .analyzer = "keyword",
                },
            },
        },
        .full_text_documents = &.{
            .{
                .name = "my_type",
                .fields = &.{
                    .{
                        .path = "title",
                        .emitted_name = "title",
                        .analyzer = "standard",
                        .include_in_all = true,
                    },
                    .{
                        .path = "title",
                        .emitted_name = "title._2gram",
                        .analyzer = "search_as_you_type_2gram",
                    },
                    .{
                        .path = "title",
                        .emitted_name = "title._3gram",
                        .analyzer = "search_as_you_type_3gram",
                    },
                    .{
                        .path = "title",
                        .emitted_name = "title._index_prefix",
                        .analyzer = "search_as_you_type_index_prefix",
                    },
                },
                .dynamic_rules = &.{
                    .{
                        .parent_path = "meta",
                        .segment_pattern = "^tag_[a-z]+$",
                        .relative_path = "title",
                        .variants = &.{
                            .{
                                .suffix = "",
                                .analyzer = "standard",
                            },
                            .{
                                .suffix = "._2gram",
                                .analyzer = "search_as_you_type_2gram",
                            },
                            .{
                                .suffix = "._3gram",
                                .analyzer = "search_as_you_type_3gram",
                            },
                            .{
                                .suffix = "._index_prefix",
                                .analyzer = "search_as_you_type_index_prefix",
                            },
                        },
                    },
                },
                .open_dynamic_paths = &.{ "", "meta" },
                .infer_type_dynamic_paths = &.{"typed"},
                .declared_paths = &.{ "title", "stored_only", "meta" },
                .unindexed_paths = &.{"stored_only"},
            },
        },
        .index_sort = &.{
            .{ .field = "created_at", .desc = true },
            .{ .field = "_id" },
        },
    };

    const data = try serializeSchema(alloc, schema);
    defer alloc.free(data);

    var format_pos: usize = 4;
    try std.testing.expectEqual(storage_format_version, readU32(data, &format_pos));

    const loaded = try deserializeSchema(alloc, data);
    defer freeSchema(alloc, loaded);
    try std.testing.expectEqual(@as(u32, 42), loaded.version);
    try std.testing.expectEqualStrings("my_type", loaded.default_type);
    try std.testing.expectEqual(@as(u64, 86400_000_000_000), loaded.ttl_duration_ns);
    try std.testing.expectEqualStrings("_created", loaded.ttl_field);
    try std.testing.expect(loaded.enforce_types);
    try std.testing.expectEqual(@as(usize, 1), loaded.dynamic_templates.len);
    try std.testing.expectEqualStrings("dates", loaded.dynamic_templates[0].name);
    try std.testing.expectEqualStrings("skip_*", loaded.dynamic_templates[0].unmatch_pattern.?);
    try std.testing.expectEqualStrings("meta.private.*", loaded.dynamic_templates[0].path_unmatch.?);
    try std.testing.expectEqualStrings("date", loaded.dynamic_templates[0].match_mapping_type.?);
    try std.testing.expectEqual(AntflyType.datetime, loaded.dynamic_templates[0].mapping.field_type);
    try std.testing.expect(!loaded.dynamic_templates[0].mapping.do_index);
    try std.testing.expect(loaded.dynamic_templates[0].mapping.doc_values);
    try std.testing.expect(loaded.dynamic_templates[0].mapping.sortable);
    try std.testing.expectEqual(MissingNullPolicy.nulls_ordered, loaded.dynamic_templates[0].mapping.missing_null_policy);
    try std.testing.expectEqual(@as(usize, 1), loaded.exact_fields.len);
    try std.testing.expectEqualStrings("created_at", loaded.exact_fields[0].source_field);
    try std.testing.expectEqualStrings("created_at", loaded.exact_fields[0].field);
    try std.testing.expect(loaded.exact_fields[0].mapping.sortable);
    try std.testing.expect(loaded.exact_fields[0].mapping.doc_values);
    try std.testing.expectEqual(@as(usize, 1), loaded.declared_fields.len);
    try std.testing.expectEqualStrings("title.keyword", loaded.declared_fields[0].field);
    try std.testing.expectEqual(AntflyType.keyword, loaded.declared_fields[0].mapping.field_type);
    try std.testing.expect(!loaded.declared_fields[0].mapping.doc_values);
    try std.testing.expectEqual(@as(usize, 1), loaded.full_text_documents.len);
    try std.testing.expectEqualStrings("my_type", loaded.full_text_documents[0].name);
    try std.testing.expectEqual(@as(usize, 4), loaded.full_text_documents[0].fields.len);
    try std.testing.expectEqualStrings("title._2gram", loaded.full_text_documents[0].fields[1].emitted_name);
    try std.testing.expectEqualStrings("search_as_you_type_2gram", loaded.full_text_documents[0].fields[1].analyzer);
    try std.testing.expectEqualStrings("title._3gram", loaded.full_text_documents[0].fields[2].emitted_name);
    try std.testing.expectEqualStrings("search_as_you_type_3gram", loaded.full_text_documents[0].fields[2].analyzer);
    try std.testing.expectEqualStrings("title._index_prefix", loaded.full_text_documents[0].fields[3].emitted_name);
    try std.testing.expectEqualStrings("search_as_you_type_index_prefix", loaded.full_text_documents[0].fields[3].analyzer);
    try std.testing.expectEqual(@as(usize, 1), loaded.full_text_documents[0].dynamic_rules.len);
    try std.testing.expectEqualStrings("meta", loaded.full_text_documents[0].dynamic_rules[0].parent_path);
    try std.testing.expectEqualStrings("^tag_[a-z]+$", loaded.full_text_documents[0].dynamic_rules[0].segment_pattern.?);
    try std.testing.expectEqualStrings("title", loaded.full_text_documents[0].dynamic_rules[0].relative_path);
    try std.testing.expectEqual(@as(usize, 4), loaded.full_text_documents[0].dynamic_rules[0].variants.len);
    try std.testing.expectEqualStrings("._2gram", loaded.full_text_documents[0].dynamic_rules[0].variants[1].suffix);
    try std.testing.expectEqualStrings("._3gram", loaded.full_text_documents[0].dynamic_rules[0].variants[2].suffix);
    try std.testing.expectEqualStrings("._index_prefix", loaded.full_text_documents[0].dynamic_rules[0].variants[3].suffix);
    try std.testing.expectEqual(@as(usize, 2), loaded.full_text_documents[0].open_dynamic_paths.len);
    try std.testing.expectEqualStrings("", loaded.full_text_documents[0].open_dynamic_paths[0]);
    try std.testing.expectEqualStrings("meta", loaded.full_text_documents[0].open_dynamic_paths[1]);
    try std.testing.expectEqual(@as(usize, 1), loaded.full_text_documents[0].infer_type_dynamic_paths.len);
    try std.testing.expectEqualStrings("typed", loaded.full_text_documents[0].infer_type_dynamic_paths[0]);
    try std.testing.expectEqual(@as(usize, 3), loaded.full_text_documents[0].declared_paths.len);
    try std.testing.expectEqualStrings("title", loaded.full_text_documents[0].declared_paths[0]);
    try std.testing.expectEqualStrings("stored_only", loaded.full_text_documents[0].declared_paths[1]);
    try std.testing.expectEqualStrings("meta", loaded.full_text_documents[0].declared_paths[2]);
    try std.testing.expectEqual(@as(usize, 1), loaded.full_text_documents[0].unindexed_paths.len);
    try std.testing.expectEqualStrings("stored_only", loaded.full_text_documents[0].unindexed_paths[0]);
    try std.testing.expectEqual(@as(usize, 2), loaded.index_sort.len);
    try std.testing.expectEqualStrings("created_at", loaded.index_sort[0].field);
    try std.testing.expect(loaded.index_sort[0].desc);
    try std.testing.expectEqualStrings("_id", loaded.index_sort[1].field);
    try std.testing.expect(!loaded.index_sort[1].desc);
}

test "schema round trips relational storage catalog and reads version 11 defaults" {
    const alloc = std.testing.allocator;
    const columns = [_]RelationalColumn{
        .{
            .name = "count",
            .path = "count",
            .column_type = .integer,
            .required = true,
            .allows_null = true,
        },
        .{
            .name = "payload",
            .path = "payload",
            .column_type = .json,
            .is_json = true,
            .json_kind = .object,
        },
    };
    const encoded = try serializeSchema(alloc, .{
        .storage_mode = .relational,
        .requires_public_schema = true,
        .relational_columns = &columns,
    });
    defer alloc.free(encoded);
    const loaded = try deserializeSchema(alloc, encoded);
    defer freeSchema(alloc, loaded);
    try std.testing.expectEqual(StorageMode.relational, loaded.storage_mode);
    try std.testing.expect(loaded.requires_public_schema);
    try std.testing.expectEqual(@as(usize, 2), loaded.relational_columns.len);
    try std.testing.expectEqual(RelationalColumnType.integer, loaded.relational_columns[0].column_type);
    try std.testing.expect(loaded.relational_columns[0].required);
    try std.testing.expect(loaded.relational_columns[0].allows_null);
    try std.testing.expectEqual(RelationalJsonKind.object, loaded.relational_columns[1].json_kind);

    const legacy = try serializeSchemaFormat(alloc, .{}, 11);
    defer alloc.free(legacy);
    const loaded_legacy = try deserializeSchema(alloc, legacy);
    defer freeSchema(alloc, loaded_legacy);
    try std.testing.expectEqual(StorageMode.document, loaded_legacy.storage_mode);
    try std.testing.expect(!loaded_legacy.requires_public_schema);
    try std.testing.expectEqual(@as(usize, 0), loaded_legacy.relational_columns.len);
}

test "relational index system schema decoder rejects truncated trailing and noncanonical relational data" {
    const alloc = std.testing.allocator;
    const columns = [_]RelationalColumn{.{
        .name = "payload",
        .path = "payload",
        .column_type = .json,
        .is_json = true,
        .json_kind = .object,
    }};
    const encoded = try serializeSchema(alloc, .{
        .storage_mode = .relational,
        .relational_columns = &columns,
    });
    defer alloc.free(encoded);

    try std.testing.expectError(error.InvalidFormat, deserializeSchema(alloc, encoded[0 .. encoded.len - 1]));

    const trailing = try std.mem.concat(alloc, u8, &.{ encoded, "x" });
    defer alloc.free(trailing);
    try std.testing.expectError(error.InvalidFormat, deserializeSchema(alloc, trailing));

    const invalid_json_kind = try alloc.dupe(u8, encoded);
    defer alloc.free(invalid_json_kind);
    // Locate the field through its fixed historical format, not relative to
    // a tail which grows whenever a new reader capability is appended.
    const v15 = try serializeSchemaFormat(alloc, .{ .storage_mode = .relational, .relational_columns = &columns }, 15);
    defer alloc.free(v15);
    const json_kind_offset = v15.len - 2; // JSON kind, external-source flag.
    try std.testing.expectEqual(@backingInt(RelationalJsonKind.object), encoded[json_kind_offset]);
    invalid_json_kind[json_kind_offset] = 0xff;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(alloc, invalid_json_kind));
}

test "relational index system SQL schema identities survive durable round trips and bind epoch equality" {
    const alloc = std.testing.allocator;
    const Type = @import("../common/sql_builtin_type.zig").Type;
    for (std.meta.tags(Type)) |kind| {
        const column: RelationalColumn = .{
            .name = "value",
            .path = "value",
            .column_type = switch (kind) {
                .text, .uuid => .string,
                .int16, .int32, .int64 => .integer,
                .float32, .float64 => .number,
                .numeric => .numeric,
                .boolean => .boolean,
                .jsonb => .json,
            },
            .is_json = kind == .jsonb,
            .json_kind = if (kind == .jsonb) .any else .none,
            .sql_element_type = kind,
        };
        const table: TableSchema = .{ .version = 7, .storage_mode = .relational, .relational_columns = &.{column} };
        const bytes = try serializeSchema(alloc, table);
        defer alloc.free(bytes);
        const decoded = try deserializeSchema(alloc, bytes);
        defer freeSchema(alloc, decoded);
        try std.testing.expectEqual(kind, decoded.relational_columns[0].sql_element_type.?);
        try std.testing.expect(try schemasEqual(alloc, table, decoded));
        const canonical = try serializeSchema(alloc, decoded);
        defer alloc.free(canonical);
        try std.testing.expectEqualSlices(u8, bytes, canonical);
        if (kind == .numeric) {
            var wrong = column;
            wrong.column_type = .number;
            var invalid = table;
            invalid.relational_columns = &.{wrong};
            try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, invalid));
            wrong = column;
            wrong.sql_element_type = null;
            invalid.relational_columns = &.{wrong};
            try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, invalid));
            try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(alloc, table, 19));
            continue;
        }
        var untyped_column = column;
        untyped_column.sql_element_type = null;
        const untyped: TableSchema = .{ .version = 7, .storage_mode = .relational, .relational_columns = &.{untyped_column} };
        try std.testing.expect(!try schemasEqual(alloc, table, untyped));
        try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(alloc, table, 15));
        const legacy = try serializeSchemaFormat(alloc, untyped, 15);
        defer alloc.free(legacy);
        const loaded_legacy = try deserializeSchema(alloc, legacy);
        defer freeSchema(alloc, loaded_legacy);
        try std.testing.expect(loaded_legacy.relational_columns[0].sql_element_type == null);
        const projection = try serializeTextProjectionSchema(alloc, table);
        defer alloc.free(projection);
        const untyped_projection = try serializeTextProjectionSchema(alloc, untyped);
        defer alloc.free(untyped_projection);
        try std.testing.expectEqualSlices(u8, projection, untyped_projection);
    }
}

test "relational index system SQL array schemas require precise elements and format capability" {
    const alloc = std.testing.allocator;
    const Type = @import("../common/sql_builtin_type.zig").Type;
    inline for (std.meta.tags(Type)) |kind| {
        const column: RelationalColumn = .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = kind, .allows_null = true };
        const table: TableSchema = .{ .version = 9, .storage_mode = .relational, .relational_columns = &.{column} };
        const bytes = try serializeSchema(alloc, table);
        defer alloc.free(bytes);
        const decoded = try deserializeSchema(alloc, bytes);
        defer freeSchema(alloc, decoded);
        try std.testing.expect(try schemasEqual(alloc, table, decoded));
        try std.testing.expectEqual(RelationalColumnType.sql_array, decoded.relational_columns[0].column_type);
        try std.testing.expectEqual(kind, decoded.relational_columns[0].sql_element_type.?);
        try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(alloc, table, 16));
        const downgraded = try alloc.dupe(u8, bytes);
        defer alloc.free(downgraded);
        std.mem.writeInt(u32, downgraded[4..8], 16, .little);
        try std.testing.expectError(error.UnsupportedVersion, deserializeSchema(alloc, downgraded));
        var invalid = column;
        invalid.sql_element_type = null;
        try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{ .storage_mode = .relational, .relational_columns = &.{invalid} }));
        invalid = column;
        invalid.is_json = true;
        invalid.json_kind = .array;
        try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{ .storage_mode = .relational, .relational_columns = &.{invalid} }));
        try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{ .storage_mode = .document, .relational_columns = &.{column} }));
    }
    // Deployed precise scalar schemas remain readable without rewriting them.
    const scalar: TableSchema = .{ .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer, .sql_element_type = .int16 }} };
    const previous = try serializeSchemaFormat(alloc, scalar, 16);
    defer alloc.free(previous);
    const loaded = try deserializeSchema(alloc, previous);
    defer freeSchema(alloc, loaded);
    try std.testing.expect(try schemasEqual(alloc, scalar, loaded));
}

test "relational index system SQL typed expression capability survives strict schema encoding" {
    const alloc = std.testing.allocator;
    const typed: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_typed_expressions = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer }} };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(alloc, typed, 17));
    const bytes = try serializeSchema(alloc, typed);
    defer alloc.free(bytes);
    const decoded = try deserializeSchema(alloc, bytes);
    defer freeSchema(alloc, decoded);
    try std.testing.expect(decoded.requires_typed_expressions);
    try std.testing.expect(try schemasEqual(alloc, typed, decoded));
    try std.testing.expectError(error.InvalidFormat, deserializeSchema(alloc, bytes[0 .. bytes.len - 1]));
    const malformed = try alloc.dupe(u8, bytes);
    defer alloc.free(malformed);
    malformed[malformed.len - 1] = 2;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(alloc, malformed));
}

test "relational index system exact NUMERIC programs fence readers without NUMERIC columns" {
    const a = std.testing.allocator;
    const current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_exact_numeric_expressions = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .integer }} };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 20));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_exact_numeric_expressions);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    try std.testing.expectError(error.InvalidFormat, deserializeSchema(a, bytes[0 .. bytes.len - 1]));
    const malformed = try a.dupe(u8, bytes);
    defer a.free(malformed);
    malformed[malformed.len - 1] = 2;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(a, malformed));
}

test "relational index system JSONB display capability fences readers and validates its wire flag" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_jsonb_display = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 28));
    const bytes = try serializeSchemaFormat(a, current, 29);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_jsonb_display);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    const projection = try serializeTextProjectionSchema(a, current);
    defer a.free(projection);
    current.requires_jsonb_display = false;
    const ordinary = try serializeTextProjectionSchema(a, current);
    defer a.free(ordinary);
    try std.testing.expectEqualSlices(u8, projection, ordinary);
    const old = try serializeSchemaFormat(a, current, 28);
    defer a.free(old);
    const loaded = try deserializeSchema(a, old);
    defer freeSchema(a, loaded);
    try std.testing.expect(!loaded.requires_jsonb_display);
    current.requires_jsonb_display = true;
    current.requires_public_schema = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system JSONB array display fences schemas and catalog readers" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_jsonb_array_display = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 30));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_jsonb_array_display);
    try std.testing.expect(!decoded.requires_json_expressions);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const malformed = try a.dupe(u8, bytes);
    defer a.free(malformed);
    malformed[malformed.len - 1] = 2;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(Allocator.failing, malformed));
    var catalog: @import("db/table_catalog.zig").Catalog = .{ .mode_initialized = true, .storage_mode = .relational, .schema_format_version = 30 };
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(current));
    catalog.schema_format_version = storage_format_version;
    try catalog.validateForSchema(current);
    const projection = try serializeTextProjectionSchema(a, current);
    defer a.free(projection);
    current.requires_jsonb_array_display = false;
    const ordinary = try serializeTextProjectionSchema(a, current);
    defer a.free(ordinary);
    try std.testing.expectEqualSlices(u8, projection, ordinary);
    // Native-only layouts also require the physical codec, even without the
    // public program flag. Forged old wire layouts fail before allocation.
    current.requires_public_schema = false;
    current.relational_columns = &.{.{ .name = "j", .path = "j", .column_type = .sql_array, .sql_element_type = .jsonb }};
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 30));
    const native = try serializeSchema(a, current);
    defer a.free(native);
    std.mem.writeInt(u32, native[4..8], 30, .little);
    try std.testing.expectError(error.UnsupportedVersion, deserializeSchema(Allocator.failing, native[0 .. native.len - 1]));
    catalog.schema_format_version = 30;
    try std.testing.expectError(error.UnsupportedTableCapabilityVersion, catalog.validateForSchema(current));
}

test "relational index system JSON expression capability is independent of physical JSON display" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_json_expressions = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 29));
    const bytes = try serializeSchemaFormat(a, current, 30);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_json_expressions);
    try std.testing.expect(!decoded.requires_jsonb_display);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const malformed = try a.dupe(u8, bytes);
    defer a.free(malformed);
    malformed[malformed.len - 1] = 2;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), malformed));
    const projection = try serializeTextProjectionSchema(a, current);
    defer a.free(projection);
    current.requires_json_expressions = false;
    const ordinary = try serializeTextProjectionSchema(a, current);
    defer a.free(ordinary);
    try std.testing.expectEqualSlices(u8, projection, ordinary);
    const old = try serializeSchemaFormat(a, current, 29);
    defer a.free(old);
    const previous = try deserializeSchema(a, old);
    defer freeSchema(a, previous);
    try std.testing.expect(!previous.requires_json_expressions);
    current.requires_json_expressions = true;
    current.requires_public_schema = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system SQL durable numeric functions fence old schema readers" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_numeric_functions = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 27));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_numeric_functions);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    const projection = try serializeTextProjectionSchema(a, current);
    defer a.free(projection);
    current.requires_numeric_functions = false;
    const ordinary_projection = try serializeTextProjectionSchema(a, current);
    defer a.free(ordinary_projection);
    try std.testing.expectEqualSlices(u8, projection, ordinary_projection);
    const old = try serializeSchemaFormat(a, current, 27);
    defer a.free(old);
    const loaded = try deserializeSchema(a, old);
    defer freeSchema(a, loaded);
    try std.testing.expect(!loaded.requires_numeric_functions);
    current.requires_numeric_functions = true;
    current.requires_public_schema = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system SQL durable text expressions fence old schema readers" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_text_expressions = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 26));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_text_expressions);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    const projection = try serializeTextProjectionSchema(a, current);
    defer a.free(projection);
    current.requires_text_expressions = false;
    const ordinary_projection = try serializeTextProjectionSchema(a, current);
    defer a.free(ordinary_projection);
    try std.testing.expectEqualSlices(u8, projection, ordinary_projection);
    const old = try serializeSchemaFormat(a, current, 26);
    defer a.free(old);
    const loaded = try deserializeSchema(a, old);
    defer freeSchema(a, loaded);
    try std.testing.expect(!loaded.requires_text_expressions);
    current.requires_text_expressions = true;
    current.requires_public_schema = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system SQL immutable index constant membership fences old schema readers" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_constant_index_predicates = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 25));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_constant_index_predicates);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    const typed_projection = try serializeTextProjectionSchema(a, current);
    defer a.free(typed_projection);
    current.requires_constant_index_predicates = false;
    const ordinary_projection = try serializeTextProjectionSchema(a, current);
    defer a.free(ordinary_projection);
    try std.testing.expectEqualSlices(u8, typed_projection, ordinary_projection);
    const ordinary = try serializeSchemaFormat(a, current, 25);
    defer a.free(ordinary);
    const old = try deserializeSchema(a, ordinary);
    defer freeSchema(a, old);
    try std.testing.expect(!old.requires_constant_index_predicates);
    current.requires_constant_index_predicates = true;
    current.requires_public_schema = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system array constructors independently fence old readers and survive immutable schemas" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_array_expressions = true, .requires_array_constructors = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 24));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_array_constructors);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    current.requires_array_constructors = false;
    const previous = try serializeSchemaFormat(a, current, 24);
    defer a.free(previous);
    const old = try deserializeSchema(a, previous);
    defer freeSchema(a, old);
    try std.testing.expect(!old.requires_array_constructors);
    try std.testing.expect(old.requires_array_expressions);
    const plain = try serializeTextProjectionSchema(a, current);
    defer a.free(plain);
    current.requires_array_constructors = true;
    const typed = try serializeTextProjectionSchema(a, current);
    defer a.free(typed);
    try std.testing.expectEqualSlices(u8, plain, typed);
    current.requires_array_expressions = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system array programs fence readers without array columns" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_array_expressions = true };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 23));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_array_expressions);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] = 2;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    current.requires_array_expressions = false;
    const previous = try serializeSchemaFormat(a, current, 23);
    defer a.free(previous);
    const old = try deserializeSchema(a, previous);
    defer freeSchema(a, old);
    try std.testing.expect(!old.requires_array_expressions);
    const plain = try serializeTextProjectionSchema(a, current);
    defer a.free(plain);
    current.requires_array_expressions = true;
    const typed = try serializeTextProjectionSchema(a, current);
    defer a.free(typed);
    try std.testing.expectEqualSlices(u8, plain, typed);
    current.requires_public_schema = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system NUMERIC modifiers survive immutable schemas and reject older or corrupt layouts" {
    const a = std.testing.allocator;
    var current: TableSchema = .{
        .storage_mode = .relational,
        .requires_public_schema = true,
        .requires_numeric_modifiers = true,
        .relational_columns = &.{
            .{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric, .numeric_modifier = .{ .precision = 321, .scale = -123 } },
            .{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .numeric, .numeric_modifier = .{ .precision = 2, .scale = 4 } },
        },
    };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 22));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    try std.testing.expectEqual(@as(i16, -123), decoded.relational_columns[0].numeric_modifier.?.scale);
    try std.testing.expectEqual(@as(u16, 2), decoded.relational_columns[1].numeric_modifier.?.precision);
    for (0..bytes.len) |length| {
        const truncated = deserializeSchema(a, bytes[0..length]) catch continue;
        freeSchema(a, truncated);
        return error.TestUnexpectedResult;
    }
    const corrupt = try a.dupe(u8, bytes);
    defer a.free(corrupt);
    const offset = std.mem.indexOf(u8, corrupt, &.{ 1, 65, 1, 133, 255 }).?;
    corrupt[offset + 1] = 0;
    corrupt[offset + 2] = 0;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    @memcpy(corrupt, bytes);
    corrupt[offset] = 2;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(none.allocator(), corrupt));
    @memcpy(corrupt, bytes);
    // Flipping only this flag locates it without fixing the current layout.
    var plain_columns: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric }} };
    const flag_clear = try serializeSchema(a, plain_columns);
    defer a.free(flag_clear);
    plain_columns.requires_numeric_modifiers = true;
    const flag_set = try serializeSchema(a, plain_columns);
    defer a.free(flag_set);
    try std.testing.expectEqual(flag_clear.len, flag_set.len);
    const numeric_flag_offset = bytes.len - (flag_set.len - std.mem.indexOfDiff(u8, flag_clear, flag_set).?);
    try std.testing.expectEqual(@as(u8, 1), bytes[numeric_flag_offset]);
    corrupt[numeric_flag_offset] = 0;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(a, corrupt));
    current.requires_numeric_modifiers = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
    const plain_projection = try serializeTextProjectionSchema(a, current);
    defer a.free(plain_projection);
    current.requires_numeric_modifiers = true;
    current.requires_exact_numeric_expressions = true;
    current.requires_typed_expressions = true;
    const typed_projection = try serializeTextProjectionSchema(a, current);
    defer a.free(typed_projection);
    try std.testing.expectEqualSlices(u8, plain_projection, typed_projection);
}

test "relational index system exact NUMERIC validation fences older readers and strict framing" {
    const a = std.testing.allocator;
    var current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_exact_numeric_validation = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric }} };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(a, current, 21));
    const bytes = try serializeSchema(a, current);
    defer a.free(bytes);
    const decoded = try deserializeSchema(a, bytes);
    defer freeSchema(a, decoded);
    try std.testing.expect(decoded.requires_exact_numeric_validation);
    try std.testing.expect(!decoded.requires_exact_numeric_expressions);
    try std.testing.expect(try schemasEqual(a, current, decoded));
    try std.testing.expectError(error.InvalidFormat, deserializeSchema(a, bytes[0 .. bytes.len - 1]));
    const malformed = try a.dupe(u8, bytes);
    defer a.free(malformed);
    malformed[malformed.len - 1] = 2;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(a, malformed));

    current.requires_exact_numeric_validation = false;
    const old = try serializeSchemaFormat(a, current, 21);
    defer a.free(old);
    const previous = try deserializeSchema(a, old);
    defer freeSchema(a, previous);
    try std.testing.expect(!previous.requires_exact_numeric_validation);
    try std.testing.expect(try schemasEqual(a, current, previous));
    current.requires_exact_numeric_validation = true;
    current.requires_public_schema = false;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
    current.requires_public_schema = true;
    current.relational_columns = &.{};
    try std.testing.expectError(error.InvalidSchema, serializeSchema(a, current));
}

test "relational index system SQL predicate expression capability rejects older encodings" {
    const alloc = std.testing.allocator;
    const current: TableSchema = .{ .storage_mode = .relational, .requires_public_schema = true, .requires_predicate_expressions = true, .relational_columns = &.{.{ .name = "label", .path = "label", .column_type = .string }} };
    try std.testing.expectError(error.UnsupportedVersion, serializeSchemaFormat(alloc, current, 18));
    const bytes = try serializeSchema(alloc, current);
    defer alloc.free(bytes);
    const decoded = try deserializeSchema(alloc, bytes);
    defer freeSchema(alloc, decoded);
    try std.testing.expect(decoded.requires_predicate_expressions);
    try std.testing.expect(!decoded.requires_typed_expressions);
    try std.testing.expect(try schemasEqual(alloc, current, decoded));
    try std.testing.expectError(error.InvalidFormat, deserializeSchema(alloc, bytes[0 .. bytes.len - 1]));
}

test "relational index system SQL schema rejects incompatible descriptors and malformed bytes" {
    const alloc = std.testing.allocator;
    var column: RelationalColumn = .{ .name = "n", .path = "n", .column_type = .integer, .sql_element_type = .int32 };
    var table: TableSchema = .{ .storage_mode = .relational, .relational_columns = &.{column} };
    const encoded = try serializeSchema(alloc, table);
    defer alloc.free(encoded);
    for (0..encoded.len) |length| try std.testing.expectError(error.InvalidFormat, deserializeSchema(alloc, encoded[0..length]));
    const malformed = try alloc.dupe(u8, encoded);
    defer alloc.free(malformed);
    malformed[malformed.len - 2] = 255;
    try std.testing.expectError(error.InvalidSchema, deserializeSchema(alloc, malformed));
    column.sql_element_type = .uuid;
    table.relational_columns = &.{column};
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, table));
    column.sql_element_type = .numeric;
    column.column_type = .number;
    table.relational_columns = &.{column};
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, table));
    table.storage_mode = .document;
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, table));
}

fn sqlTypeSchemaAllocationFailure(alloc: Allocator) !void {
    const columns = [_]RelationalColumn{
        .{ .name = "i", .path = "i", .column_type = .integer, .sql_element_type = .int16 },
        .{ .name = "f", .path = "f", .column_type = .number, .sql_element_type = .float32 },
        .{ .name = "u", .path = "u", .column_type = .string, .sql_element_type = .uuid },
    };
    const bytes = try serializeSchema(alloc, .{ .storage_mode = .relational, .relational_columns = &columns });
    defer alloc.free(bytes);
    const decoded = try deserializeSchema(alloc, bytes);
    defer freeSchema(alloc, decoded);
    try std.testing.expectEqualDeep(@as([]const RelationalColumn, &columns), decoded.relational_columns);
}

test "relational index system SQL schema unwinds every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, sqlTypeSchemaAllocationFailure, .{});
}

test "schema serialization rejects inconsistent relational column catalogs" {
    const alloc = std.testing.allocator;
    const duplicate_names = [_]RelationalColumn{
        .{ .name = "value", .path = "value", .column_type = .string },
        .{ .name = "value", .path = "value_copy", .column_type = .string },
    };
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{
        .storage_mode = .relational,
        .relational_columns = &duplicate_names,
    }));

    const duplicate_paths = [_]RelationalColumn{
        .{ .name = "first", .path = "value", .column_type = .string },
        .{ .name = "second", .path = "value", .column_type = .string },
    };
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{
        .storage_mode = .relational,
        .relational_columns = &duplicate_paths,
    }));

    const inconsistent_json = [_]RelationalColumn{.{
        .name = "payload",
        .path = "payload",
        .column_type = .json,
        .is_json = false,
        .json_kind = .any,
    }};
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{
        .storage_mode = .relational,
        .relational_columns = &inconsistent_json,
    }));
}

test "schema serialization rejects unsorted or duplicate exact fields" {
    const alloc = std.testing.allocator;
    const unsorted = [_]ExactField{
        .{ .source_field = "zeta", .field = "zeta" },
        .{ .source_field = "alpha", .field = "alpha" },
    };
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{ .exact_fields = &unsorted }));

    const duplicate = [_]ExactField{
        .{ .source_field = "alpha", .field = "alpha" },
        .{ .source_field = "alpha", .field = "alpha" },
    };
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{ .exact_fields = &duplicate }));

    const invalid_source_route = [_]ExactField{
        .{ .source_field = "title", .field = "meta.keyword" },
    };
    try std.testing.expectError(error.InvalidSchema, serializeSchema(alloc, .{ .exact_fields = &invalid_source_route }));
}

test "text projection serialization preserves v11 witnesses and excludes declarations" {
    const alloc = std.testing.allocator;
    const templates = [_]DynamicTemplate{.{
        .name = "dates",
        .match_pattern = "*_at",
        .mapping = .{
            .field_type = .datetime,
            .doc_values = true,
            .sortable = true,
            .analyzer = "keyword",
        },
    }};
    const fields = [_]FullTextField{.{
        .path = "created_at",
        .emitted_name = "created_at",
        .analyzer = "keyword",
    }};
    const documents = [_]FullTextDocument{.{
        .name = "doc",
        .fields = &fields,
    }};
    const declared = [_]DeclaredField{.{
        .field = "title.keyword",
        .mapping = .{ .field_type = .keyword, .analyzer = "keyword" },
    }};
    const schema = TableSchema{
        .version = 7,
        .default_type = "doc",
        .dynamic_templates = &templates,
        .declared_fields = &declared,
        .full_text_documents = &documents,
    };

    const projection = try serializeTextProjectionSchema(alloc, schema);
    defer alloc.free(projection);
    var projection_pos: usize = 4;
    try std.testing.expectEqual(@as(u32, 11), readU32(projection, &projection_pos));

    var legacy_schema = schema;
    legacy_schema.declared_fields = &.{};
    const legacy = try serializeSchemaFormat(alloc, legacy_schema, 11);
    defer alloc.free(legacy);
    try std.testing.expectEqualSlices(u8, legacy, projection);

    var without_declaration = schema;
    without_declaration.declared_fields = &.{};
    const projection_without_declaration = try serializeTextProjectionSchema(alloc, without_declaration);
    defer alloc.free(projection_without_declaration);
    try std.testing.expectEqualSlices(u8, projection, projection_without_declaration);

    // Declared/unindexed path lists are v14 storage state. They must neither
    // leak into the v11 witness nor be representable in a pre-v14 encoding.
    const documents_with_paths = [_]FullTextDocument{.{
        .name = "doc",
        .fields = &fields,
        .declared_paths = &.{ "created_at", "stored_only" },
        .unindexed_paths = &.{"stored_only"},
    }};
    var with_paths = schema;
    with_paths.full_text_documents = &documents_with_paths;
    const projection_with_paths = try serializeTextProjectionSchema(alloc, with_paths);
    defer alloc.free(projection_with_paths);
    try std.testing.expectEqualSlices(u8, projection, projection_with_paths);
    try std.testing.expectError(error.InvalidSchema, serializeSchemaFormat(alloc, with_paths, 13));

    const exact_fields = [_]ExactField{.{
        .source_field = "created_at",
        .field = "created_at",
        .mapping = .{
            .field_type = .datetime,
            .doc_values = true,
            .sortable = true,
            .analyzer = "keyword",
        },
    }};
    var with_exact = schema;
    with_exact.exact_fields = &exact_fields;
    const exact_projection = try serializeTextProjectionSchema(alloc, with_exact);
    defer alloc.free(exact_projection);
    var exact_projection_pos: usize = 4;
    try std.testing.expectEqual(@as(u32, 12), readU32(exact_projection, &exact_projection_pos));
    try std.testing.expect(!std.mem.eql(u8, projection, exact_projection));
}

test "schema deserialization cleans initialized mappings on allocation failure" {
    const alloc = std.testing.allocator;
    const templates = [_]DynamicTemplate{
        .{
            .name = "first",
            .match_pattern = "first_*",
            .path_match = "meta.first.*",
            .mapping = .{ .analyzer = "keyword" },
        },
        .{
            .name = "second",
            .unmatch_pattern = "private_*",
            .path_unmatch = "meta.private.*",
            .match_mapping_type = "string",
            .mapping = .{ .analyzer = "standard" },
        },
    };
    const encoded = try serializeSchema(alloc, .{
        .dynamic_templates = &templates,
        .declared_fields = &.{.{
            .field = "title.keyword",
            .mapping = .{ .field_type = .keyword, .analyzer = "keyword" },
        }},
        .storage_mode = .relational,
        .relational_columns = &.{.{ .name = "title", .path = "title", .column_type = .string }},
        .full_text_documents = &.{
            .{
                .name = "row",
                .fields = &.{.{ .path = "title", .emitted_name = "title.keyword", .analyzer = "keyword", .include_in_all = true }},
                .dynamic_rules = &.{.{ .parent_path = "meta", .segment_pattern = "*", .relative_path = "value", .variants = &.{.{ .suffix = "keyword", .analyzer = "keyword", .include_in_all = true }} }},
                .open_dynamic_paths = &.{"meta.open"},
                .infer_type_dynamic_paths = &.{"meta.inferred"},
                .declared_paths = &.{"title"},
                .unindexed_paths = &.{"private"},
            },
            .{ .name = "second", .fields = &.{.{ .path = "title", .emitted_name = "title", .analyzer = "standard" }} },
        },
        .index_sort = &.{.{ .field = "title.keyword", .desc = false }},
    });
    defer alloc.free(encoded);

    const Runner = struct {
        fn run(failing_alloc: Allocator, data: []const u8) !void {
            const schema = try deserializeSchema(failing_alloc, data);
            defer freeSchema(failing_alloc, schema);
            const roundtrip = try serializeSchema(failing_alloc, schema);
            defer failing_alloc.free(roundtrip);
            try std.testing.expectEqualSlices(u8, data, roundtrip);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Runner.run, .{encoded});
}

test "schema save/load via DocStore" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "schema-store");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    // No schema initially
    const none = try loadSchema(&store, alloc);
    try std.testing.expect(none == null);

    // Save and reload
    const schema = TableSchema{ .version = 7, .default_type = "doc" };
    try std.testing.expect(try saveSchema(&store, alloc, schema));
    const saved_sequence = store.lastReplaySequence(0);
    try std.testing.expect(!try saveSchema(&store, alloc, schema));
    try std.testing.expectEqual(saved_sequence, store.lastReplaySequence(0));

    const loaded = (try loadSchema(&store, alloc)).?;
    defer freeSchema(alloc, loaded);
    try std.testing.expectEqual(@as(u32, 7), loaded.version);
    try std.testing.expectEqualStrings("doc", loaded.default_type);

    const loaded_v7 = (try loadSchemaVersion(&store, alloc, 7)).?;
    defer freeSchema(alloc, loaded_v7);
    try std.testing.expectEqual(@as(u32, 7), loaded_v7.version);
}

test "schema and generation metadata commit in one transaction" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "schema-metadata-atomic");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    const public_key = "\x00\x00__metadata__:schema_json_test";
    const public_json = "{\"version\":9}";
    try std.testing.expect(try saveSchemaWithMetadata(
        &store,
        alloc,
        .{ .version = 9, .default_type = "row", .storage_mode = .relational },
        &.{.{ .key = public_key, .value = public_json }},
        &.{},
    ));

    const loaded = (try loadSchema(&store, alloc)).?;
    defer freeSchema(alloc, loaded);
    try std.testing.expectEqual(@as(u32, 9), loaded.version);
    try std.testing.expectEqual(StorageMode.relational, loaded.storage_mode);
    const stored_public = try store.get(alloc, public_key);
    defer alloc.free(stored_public);
    try std.testing.expectEqualStrings(public_json, stored_public);

    try std.testing.expect(!try saveSchemaWithMetadata(&store, alloc, loaded, &.{}, &.{public_key}));
    try std.testing.expectError(error.NotFound, store.get(alloc, public_key));
}

test "relational index system schema rehydration proves every durable effect" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "schema-rehydration-proof");
    defer alloc.free(path);
    defer cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    const active_public = "\x00\x00__metadata__:schema_json_test";
    const participant_key = "\x00\x00__metadata__:participant_test";
    const absent_key = "\x00\x00__metadata__:absent_test";
    const outbox_key = "\x00\x00__metadata__:ha_outbox_test";
    const value = "durable";
    const table_schema = TableSchema{ .version = 9, .default_type = "doc" };
    const writes = [_]docstore.KVPair{
        .{ .key = active_public, .value = value },
        .{ .key = participant_key, .value = value },
    };
    _ = try saveSchemaWithMetadata(&store, alloc, table_schema, &writes, &.{});
    const encoded = try serializeSchema(alloc, table_schema);
    defer alloc.free(encoded);
    const Participant = struct {
        bytes: []const u8 = value,
        remove: []const u8 = absent_key,
        pub fn stageChanges(self: @This(), txn: anytype) !void {
            // Exercise the full read-only interface used by catalog effects.
            var cursor = try txn.openCursor();
            defer cursor.close();
            try txn.put(participant_key, self.bytes);
            try txn.delete(self.remove);
        }
    };
    try std.testing.expect(try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &writes, &.{absent_key}, Participant{}));
    try std.testing.expect(!try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &writes, &.{}, Participant{ .bytes = "changed" }));
    try std.testing.expect(!try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &writes, &.{}, Participant{ .remove = participant_key }));
    try std.testing.expect(!try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &.{.{ .key = outbox_key, .value = value }}, &.{}, Participant{}));
    try std.testing.expect(!try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &writes, &.{active_public}, Participant{}));
    const retained = try store.get(alloc, participant_key);
    defer alloc.free(retained);
    try std.testing.expectEqualStrings(value, retained);
    try std.testing.expectError(error.NotFound, store.get(alloc, outbox_key));
    try store.put(outbox_key, value);
    try std.testing.expect(try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &.{.{ .key = outbox_key, .value = value }}, &.{}, Participant{}));
    try std.testing.expect(!try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &.{.{ .key = outbox_key, .value = "new event" }}, &.{}, Participant{}));
    try store.delete(participant_key);
    try std.testing.expect(!try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &.{}, &.{}, Participant{}));
    try store.put(participant_key, value);
    const versioned_key = try schemaVersionKeyAlloc(alloc, 9);
    defer alloc.free(versioned_key);
    try store.delete(versioned_key);
    try std.testing.expect(!try encodedSchemaMetadataUnchanged(&store, alloc, 9, encoded, &writes, &.{}, Participant{}));
}

test "schema preserves versioned history in DocStore" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "schema-history");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    _ = try saveSchema(&store, alloc, .{ .version = 0, .default_type = "doc_v0" });
    _ = try saveSchema(&store, alloc, .{ .version = 1, .default_type = "doc_v1" });

    const active = (try loadSchema(&store, alloc)).?;
    defer freeSchema(alloc, active);
    try std.testing.expectEqual(@as(u32, 1), active.version);
    try std.testing.expectEqualStrings("doc_v1", active.default_type);

    const previous = (try loadSchemaVersion(&store, alloc, 0)).?;
    defer freeSchema(alloc, previous);
    try std.testing.expectEqual(@as(u32, 0), previous.version);
    try std.testing.expectEqualStrings("doc_v0", previous.default_type);
}

test "schema format-only retries preserve immutable epoch bytes and commit metadata" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "schema-format-retry");
    defer alloc.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();

    const schema: TableSchema = .{ .version = 4, .default_type = "doc" };
    const versioned_key = try schemaVersionKeyAlloc(alloc, schema.version);
    defer alloc.free(versioned_key);
    for ([_]u32{ 11, 12 }) |format| {
        const original = try serializeSchemaFormat(alloc, schema, format);
        defer alloc.free(original);
        try store.put(schema_key, original);
        try store.put(versioned_key, original);
        for (0..3) |_| {
            try std.testing.expect(!try saveSchemaWithMetadata(&store, alloc, schema, &.{.{
                .key = "retry-metadata",
                .value = "published",
            }}, &.{}));
            for ([_][]const u8{ schema_key, versioned_key }) |key| {
                const actual = try store.get(alloc, key);
                defer alloc.free(actual);
                try std.testing.expectEqualSlices(u8, original, actual);
            }
        }
        const metadata = try store.get(alloc, "retry-metadata");
        defer alloc.free(metadata);
        try std.testing.expectEqualStrings("published", metadata);
        var changed = schema;
        changed.default_type = "other";
        try std.testing.expectError(error.ImmutableSchemaVersionConflict, saveSchema(&store, alloc, changed));
        changed = schema;
        changed.requires_public_schema = true;
        try std.testing.expectError(error.ImmutableSchemaVersionConflict, saveSchema(&store, alloc, changed));
        const current = try serializeSchema(alloc, schema);
        defer alloc.free(current);
        try std.testing.expectError(error.InvalidFormat, encodedSchemasEqual(alloc, original[0 .. original.len - 1], current));
    }
}

test "schema epochs reject version reuse and active regression" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "schema-immutable-epochs");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    _ = try saveSchema(&store, alloc, .{ .version = 4, .default_type = "v4" });
    try std.testing.expectError(
        error.ImmutableSchemaVersionConflict,
        saveSchema(&store, alloc, .{ .version = 4, .default_type = "different" }),
    );
    _ = try saveSchema(&store, alloc, .{ .version = 5, .default_type = "v5" });
    try std.testing.expectError(
        error.SchemaVersionRegression,
        saveSchema(&store, alloc, .{ .version = 4, .default_type = "v4" }),
    );
}

test "schema copy includes versioned history" {
    const alloc = std.testing.allocator;
    const src_path = try tempTestPath(alloc, "schema-copy-src");
    defer alloc.free(src_path);
    cleanupTestDir(src_path);
    defer cleanupTestDir(src_path);

    const dst_path = try tempTestPath(alloc, "schema-copy-dst");
    defer alloc.free(dst_path);
    cleanupTestDir(dst_path);
    defer cleanupTestDir(dst_path);

    var src = try DocStore.open(alloc, src_path, .{});
    defer src.close();
    var dst = try DocStore.open(alloc, dst_path, .{});
    defer dst.close();

    _ = try saveSchema(&src, alloc, .{ .version = 0, .default_type = "doc_v0" });
    _ = try saveSchema(&src, alloc, .{ .version = 1, .default_type = "doc_v1" });
    try copySchemas(&src, &dst, alloc);

    const active = (try loadSchema(&dst, alloc)).?;
    defer freeSchema(alloc, active);
    try std.testing.expectEqual(@as(u32, 1), active.version);
    try std.testing.expectEqualStrings("doc_v1", active.default_type);

    const previous = (try loadSchemaVersion(&dst, alloc, 0)).?;
    defer freeSchema(alloc, previous);
    try std.testing.expectEqual(@as(u32, 0), previous.version);
    try std.testing.expectEqualStrings("doc_v0", previous.default_type);
}

test "schema save upgrades legacy active-only schema into versioned history" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "schema-legacy-upgrade");
    defer alloc.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);

    var store = try DocStore.open(alloc, path, .{});
    defer store.close();

    const legacy_data = try serializeSchema(alloc, .{ .version = 0, .default_type = "legacy_v0" });
    defer alloc.free(legacy_data);
    try store.put(schema_key, legacy_data);

    _ = try saveSchema(&store, alloc, .{ .version = 1, .default_type = "next_v1" });

    const active = (try loadSchema(&store, alloc)).?;
    defer freeSchema(alloc, active);
    try std.testing.expectEqual(@as(u32, 1), active.version);
    try std.testing.expectEqualStrings("next_v1", active.default_type);

    const previous = (try loadSchemaVersion(&store, alloc, 0)).?;
    defer freeSchema(alloc, previous);
    try std.testing.expectEqual(@as(u32, 0), previous.version);
    try std.testing.expectEqualStrings("legacy_v0", previous.default_type);
}

test "schema save/load via memory backend store" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();

    const none = try loadSchema(runtime, alloc);
    try std.testing.expect(none == null);

    const schema = TableSchema{ .version = 11, .default_type = "memdoc" };
    _ = try saveSchema(runtime, alloc, schema);

    const loaded = (try loadSchema(runtime, alloc)).?;
    defer freeSchema(alloc, loaded);
    try std.testing.expectEqual(@as(u32, 11), loaded.version);
    try std.testing.expectEqualStrings("memdoc", loaded.default_type);
}

test "schema save/load via lsm backend store" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 2 });
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();

    const none = try loadSchema(runtime, alloc);
    try std.testing.expect(none == null);

    const schema = TableSchema{ .version = 12, .default_type = "lsmdoc" };
    _ = try saveSchema(runtime, alloc, schema);

    const loaded = (try loadSchema(runtime, alloc)).?;
    defer freeSchema(alloc, loaded);
    try std.testing.expectEqual(@as(u32, 12), loaded.version);
    try std.testing.expectEqualStrings("lsmdoc", loaded.default_type);
}

test "glob matching" {
    // Exact
    try std.testing.expect(globMatch("hello", "hello"));
    try std.testing.expect(!globMatch("hello", "world"));

    // Wildcard *
    try std.testing.expect(globMatch("*_embedding", "title_embedding"));
    try std.testing.expect(globMatch("*_embedding", "desc_embedding"));
    try std.testing.expect(!globMatch("*_embedding", "title_text"));

    // Wildcard ?
    try std.testing.expect(globMatch("doc?", "doc1"));
    try std.testing.expect(globMatch("doc?", "docA"));
    try std.testing.expect(!globMatch("doc?", "doc12"));

    // Mixed
    try std.testing.expect(globMatch("*.embedding.*", "field.embedding.vector"));
    try std.testing.expect(!globMatch("*.embedding.*", "field.text.vector"));
}

test "runtime schema field capability helpers classify mapped sortability" {
    const keyword = FieldMapping{
        .field_type = .keyword,
        .do_index = true,
        .doc_values = true,
        .sortable = true,
        .analyzer = "keyword",
    };
    const text = FieldMapping{
        .field_type = .text,
        .do_index = true,
        .doc_values = true,
        .sortable = true,
        .analyzer = "standard",
    };
    const missing_doc_values = FieldMapping{
        .field_type = .numeric,
        .do_index = true,
        .doc_values = false,
        .sortable = true,
        .analyzer = "keyword",
    };
    const non_sortable = FieldMapping{
        .field_type = .datetime,
        .do_index = true,
        .doc_values = true,
        .sortable = false,
        .analyzer = "keyword",
    };
    const geo = FieldMapping{
        .field_type = .geopoint,
        .do_index = true,
        .doc_values = true,
        .sortable = false,
        .analyzer = "standard",
    };
    const geo_missing_doc_values = FieldMapping{
        .field_type = .geopoint,
        .do_index = true,
        .doc_values = false,
        .sortable = false,
        .analyzer = "standard",
    };

    try std.testing.expect(fieldTypeIsSortableScalar(.keyword));
    try std.testing.expect(fieldTypeIsSortableScalar(.datetime));
    try std.testing.expect(!fieldTypeIsSortableScalar(.text));
    try std.testing.expect(!fieldTypeIsSortableScalar(.geopoint));
    try std.testing.expect(mappingIsFilterable(keyword));
    try std.testing.expect(mappingIsFilterable(geo));
    try std.testing.expect(!mappingIsFilterable(geo_missing_doc_values));
    try std.testing.expect(mappingIsAggregatable(keyword));
    try std.testing.expect(mappingIsSortable(keyword));
    try std.testing.expect(!mappingIsSortable(text));
    try std.testing.expect(!mappingIsSortable(geo));
    try std.testing.expect(!mappingIsAggregatable(text));
    try std.testing.expect(mappingHasNativeDocValues(keyword));
    try std.testing.expect(mappingHasNativeDocValues(geo));
    try std.testing.expect(!mappingHasNativeDocValues(geo_missing_doc_values));
    try std.testing.expectEqualStrings("declared", mappingQueryabilityStateName(keyword));
    try std.testing.expectEqualStrings("declared", mappingQueryabilityStateName(geo));
    try std.testing.expectEqualStrings("non_scalar", mappingQueryabilityStateName(text));
    try std.testing.expectEqualStrings("missing_doc_values", mappingQueryabilityStateName(missing_doc_values));
    try std.testing.expectEqualStrings("missing_doc_values", mappingQueryabilityStateName(geo_missing_doc_values));
    try std.testing.expectEqualStrings("non_sortable", mappingQueryabilityStateName(non_sortable));
}

test "runtime schema exact dynamic template path is conservative" {
    const exact = DynamicTemplate{
        .name = "created",
        .path_match = "meta.created_at",
        .match_pattern = "created_at",
        .mapping = .{ .field_type = .datetime, .doc_values = true, .sortable = true },
    };
    const wildcard = DynamicTemplate{
        .name = "dates",
        .path_match = "meta.*_at",
        .mapping = .{ .field_type = .datetime, .doc_values = true, .sortable = true },
    };
    const excluded = DynamicTemplate{
        .name = "excluded",
        .path_match = "meta.created_at",
        .path_unmatch = "meta.private.*",
        .mapping = .{ .field_type = .datetime, .doc_values = true, .sortable = true },
    };
    const mismatched_field = DynamicTemplate{
        .name = "mismatch",
        .path_match = "meta.created_at",
        .match_pattern = "updated_at",
        .mapping = .{ .field_type = .datetime, .doc_values = true, .sortable = true },
    };

    try std.testing.expectEqualStrings("meta.created_at", exactDynamicTemplatePath(exact).?);
    try std.testing.expect(exactDynamicTemplatePath(wildcard) == null);
    try std.testing.expect(exactDynamicTemplatePath(excluded) == null);
    try std.testing.expect(exactDynamicTemplatePath(mismatched_field) == null);
}

test "runtime schema field capability model carries provenance and index sort membership" {
    const index_sort = [_]IndexSortField{
        .{ .field = "meta.created_at", .desc = true },
        .{ .field = "_id", .desc = false },
    };
    const tmpl = DynamicTemplate{
        .name = "created",
        .path_match = "meta.created_at",
        .mapping = .{ .field_type = .datetime, .doc_values = true, .sortable = true, .analyzer = "keyword" },
    };
    const text_field = FullTextField{
        .path = "title",
        .emitted_name = "title",
        .analyzer = "english",
    };
    const templates = [_]DynamicTemplate{tmpl};
    const schema = TableSchema{
        .dynamic_templates = &templates,
        .index_sort = &index_sort,
    };

    const id_capability = reservedIdFieldCapability(schema);
    try std.testing.expectEqualStrings("_id", id_capability.field.?);
    try std.testing.expectEqual(AntflyType.keyword, id_capability.field_type);
    try std.testing.expect(id_capability.sortable);
    try std.testing.expectEqualStrings("identity_metadata", id_capability.doc_value_coverage);
    try std.testing.expectEqualStrings("accelerated", id_capability.sort_lifecycle_state);
    try std.testing.expectEqual(@as(usize, 1), id_capability.index_sort.?.position);
    try std.testing.expect(!id_capability.index_sort.?.desc);

    const dynamic_capability = dynamicTemplateFieldCapability(schema, tmpl);
    try std.testing.expectEqualStrings("created", dynamic_capability.name.?);
    try std.testing.expectEqualStrings("meta.created_at", dynamic_capability.field.?);
    try std.testing.expectEqual(AntflyType.datetime, dynamic_capability.field_type);
    try std.testing.expect(dynamic_capability.filterable);
    try std.testing.expect(dynamic_capability.aggregatable);
    try std.testing.expect(dynamic_capability.sortable);
    try std.testing.expectEqualStrings("dynamic_template", dynamic_capability.provenance);
    try std.testing.expectEqualStrings("declared", dynamic_capability.queryability_state);
    try std.testing.expectEqualStrings("declared", dynamic_capability.sort_lifecycle_state);
    try std.testing.expectEqual(@as(usize, 0), dynamic_capability.index_sort.?.position);
    try std.testing.expect(dynamic_capability.index_sort.?.desc);

    const text_capability = fullTextFieldCapability(schema, "doc", text_field);
    try std.testing.expectEqualStrings("title", text_capability.field.?);
    try std.testing.expectEqualStrings("doc", text_capability.document_schema.?);
    try std.testing.expectEqual(AntflyType.text, text_capability.field_type);
    try std.testing.expect(text_capability.searchable);
    try std.testing.expect(!text_capability.sortable);
    try std.testing.expectEqualStrings("document_schema", text_capability.provenance);
    try std.testing.expectEqualStrings("text_search_only", text_capability.queryability_state);
    try std.testing.expectEqualStrings("unsupported", text_capability.sort_lifecycle_state);
    try std.testing.expect(text_capability.index_sort == null);

    const observed_capability = observedDynamicFieldCapability(schema, "meta.created_at", tmpl.mapping);
    try std.testing.expectEqualStrings("meta.created_at", observed_capability.field.?);
    try std.testing.expectEqual(AntflyType.datetime, observed_capability.field_type);
    try std.testing.expect(observed_capability.filterable);
    try std.testing.expect(observed_capability.aggregatable);
    try std.testing.expect(observed_capability.sortable);
    try std.testing.expectEqualStrings("observed_declared", observed_capability.doc_value_coverage);
    try std.testing.expectEqualStrings("observed_dynamic", observed_capability.provenance);
    try std.testing.expectEqualStrings("declared", observed_capability.queryability_state);
    try std.testing.expectEqualStrings("indexed", observed_capability.sort_lifecycle_state);
    try std.testing.expectEqual(@as(usize, 0), observed_capability.index_sort.?.position);
    try std.testing.expect(observed_capability.index_sort.?.desc);
}

test "runtime schema field capability matrix enumerates shared capabilities" {
    const alloc = std.testing.allocator;
    const templates = [_]DynamicTemplate{.{
        .name = "created",
        .path_match = "created_at",
        .mapping = .{ .field_type = .datetime, .doc_values = true, .sortable = true, .analyzer = "keyword" },
    }};
    const fields = [_]FullTextField{
        .{ .path = "created_at", .emitted_name = "created_at", .analyzer = "keyword" },
        .{ .path = "title", .emitted_name = "title", .analyzer = "english" },
        .{ .path = "title", .emitted_name = "title.keyword", .analyzer = "keyword" },
        .{ .path = "_id", .emitted_name = "_id", .analyzer = "keyword" },
    };
    const docs = [_]FullTextDocument{.{
        .name = "doc",
        .fields = &fields,
    }};
    const index_sort = [_]IndexSortField{
        .{ .field = "created_at", .desc = true },
        .{ .field = "_id", .desc = false },
    };
    const schema = TableSchema{
        .dynamic_templates = &templates,
        .full_text_documents = &docs,
        .index_sort = &index_sort,
    };

    const capabilities = try fieldCapabilitiesAlloc(alloc, schema);
    defer freeFieldCapabilities(alloc, capabilities);

    try std.testing.expectEqual(@as(usize, 4), capabilities.len);
    try std.testing.expectEqualStrings("_id", capabilities[0].field.?);
    try std.testing.expectEqualStrings("reserved", capabilities[0].provenance);
    try std.testing.expectEqualStrings("accelerated", capabilities[0].sort_lifecycle_state);
    try std.testing.expectEqual(@as(usize, 1), capabilities[0].index_sort.?.position);

    try std.testing.expectEqualStrings("created", capabilities[1].name.?);
    try std.testing.expectEqualStrings("created_at", capabilities[1].field.?);
    try std.testing.expectEqualStrings("dynamic_template", capabilities[1].provenance);
    try std.testing.expect(capabilities[1].sortable);
    try std.testing.expectEqualStrings("declared", capabilities[1].sort_lifecycle_state);
    try std.testing.expectEqual(@as(usize, 0), capabilities[1].index_sort.?.position);

    try std.testing.expectEqualStrings("title", capabilities[2].field.?);
    try std.testing.expectEqualStrings("document_schema", capabilities[2].provenance);
    try std.testing.expectEqual(AntflyType.text, capabilities[2].field_type);
    try std.testing.expectEqualStrings("text_search_only", capabilities[2].queryability_state);
    try std.testing.expectEqualStrings("unsupported", capabilities[2].sort_lifecycle_state);
    try std.testing.expect(capabilities[2].index_sort == null);

    try std.testing.expectEqualStrings("title.keyword", capabilities[3].field.?);
    try std.testing.expectEqualStrings("title.keyword", capabilities[3].emitted_name.?);
    try std.testing.expectEqualStrings("document_schema", capabilities[3].provenance);
    try std.testing.expectEqual(AntflyType.keyword, capabilities[3].field_type);
    try std.testing.expect(capabilities[3].filterable);
    try std.testing.expect(!capabilities[3].doc_values);
    try std.testing.expect(!capabilities[3].sortable);
    try std.testing.expectEqualStrings("missing_doc_values", capabilities[3].queryability_state);
    try std.testing.expectEqualStrings("unsupported", capabilities[3].sort_lifecycle_state);
}

test "dynamic template field resolution" {
    const templates = [_]DynamicTemplate{
        .{
            .name = "embeddings",
            .match_pattern = "*_embedding",
            .mapping = .{ .field_type = .embedding, .doc_values = true, .sortable = false },
        },
        .{
            .name = "keywords",
            .match_pattern = "*_id",
            .mapping = .{ .field_type = .keyword, .doc_values = true, .sortable = true },
        },
    };

    const schema = TableSchema{
        .dynamic_templates = &templates,
        .enforce_types = true,
    };

    const emb = resolveFieldType(schema, "title_embedding");
    try std.testing.expect(emb != null);
    try std.testing.expectEqual(AntflyType.embedding, emb.?.field_type);
    try std.testing.expect(emb.?.doc_values);

    const kw = resolveFieldType(schema, "user_id");
    try std.testing.expect(kw != null);
    try std.testing.expectEqual(AntflyType.keyword, kw.?.field_type);
    try std.testing.expect(kw.?.sortable);

    const unknown = resolveFieldType(schema, "random_field");
    try std.testing.expect(unknown == null);

    // Validation: enforce_types rejects unknown fields
    const result = validateFields(schema, &.{"random_field"});
    try std.testing.expectError(error.UnknownFieldType, result);

    // Known fields pass validation
    try validateFields(schema, &.{"title_embedding"});
}

test "dynamic template selector and mapping-option resolution" {
    const templates = [_]DynamicTemplate{
        .{
            .name = "dates",
            .match_pattern = "*_at",
            .unmatch_pattern = "skip_*",
            .path_match = "meta.*",
            .path_unmatch = "meta.private.*",
            .match_mapping_type = "date",
            .mapping = .{
                .field_type = .datetime,
                .do_index = false,
                .store = false,
                .doc_values = true,
                .sortable = true,
                .include_in_all = false,
                .analyzer = "keyword",
            },
        },
        .{
            .name = "keywords",
            .path_match = "meta.tags.*",
            .match_mapping_type = "string",
            .mapping = .{
                .field_type = .keyword,
                .include_in_all = true,
                .analyzer = "keyword",
            },
        },
    };

    const schema = TableSchema{ .dynamic_templates = &templates };

    const created = resolveFieldTypeForValue(schema, "meta.created_at", .{ .string = "2026-01-03T00:00:00Z" });
    try std.testing.expect(created != null);
    try std.testing.expectEqual(AntflyType.datetime, created.?.field_type);
    try std.testing.expect(!created.?.do_index);
    try std.testing.expect(created.?.doc_values);
    try std.testing.expect(created.?.sortable);
    try std.testing.expectEqualStrings("keyword", created.?.analyzer);

    try std.testing.expect(resolveFieldTypeForValue(schema, "meta.skip_created_at", .{ .string = "2026-01-03T00:00:00Z" }) == null);
    try std.testing.expect(resolveFieldTypeForValue(schema, "meta.private.created_at", .{ .string = "2026-01-03T00:00:00Z" }) == null);
    try std.testing.expect(resolveFieldTypeForValue(schema, "meta.created_at", .{ .string = "not-a-date" }) == null);
    try std.testing.expect(resolveFieldType(schema, "meta.created_at") == null);

    const declared_created = resolveDeclaredFieldType(schema, "meta.created_at");
    try std.testing.expect(declared_created != null);
    try std.testing.expectEqual(AntflyType.datetime, declared_created.?.field_type);
    try std.testing.expect(declared_created.?.doc_values);
    try std.testing.expect(declared_created.?.sortable);
    try std.testing.expect(resolveDeclaredFieldType(schema, "meta.skip_created_at") == null);
    try std.testing.expect(resolveDeclaredFieldType(schema, "meta.private.created_at") == null);

    const tag = resolveFieldTypeForValue(schema, "meta.tags.primary", .{ .string = "alpha" });
    try std.testing.expect(tag != null);
    try std.testing.expectEqual(AntflyType.keyword, tag.?.field_type);
    try std.testing.expect(tag.?.include_in_all);
}

test "sorted exact fields resolve before wildcard templates and find subfields without allocation" {
    const exact_fields = [_]ExactField{
        .{ .source_field = "a", .field = "a", .mapping = .{ .field_type = .keyword } },
        .{ .source_field = "title", .field = "title", .mapping = .{ .field_type = .text } },
        .{ .source_field = "title-other", .field = "title-other", .mapping = .{ .field_type = .text } },
        .{ .source_field = "title", .field = "title.keyword", .mapping = .{ .field_type = .keyword, .sortable = true, .doc_values = true } },
        .{ .source_field = "z", .field = "z", .mapping = .{ .field_type = .boolean } },
    };
    const templates = [_]DynamicTemplate{.{
        .name = "fallback",
        .path_match = "*",
        .mapping = .{ .field_type = .text },
    }};
    const schema = TableSchema{
        .exact_fields = &exact_fields,
        .dynamic_templates = &templates,
    };

    const title = resolveFieldTypeForValue(schema, "title", .{ .string = "hello" }) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(AntflyType.text, title.field_type);
    const keyword = resolveDeclaredFieldType(schema, "title.keyword") orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(AntflyType.keyword, keyword.field_type);
    try std.testing.expect(keyword.sortable);
    try std.testing.expect(resolveSourceFieldTypeForValue(schema, "title.keyword", .{ .string = "nested" }) == null);
    try std.testing.expectEqual(@as(usize, 3), exactSubfieldLowerBound(&exact_fields, "title"));
    try std.testing.expect(findExactField(&exact_fields, "missing") == null);
}

test "parseDateTimeToNs accepts rfc3339 and date-only values" {
    try std.testing.expectEqual(@as(?u64, 15), parseDateTimeToNs("1970-01-01T00:00:00.000000015Z"));
    try std.testing.expectEqual(@as(?u64, 0), parseDateTimeToNs("1970-01-01T01:00:00+01:00"));
    try std.testing.expectEqual(@as(?u64, 0), parseDateTimeToNs("1969-12-31T23:00:00-01:00"));
    try std.testing.expectEqual(@as(?u64, std.time.ns_per_hour), parseDateTimeToNs("1970-01-01t00:00:00-01:00"));
    try std.testing.expectEqual(@as(?u64, 0), parseDateTimeToNs("1970-01-01"));
    try std.testing.expect(parseDateTimeToNs("2024-02-29") != null);
    try std.testing.expect(parseDateTimeToNs("not-a-date") == null);
    try std.testing.expect(parseDateTimeToNs("2023-02-29") == null);
    try std.testing.expect(parseDateTimeToNs("2024-13-01") == null);
    try std.testing.expect(parseDateTimeToNs("2024-04-31") == null);
    try std.testing.expect(parseDateTimeToNs("2024-01-01T24:00:00Z") == null);
    try std.testing.expect(parseDateTimeToNs("2024-01-01T00:60:00Z") == null);
    try std.testing.expect(parseDateTimeToNs("2024-01-01T12:34:60Z") == null);
    try std.testing.expect(parseDateTimeToNs("2024-01-01T23:59:60Z") == null);
    try std.testing.expect(parseDateTimeToNs("2024-01-01T00:00:00.1234567890Z") == null);
    try std.testing.expect(parseDateTimeToNs("1970-01-01T00:00:00+01:00") == null);
    try std.testing.expect(parseDateTimeToNs("1970-01-01T00:00:00+24:00") == null);
    try std.testing.expect(parseDateTimeToNs("1970-01-01T00:00:00+00:60") == null);
    try std.testing.expect(parseDateTimeToNs("9999-12-31") == null);

    const formatted = try formatDateTimeNsAlloc(std.testing.allocator, 15);
    defer std.testing.allocator.free(formatted);
    try std.testing.expectEqualStrings("1970-01-01T00:00:00.000000015Z", formatted);
    try std.testing.expectEqual(@as(?u64, 15), parseDateTimeToNs(formatted));
}

test "schema v02 public binding preserves writer fields and refuses modern conflicts" {
    const alloc = std.testing.allocator;
    const api = @import("../schema/mod.zig");
    const json = @embedFile("testdata/v02-server/schema.json");
    const bytes = @embedFile("testdata/v02-server/schema.asch");
    var parsed = try api.parseValidatedTableSchema(alloc, json);
    defer parsed.deinit(alloc);
    const derived = try api.deriveRuntimeTableSchema(alloc, parsed);
    defer freeSchema(alloc, derived);
    const stored = try deserializeSchema(alloc, bytes);
    defer freeSchema(alloc, stored);
    try std.testing.expect(!stored.requires_public_schema);
    try std.testing.expect(!try schemasEqual(alloc, stored, derived));
    try std.testing.expect(try schemasEqualForPublicBinding(alloc, stored, derived));
    const bound = try deserializeStoredSchema(alloc, bytes, json);
    defer freeSchema(alloc, bound);
    try std.testing.expect(try schemasEqual(alloc, bound, derived));
    var conflict = derived;
    conflict.ttl_duration_ns = 42;
    try std.testing.expect(!try schemasEqualForPublicBinding(alloc, stored, conflict));
    conflict = stored;
    conflict.decoded_format_version = storage_format_version;
    try std.testing.expect(!try schemasEqualForPublicBinding(alloc, conflict, derived));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, deserializeStoredSchema(alloc, bytes, "{\"version\":0,\"default_type\":\"different\"}"));

    const path = try tempTestPath(alloc, "schema-v02-preserved");
    defer alloc.free(path);
    defer cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    const version_key = try schemaVersionKeyAlloc(alloc, 0);
    defer alloc.free(version_key);
    const public_key = try api.versionedSchemaKeyAlloc(alloc, 0);
    defer alloc.free(public_key);
    try store.putBatch(&.{
        .{ .key = schema_key, .value = bytes },
        .{ .key = version_key, .value = bytes },
        .{ .key = "\x00\x00__metadata__:schema_json", .value = json },
        .{ .key = public_key, .value = json },
    }, &.{});
    const active = (try loadSchema(&store, alloc)).?;
    defer freeSchema(alloc, active);
    const historical = (try loadSchemaVersion(&store, alloc, 0)).?;
    defer freeSchema(alloc, historical);
    try std.testing.expect(try schemasEqual(alloc, active, derived));
    try std.testing.expect(try schemasEqual(alloc, historical, derived));
    try std.testing.expect(!try saveSchema(&store, alloc, derived));
    for ([_][]const u8{ schema_key, version_key }) |key| {
        const actual = try store.get(alloc, key);
        defer alloc.free(actual);
        try std.testing.expectEqualSlices(u8, bytes, actual);
    }
}

pub const LogicalDocValues = struct { field: []const u8, mapping: FieldMapping };

/// Prefer an explicitly addressed typed representation. A text source may use
/// one unambiguous raw keyword companion; conflicting alternatives fail closed.
pub fn resolveLogicalDocValues(schema: TableSchema, source: []const u8) ?LogicalDocValues {
    if (resolveDeclaredFieldType(schema, source)) |mapping| {
        if (mappingHasNativeDocValues(mapping) and mapping.field_type != .text and mapping.field_type != .html and mapping.field_type != .substring and mapping.field_type != .search_as_you_type) return .{ .field = source, .mapping = mapping };
    }
    var selected: ?LogicalDocValues = null;
    for (schema.exact_fields) |field| {
        if (!std.mem.eql(u8, field.source_field, source) or !std.mem.eql(u8, field.mapping.analyzer, "keyword") or field.mapping.field_type != .keyword or !mappingHasNativeDocValues(field.mapping)) continue;
        if (selected) |previous| if (!std.mem.eql(u8, previous.field, field.field)) return null;
        selected = .{ .field = field.field, .mapping = field.mapping };
    }
    return selected;
}

/// Conservative source-to-index resolution shared by logical value planning.
/// Every document schema must agree; never infer compatibility from a suffix.
pub fn resolveLogicalTextRepresentation(schema: TableSchema, source: []const u8, analyzer: []const u8) ?[]const u8 {
    if (schema.full_text_documents.len == 0) {
        var selected: ?[]const u8 = null;
        for (schema.exact_fields) |field| {
            if (!std.mem.eql(u8, field.source_field, source) or !field.mapping.do_index or !std.mem.eql(u8, field.mapping.analyzer, analyzer)) continue;
            if (selected) |previous| if (!std.mem.eql(u8, previous, field.field)) return null;
            selected = field.field;
        }
        return selected;
    }
    var selected: ?[]const u8 = null;
    for (schema.full_text_documents) |document| {
        var found: ?[]const u8 = null;
        for (document.fields) |field| {
            if (!std.mem.eql(u8, field.path, source) or !std.mem.eql(u8, field.analyzer, analyzer)) continue;
            if (found != null and !std.mem.eql(u8, found.?, field.emitted_name)) return null;
            found = field.emitted_name;
        }
        if (found == null) return null;
        if (selected != null and !std.mem.eql(u8, selected.?, found.?)) return null;
        selected = found;
    }
    return selected;
}

/// Resolve a declared generated analyzer through its source association. The
/// suffix is the generator's representation contract, never a source-field guess.
pub fn resolveLogicalAutocompleteRoot(schema: TableSchema, source: []const u8) ?[]const u8 {
    var root: ?[]const u8 = null;
    if (resolveLogicalTextRepresentation(schema, source, "search_as_you_type_2gram")) |companion| {
        const suffix = "._2gram";
        if (!std.mem.endsWith(u8, companion, suffix)) return null;
        root = companion[0 .. companion.len - suffix.len];
    }
    // Detailed x-antfly-field mappings also support explicitly named analyzed
    // representations. Their configured analyzer is executable on the root;
    // they do not necessarily emit the shorthand's generated shingle fields.
    for (schema.exact_fields) |field| {
        if (!std.mem.eql(u8, field.source_field, source) or field.mapping.field_type != .search_as_you_type or !field.mapping.do_index) continue;
        if (root) |previous| if (!std.mem.eql(u8, previous, field.field)) return null;
        root = field.field;
    }
    return root;
}

/// Observed emitted fields must recover their source from a declaration; their
/// spelling alone cannot establish that a JSON source property exists.
fn declaredLogicalSource(schema: TableSchema, emitted: []const u8) ?[]const u8 {
    for (schema.exact_fields) |field| if (std.mem.eql(u8, field.field, emitted)) return field.source_field;
    var source: ?[]const u8 = null;
    for (schema.full_text_documents) |doc| for (doc.fields) |field| {
        if (!std.mem.eql(u8, field.emitted_name, emitted)) continue;
        if (source) |previous| if (!std.mem.eql(u8, previous, field.path)) return null;
        source = field.path;
    };
    return source;
}

test "logical query representation resolution rejects ambiguity and preserves explicit fields" {
    const schema: TableSchema = .{ .exact_fields = &.{
        .{ .source_field = "title", .field = "title", .mapping = .{ .field_type = .text, .analyzer = "standard" } },
        .{ .source_field = "title", .field = "title._keyword", .mapping = .{ .field_type = .keyword, .analyzer = "keyword", .doc_values = true, .sortable = true } },
    } };
    try std.testing.expectEqualStrings("title._keyword", resolveLogicalDocValues(schema, "title").?.field);
    try std.testing.expectEqualStrings("title._keyword", resolveLogicalDocValues(schema, "title._keyword").?.field);
    const ambiguous: TableSchema = .{ .exact_fields = &.{
        schema.exact_fields[0],                                                                        schema.exact_fields[1],
        .{ .source_field = "title", .field = "title.raw", .mapping = schema.exact_fields[1].mapping },
    } };
    try std.testing.expect(resolveLogicalDocValues(ambiguous, "title") == null);
    try std.testing.expect(resolveLogicalTextRepresentation(ambiguous, "title", "keyword") == null);
}

test "logical query autocomplete follows named source representations and rejects ambiguity" {
    const schema: TableSchema = .{ .full_text_documents = &.{.{ .name = "doc", .fields = &.{
        .{ .path = "title", .emitted_name = "title.suggest._2gram", .analyzer = "search_as_you_type_2gram" },
    } }} };
    try std.testing.expectEqualStrings("title.suggest", resolveLogicalAutocompleteRoot(schema, "title").?);
    try std.testing.expect(resolveLogicalAutocompleteRoot(schema, "absent") == null);
    const observed = observedDynamicFieldCapability(schema, "title.suggest._2gram", .{ .field_type = .search_as_you_type });
    try std.testing.expectEqualStrings("title", observed.logical_field.?);
    const unknown = observedDynamicFieldCapability(schema, "unknown._2gram", .{ .field_type = .search_as_you_type });
    try std.testing.expect(unknown.logical_field == null);
}

test "logical query named autocomplete supports detailed mappings without generated shingles" {
    const schema: TableSchema = .{
        .exact_fields = &.{
            .{ .source_field = "title", .field = "title", .mapping = .{ .field_type = .text } },
            .{ .source_field = "title", .field = "title.suggest", .mapping = .{ .field_type = .search_as_you_type, .analyzer = "search_as_you_type" } },
        },
        .full_text_documents = &.{.{ .name = "doc", .fields = &.{.{ .path = "title", .emitted_name = "title", .analyzer = "standard" }} }},
    };
    try std.testing.expectEqualStrings("title.suggest", resolveLogicalAutocompleteRoot(schema, "title").?);
    var ambiguous = schema;
    ambiguous.exact_fields = &.{ schema.exact_fields[1], .{ .source_field = "title", .field = "title.other", .mapping = .{ .field_type = .search_as_you_type } } };
    try std.testing.expect(resolveLogicalAutocompleteRoot(ambiguous, "title") == null);
}

test "declared scalar shorthand capabilities retain their logical source" {
    const schema: TableSchema = .{ .declared_fields = &.{
        .{ .field = "size", .mapping = .{ .field_type = .numeric } },
        .{ .field = "modified_at", .mapping = .{ .field_type = .datetime } },
    } };
    for (schema.declared_fields) |field| {
        const capability = declaredFieldCapability(schema, field);
        try std.testing.expectEqualStrings(field.field, capability.logical_field.?);
        try std.testing.expect(!capability.sortable);
    }
}
