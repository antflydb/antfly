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
const record_reader = @import("antfly-json").records;
const ant_json = @import("antfly-json");
const matcher = @import("antfly_matcher");
const metadata_openapi = @import("antfly_metadata_openapi");
const metadata_server_openapi = @import("antfly_metadata_server_openapi");
const tables_api = @import("tables.zig");
const indexes_api = @import("indexes.zig");
const coverage_policy = @import("antfly_local_sources").api_coverage_policy;
const enrichment_config_validation = @import("antfly_local_sources").storage_db_enrichment_config_validation;
const public_index_contract = @import("public_index_contract.zig");
const table_index_config = @import("antfly_local_sources").api_table_index_config;

// `std.fmt.allocPrint` (via `std.Io.Writer.Allocating`) starts from a tiny
// capacity and grows the buffer as it writes, then shrinks it back down in
// `toOwnedSlice` by attempting a `remap` and falling back to alloc+copy+free
// when the remap fails. Under `std.testing.checkAllAllocationFailures`, that
// final shrink's resize/remap outcome is state the test does not control the
// same way on every pass, so the exact number of allocator calls this
// produces is not guaranteed to match across runs, which trips
// `error.NondeterministicMemoryUsage` even though the function itself is
// pure. Measure the exact output length first with a throwaway `Discarding`
// writer, then allocate precisely once and format directly into that buffer
// with a `Writer.fixed`, so there is never a grow-then-shrink step.
fn stringifyJsonAlloc(alloc: std.mem.Allocator, value: anytype) ![]u8 {
    var measure_buf: [256]u8 = undefined;
    var discarding: std.Io.Writer.Discarding = .init(&measure_buf);
    discarding.writer.print("{f}", .{std.json.fmt(value, .{})}) catch |err| switch (err) {
        // Discarding.drain never reports a short write.
        error.WriteFailed => unreachable,
    };
    const len = std.math.cast(usize, discarding.fullCount()) orelse return error.OutOfMemory;
    const out = try alloc.alloc(u8, len);
    errdefer alloc.free(out);
    var fixed_writer = std.Io.Writer.fixed(out);
    fixed_writer.print("{f}", .{std.json.fmt(value, .{})}) catch |err| switch (err) {
        // The buffer was sized exactly for this output by the measuring pass above.
        error.WriteFailed => unreachable,
    };
    std.debug.assert(fixed_writer.end == len);
    return out;
}

pub const CreateTableRequestErrorDisposition = enum {
    bad_request,
    internal_failure,
};

/// Keep the HTTP boundary fail-closed: only errors that are known to describe
/// malformed client input become 400 responses. Allocation, entropy, I/O, and
/// any future operational failures must retain their error identity so the
/// server can surface a 500 and preserve operational observability.
pub fn classifyCreateTableRequestError(err: anyerror) CreateTableRequestErrorDisposition {
    return switch (err) {
        error.InvalidCreateTableRequest,
        error.InvalidTableStorageSettings,
        error.ObjectTablePlacementUnsupported,
        error.ExternalTableReplicationSourcesUnsupported,
        error.RelationalStorageUnavailable,
        error.VectorStoreRequiresLocalSingleShardTable,
        error.ImmutableTableStorageSettings,
        error.VectorStoreRequiresEmptyTable,
        error.CreateTableShardCountOutOfRange,
        error.InvalidCreateTableSchemaRequest,
        error.TableEnrichmentsRequireArtifactEndpoint,
        error.SchemaVersionManagedByBackend,
        error.InvalidSchemaUpdateRequest,
        error.SyntaxError,
        error.UnexpectedEndOfInput,
        error.UnexpectedToken,
        error.InvalidNumber,
        error.Overflow,
        error.InvalidEnumTag,
        error.DuplicateField,
        error.UnknownField,
        error.MissingField,
        error.LengthMismatch,
        error.InvalidCharacter,
        error.ValueTooLong,
        => .bad_request,
        else => .internal_failure,
    };
}

pub fn parseCreateTableRequest(alloc: std.mem.Allocator, body: []const u8) !tables_api.CreateTableRequest {
    return parseCreateTableRequestWithOptions(alloc, body, .{});
}

test "managed enrollment cannot downgrade at ordinary table create or schema mutation" {
    const a = std.testing.allocator;
    inline for (.{ parseCreateTableRequest, tables_api.parseCreateTableRequest, tables_api.parseStoredCreateTableRequest }) |parse| {
        for ([_][]const u8{
            "{\"managed_encryption\":{\"field\":\"notes\"}}",
            "{\"storage_mode\":\"protected_document\"}",
            "{\"storage_mode\":\"protected_relational\",\"indexes\":{}}",
        }) |body| try std.testing.expectError(error.InvalidCreateTableRequest, parse(a, body));
        for ([_][]const u8{
            "{\"schema\":{\"managed_encryption\":{},\"storage_mode\":\"document\"}}",
            "{\"schema\":{\"storage_mode\":\"protected_relational\"}}",
            "{\"schema\":{\"schema\":{\"managed_encryption\":null}}}",
            "{\"schema_json\":\"{\\\"managed_encryption\\\":{}}\"}",
            "{\"read_schema\":{\"managed_encryption\":true}}",
            "{\"read_schema_json\":\"{\\\"storage_mode\\\":\\\"protected_relational\\\"}\"}",
        }) |body| try std.testing.expectError(error.InvalidCreateTableSchemaRequest, parse(a, body));
        // A user-defined document property may have the same name.
        var ordinary = try parse(a, "{\"schema\":{\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"managed_encryption\":{\"type\":\"string\"}}}}}}}");
        defer ordinary.deinit(a);
        try std.testing.expect(std.mem.indexOf(u8, ordinary.schema_json.?, "managed_encryption") != null);
    }
    const schema = @import("antfly_local_sources").schema_table_schema_impl;
    const declared = "{\"storage_mode\":\"document\",\"managed_encryption\":{\"field\":\"notes\"}}";
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, parseSchemaUpdateRequest(a, declared));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, schema.parseSchema(a, declared));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, schema.parseSchema(a, "{\"schema\":{\"managed_encryption\":{}}}"));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, mergeSchemaPatchRequest(a, "{}", declared));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, mergeSchemaPatchRequest(a, declared, "{\"managed_encryption\":null}"));
    const legacy = tables_api.deriveTableRecord("legacy", .{ .schema_json = @constCast(declared) });
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, tables_api.applySchemaMutationRecord(a, &legacy, .replace, "{}"));
}

const EmbeddingInitOptions = @import("antfly_local_sources").inference_managed_embedder.InitOptions;

pub fn parseCreateTableRequestWithOptions(alloc: std.mem.Allocator, body: []const u8, embedding_options: EmbeddingInitOptions) !tables_api.CreateTableRequest {
    if (body.len == 0) return .{ .indexes_json = try coverage_policy.withMissingIncarnationsAlloc(alloc, tables_api.default_indexes_json) };
    if (try @import("relational_index/mutation.zig").normalizeCreateTableBody(alloc, body)) |normalized| {
        defer alloc.free(normalized);
        return parseCreateTableRequest(alloc, normalized);
    }

    // Validate and normalize indexes from the raw request before invoking the
    // generated parser. The generated OpenAPI parser rejects unknown enum
    // values, and this function historically fell back to the more permissive
    // internal parser on any generated-parser error. That allowed an unknown
    // index type to reach catalog publication before local admission rejected
    // it. Performing public index validation first keeps the compatibility
    // fallback without making it an admission bypass.
    var raw_parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, body, .{});
    defer raw_parsed.deinit();
    const raw_root = switch (raw_parsed.value) {
        .object => |object| object,
        else => return error.InvalidCreateTableRequest,
    };
    try tables_api.requireOrdinaryCreateEnvelope(alloc, raw_root);
    if (raw_root.get("sql_persistence") != null) return error.InvalidCreateTableRequest;
    if (raw_root.get("enrichments") != null or raw_root.get("artifact_enrichments") != null) {
        return error.TableEnrichmentsRequireArtifactEndpoint;
    }
    if (raw_root.get("indexes")) |indexes_value| {
        if (indexes_value != .null) try validateCreateTableIndexesValue(indexes_value);
    }
    if (raw_root.get("schema")) |schema_value| {
        if (schema_value != .null) try tables_api.validateCreateSchemaVersion(schema_value, false);
    }

    const external_source = if (raw_root.get("schema")) |schema| external: {
        if (schema != .object) break :external false;
        const source = schema.object.get("base_source") orelse break :external false;
        if (source != .object) break :external false;
        const kind = source.object.get("kind") orelse break :external false;
        break :external kind == .string and std.mem.eql(u8, kind.string, "external");
    } else false;
    const storage_settings: ?@import("antfly_local_sources").common_table_storage.Settings = if (raw_root.get("storage")) |value|
        try @import("antfly_local_sources").common_table_storage.Settings.parse(value)
    else
        null;

    const native_primary = if (storage_settings) |storage| storage.primary_key_policy_id != null else false;
    const include_default_index = !external_source and !native_primary;
    const implicit_indexes = if (include_default_index) tables_api.default_indexes_json else "{}";

    // Use typed OpenAPI parsing for scalar fields (num_shards, description, schema,
    // replication_sources). For indexes, parse from the raw body to preserve
    // type-specific fields (external, dimension, edge_types, etc.) that the
    // generated IndexConfig struct doesn't capture.
    var parsed = metadata_server_openapi.server.parseCreateTableBody(alloc, body) catch |generated_parse_err| switch (generated_parse_err) {
        // An injected or genuine allocation failure here is an operational
        // failure, not malformed client input. Letting it fall through to the
        // compatibility-fallback branch below sends it down a structurally
        // different allocation path (normalization, re-parsing, re-stringifying)
        // with its own failure profile, which made `checkAllAllocationFailures`
        // nondeterministic for this request. Propagate it immediately instead.
        error.OutOfMemory => return error.OutOfMemory,
        else => {
            // Normalize validated public indexes before compatibility admission.
            // Otherwise SDK nulls reach strict coverage/runtime validators first.
            var fallback = fallback: {
                if (raw_root.get("indexes")) |indexes_value| {
                    if (indexes_value != .null) {
                        const normalized_indexes = try normalizeCreateTableIndexesWithDefaults(alloc, indexes_value, include_default_index);
                        defer alloc.free(normalized_indexes);
                        var indexes = try ant_json.parseFromSlice(ant_json.Value, alloc, normalized_indexes, .{});
                        defer indexes.deinit();
                        // Preserve exact schema literal tokens while replacing only
                        // the index object. Neither parsed arena owns the other.
                        var exact = try ant_json.parseFromSlice(ant_json.Value, alloc, body, .{ .parse_numbers = false });
                        defer exact.deinit();
                        exact.value.object.getPtr("indexes").?.* = indexes.value;
                        const normalized_body = try stringifyJsonAlloc(alloc, exact.value);
                        defer alloc.free(normalized_body);
                        // Only our validated normalizer introduced private durable
                        // identities; public input was checked before this branch.
                        break :fallback try tables_api.parseStoredCreateTableRequest(alloc, normalized_body);
                    }
                }
                break :fallback try tables_api.parseCreateTableRequest(alloc, body);
            };
            errdefer fallback.deinit(alloc);
            try validateCreateTableIndexSemantics(
                alloc,
                fallback.indexes_json orelse tables_api.default_indexes_json,
                embedding_options,
            );
            try @import("antfly_local_sources").schema_relational_index_namespace.validate(alloc, fallback.schema_json orelse "", fallback.indexes_json orelse tables_api.default_indexes_json);
            return fallback;
        },
    };
    defer parsed.deinit();

    var req: tables_api.CreateTableRequest = .{};
    req.storage = storage_settings;
    errdefer req.deinit(alloc);

    if (parsed.value.tablespace_name) |name| {
        try @import("antfly_local_sources").system_catalog_domain.validateName(name);
        req.tablespace_name = try alloc.dupe(u8, name);
    }
    if (parsed.value.num_shards) |num_shards| {
        req.num_shards = std.math.cast(u32, num_shards) orelse return error.InvalidCreateTableRequest;
    }
    if (parsed.value.description) |description| {
        req.description = try alloc.dupe(u8, description);
    }

    if (raw_root.get("indexes")) |indexes_value| {
        if (indexes_value != .null)
            req.indexes_json = try normalizeCreateTableIndexesWithDefaults(alloc, indexes_value, include_default_index)
        else
            req.indexes_json = try coverage_policy.withMissingIncarnationsAlloc(alloc, implicit_indexes);
    } else {
        req.indexes_json = try coverage_policy.withMissingIncarnationsAlloc(alloc, implicit_indexes);
    }
    try validateCreateTableIndexSemantics(alloc, req.indexes_json.?, embedding_options);

    // The generated scalar parser and artifact validators use machine
    // numbers. Extract only schema separately so typed literals retain their
    // original tokens instead of rounding before schema validation.
    var exact_schema = try record_reader.parseFromSlice(struct { schema: ?std.json.Value = null }, alloc, body, .{ .ignore_unknown_fields = true, .parse_numbers = false });
    defer exact_schema.deinit();
    if (exact_schema.value.schema) |schema_value| {
        if (schema_value != .null) {
            const raw_schema = try stringifyJsonAlloc(alloc, schema_value);
            defer alloc.free(raw_schema);
            const validated_schema = @import("antfly_local_sources").schema_table_schema_impl.parseCreateSchemaRequest(alloc, raw_schema) catch |err| switch (err) {
                error.InvalidSchemaUpdateRequest => return error.InvalidCreateTableSchemaRequest,
                else => return err,
            };
            defer alloc.free(validated_schema);
            req.schema_json = tables_api.normalizeSchemaVersion(alloc, validated_schema, 0) catch |err| switch (err) {
                error.InvalidSchemaUpdateRequest => return error.InvalidCreateTableSchemaRequest,
                else => return err,
            };
        }
    }
    if (parsed.value.replication_sources) |replication_sources| {
        req.replication_sources_json = try stringifyJsonAlloc(alloc, replication_sources);
    }

    try @import("antfly_local_sources").schema_relational_index_namespace.validate(alloc, req.schema_json orelse "", req.indexes_json.?);

    if (req.num_shards) |num_shards| {
        if (num_shards == 0) return error.InvalidCreateTableRequest;
        if (num_shards > tables_api.max_table_initial_ranges)
            return error.CreateTableShardCountOutOfRange;
    }
    try tables_api.validateObjectCreateDefinition(alloc, req);
    return req;
}

pub fn normalizeCreateTableIndexesValueAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return try normalizeCreateTableIndexesFromValue(alloc, value);
}

pub fn normalizeTableDefinitionIndexesValueAlloc(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidCreateTableRequest,
    };

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var saw_full_text = false;

    var it = object.iterator();
    while (it.next()) |entry| {
        // Table-level enrichment declarations ride beside the indexes as the
        // reserved `enrichments` array (validated by the table's runtime).
        // Other reserved entries are private control state.
        if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) {
            if (entry.value_ptr.* != .array) return error.InvalidCreateTableRequest;
            const canonical = try @import("antfly_local_sources").storage_db_document_content_hash.canonicalJsonValueAlloc(alloc, entry.value_ptr.*);
            defer alloc.free(canonical);
            if (!first) try out.append(alloc, ',');
            first = false;
            try appendJsonString(alloc, &out, entry.key_ptr.*);
            try out.append(alloc, ':');
            try out.appendSlice(alloc, canonical);
            continue;
        }
        if (entry.value_ptr.* != .object) return error.InvalidCreateTableRequest;
        const index_type = extractPublicIndexType(entry.value_ptr.object) orelse "full_text";
        const is_full_text = isPublicFullTextType(index_type);

        if (is_full_text) {
            const artifact_backed = isArtifactBackedFullTextIndex(entry.value_ptr.object);
            // `default` is the released compatibility spelling for the
            // system-owned v0 full-text index. Preserve that mapping without
            // letting it suppress arbitrary named full-text indexes.
            if (std.mem.eql(u8, entry.key_ptr.*, "default") and !artifact_backed) continue;
            if (isReservedFullTextIndexName(entry.key_ptr.*)) {
                if (artifact_backed) return error.InvalidCreateTableRequest;
                saw_full_text = true;
            }
        } else if (isReservedFullTextIndexName(entry.key_ptr.*)) {
            return error.InvalidCreateTableRequest;
        }

        if (entry.value_ptr.object.get("name")) |name_value| {
            if (name_value != .string) return error.InvalidCreateTableRequest;
            if (!std.mem.eql(u8, name_value.string, entry.key_ptr.*)) return error.InvalidCreateTableRequest;
        }

        const normalized = normalizeIndexConfigJson(alloc, entry.value_ptr.object, entry.key_ptr.*, .{
            .include_name = true,
            .default_type = true,
        }) catch |err| switch (err) {
            error.InvalidCreateIndexRequest => return error.InvalidCreateTableRequest,
            else => return err,
        };
        defer alloc.free(normalized);

        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        try out.appendSlice(alloc, normalized);
    }

    if (!saw_full_text) {
        if (!first) try out.append(alloc, ',');
        try appendJsonString(alloc, &out, tables_api.default_full_text_index_name);
        try out.append(alloc, ':');
        try out.appendSlice(alloc, "{\"name\":\"");
        try out.appendSlice(alloc, tables_api.default_full_text_index_name);
        try out.appendSlice(alloc, "\",\"type\":\"full_text\"}");
    }

    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn encodeCreateTableRequest(alloc: std.mem.Allocator, req: tables_api.CreateTableRequest) ![]u8 {
    if (req.sql_persistence != null) return error.InvalidCreateTableRequest;
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    try out.append(alloc, '{');
    var first = true;

    if (req.tablespace_name) |name| try appendField(alloc, &out, "tablespace_name", .{ .string = name }, &first);
    if (req.storage) |storage| {
        const encoded = try std.json.Stringify.valueAlloc(alloc, storage, .{});
        defer alloc.free(encoded);
        try appendRawJsonField(alloc, &out, "storage", encoded, &first);
    }

    if (req.num_shards) |num_shards| {
        try appendField(alloc, &out, "num_shards", .{ .integer = num_shards }, &first);
    }
    if (req.description) |description| {
        try appendField(alloc, &out, "description", .{ .string = description }, &first);
    }
    if (req.indexes_json) |indexes_json| {
        try appendRawJsonField(alloc, &out, "indexes", indexes_json, &first);
    }
    if (req.schema_json) |schema_json| {
        try appendRawJsonField(alloc, &out, "schema", schema_json, &first);
    }
    if (req.replication_sources_json) |replication_sources_json| {
        try appendRawJsonField(alloc, &out, "replication_sources", replication_sources_json, &first);
    }

    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

test "table storage creation intent survives public and internal forwarding" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "{}", "{\"storage\":{}}", "{\"storage\":{\"dense_embeddings\":\"primary_lsm\"}}", "{\"storage\":{\"dense_embeddings\":\"vector_store\"}}" }, 0..) |body, index| {
        var request = try parseCreateTableRequest(alloc, body);
        defer request.deinit(alloc);
        if (index == 0) {
            try std.testing.expect(request.storage == null);
        } else {
            const expected: @import("antfly_local_sources").common_table_storage.DenseEmbeddings = if (index == 3) .vector_store else .primary_lsm;
            try std.testing.expectEqual(expected, request.storage.?.dense_embeddings);
        }
        const public = try encodeCreateTableRequest(alloc, request);
        defer alloc.free(public);
        var public_decoded = try tables_api.parseStoredCreateTableRequest(alloc, public);
        defer public_decoded.deinit(alloc);
        try std.testing.expectEqualDeep(request.storage, public_decoded.storage);
        const internal = try tables_api.encodeStoredCreateTableRequestAlloc(alloc, request);
        defer alloc.free(internal);
        var internal_decoded = try tables_api.parseStoredCreateTableRequest(alloc, internal);
        defer internal_decoded.deinit(alloc);
        try std.testing.expectEqualDeep(request.storage, internal_decoded.storage);
    }
}

pub fn parseSchemaUpdateRequest(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    if (body.len == 0) return error.InvalidSchemaUpdateRequest;
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, body, .{}) catch return error.InvalidSchemaUpdateRequest;
    defer parsed.deinit();
    if (parsed.value == .object) {
        if (@import("antfly_local_sources").schema_table_schema_impl.hasFlatTtlFields(parsed.value)) return error.InvalidSchemaUpdateRequest;
        if (parsed.value.object.get("version")) |version| {
            if (version != .null) return error.SchemaVersionManagedByBackend;
        }
    }
    // Pass the raw body directly to preserve x-antfly-* extension properties
    // that would be lost if round-tripped through the typed OpenAPI TableSchema struct.
    return try tables_api.parseSchemaUpdateRequest(alloc, body);
}

/// Apply an RFC 7396 JSON Merge Patch to a stored table schema and return the
/// validated canonical replacement document. Both parsed trees live in one
/// arena so values can be moved between them without per-node allocation or
/// ownership bookkeeping.
pub fn mergeSchemaPatchRequest(
    alloc: std.mem.Allocator,
    current_schema_json: []const u8,
    patch_json: []const u8,
) ![]u8 {
    return try tables_api.mergeSchemaPatchRequest(alloc, current_schema_json, patch_json);
}

test "schema merge patch preserves unrelated fields and removes ttl" {
    const alloc = std.testing.allocator;
    const merged = try mergeSchemaPatchRequest(
        alloc,
        "{\"version\":4,\"ttl\":{\"duration\":\"1h\"},\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}}}",
        "{\"ttl\":null}",
    );
    defer alloc.free(merged);
    try std.testing.expect(std.mem.indexOf(u8, merged, "\"ttl\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, merged, "\"document_schemas\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, merged, "\"version\"") == null);
}

pub fn schemaUpdateRequestErrorMessage(err: anyerror, body: []const u8) []const u8 {
    if (err == error.SchemaVersionManagedByBackend) {
        return "schema.version is managed by Antfly; omit it";
    }
    if (std.mem.indexOf(u8, body, "\"doc_values\"") != null) {
        return "invalid schema update request: doc_values is internal; use sortable: true on scalar mappings";
    }
    return "invalid schema update request";
}

pub fn createTableRequestErrorMessage(err: anyerror, body: []const u8) []const u8 {
    if (coverage_policy.recipeFieldErrorMessage(err)) |message| return message;
    if (err == error.ExternalTableReplicationSourcesUnsupported) {
        return tables_api.external_table_replication_sources_error_message;
    }
    if (err == error.CreateTableShardCountOutOfRange) {
        return tables_api.table_initial_ranges_error_message;
    }
    if (err == error.SchemaVersionManagedByBackend) {
        return "schema.version is managed by Antfly; omit it";
    }
    if (err == error.TableEnrichmentsRequireArtifactEndpoint) {
        return "table-level enrichments must be registered with PUT /db/v1/tables/{tableName}/artifacts/{artifactName}/enrichment";
    }
    if (std.mem.indexOf(u8, body, "\"doc_values\"") != null) {
        return "invalid create table request: schema doc_values is internal; use sortable: true on scalar mappings";
    }
    return "invalid create table request";
}

pub fn parseCreateIndexRequest(alloc: std.mem.Allocator, index_name: []const u8, body: []const u8) ![]u8 {
    if (body.len == 0) return error.InvalidCreateIndexRequest;

    // Typed literal binding must see the caller's exact numeric token. Keep
    // artifact validation's established numeric representation unchanged.
    const relational = try @import("relational_index/mutation.zig").isRelational(alloc, body);
    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, body, .{ .parse_numbers = !relational });
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidCreateIndexRequest,
    };

    if (root.get("name")) |name_value| {
        if (name_value != .string) return error.InvalidCreateIndexRequest;
        if (!std.mem.eql(u8, name_value.string, index_name)) return error.InvalidCreateIndexRequest;
    }
    if (isReservedPublicCreateIndexName(index_name)) return error.InvalidCreateIndexRequest;

    const normalized = normalizeIndexConfigJson(alloc, root, index_name, .{
        .include_name = true,
        .default_type = true,
    }) catch |err| switch (err) {
        error.InvalidCreateIndexRequest => return error.InvalidCreateIndexRequest,
        else => return err,
    };
    errdefer alloc.free(normalized);
    indexes_api.validateArtifactEnrichmentsForIndexRequestJson(alloc, normalized) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCreateIndexRequest,
    };
    return normalized;
}

fn validateCreateTableIndexSemantics(alloc: std.mem.Allocator, indexes_json: []const u8, embedding_options: EmbeddingInitOptions) !void {
    indexes_api.validateArtifactEnrichmentsForTableIndexesJsonWithOptions(alloc, indexes_json, embedding_options) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCreateTableRequest,
    };
    table_index_config.validateGraphIndexesJson(alloc, indexes_json) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCreateTableRequest,
    };
}

pub fn parseArtifactEnrichmentRequest(alloc: std.mem.Allocator, artifact_name: []const u8, body: []const u8) ![]u8 {
    if (body.len == 0) return error.InvalidArtifactEnrichmentRequest;

    var parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, body, .{});
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidArtifactEnrichmentRequest,
    };

    if (root.get("name")) |name_value| {
        if (name_value != .string) return error.InvalidArtifactEnrichmentRequest;
        if (!std.mem.eql(u8, name_value.string, artifact_name)) return error.InvalidArtifactEnrichmentRequest;
    }
    try coverage_policy.validateRecipeFields(parsed.value);
    if (root.get("full_text_index")) |value| {
        if (value != .bool) return error.InvalidArtifactEnrichmentRequest;
        if (value.bool) {
            const kind = root.get("kind") orelse return error.InvalidArtifactEnrichmentRequest;
            if (kind != .string or (!std.mem.eql(u8, kind.string, "chunk") and !std.mem.eql(u8, kind.string, "asset"))) return error.InvalidArtifactEnrichmentRequest;
        }
    }

    if (try expandCaptioning(alloc, parsed.value, artifact_name, null)) |single| return single;
    return normalizeArtifactEnrichmentConfigJson(alloc, root, artifact_name) catch |err| switch (err) {
        error.InvalidArtifactEnrichmentRequest => error.InvalidArtifactEnrichmentRequest,
        else => err,
    };
}

const NormalizeIndexOptions = struct {
    include_name: bool,
    default_type: bool,
};

fn normalizeIndexConfigJson(
    alloc: std.mem.Allocator,
    object: anytype,
    index_name: []const u8,
    options: NormalizeIndexOptions,
) ![]u8 {
    try coverage_policy.validateIndexRecipeFields(.{ .object = if (@hasField(@TypeOf(object), "map")) object.map else object });
    try validatePublicIndexObject(object);
    const index_type = public_index_contract.parseKind(extractPublicIndexType(object) orelse "full_text") orelse
        return error.InvalidCreateIndexRequest;

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    try out.append(alloc, '{');
    var first = true;
    const Object = @TypeOf(object);
    const contains_name = if (@hasField(Object, "map")) object.map.contains("name") else object.contains("name");
    const contains_type = if (@hasField(Object, "map")) object.map.contains("type") else object.contains("type");

    if (options.include_name and !contains_name) {
        try appendField(alloc, &out, "name", .{ .string = index_name }, &first);
    }
    if (options.default_type and !contains_type) {
        try appendField(alloc, &out, "type", .{ .string = "full_text" }, &first);
    }

    const canonicalize_single_graph_source = index_type == .graph and
        indexObjectGet(object, "sources") == null and
        if (indexObjectGet(object, "source")) |source| source == .object else false;
    if (canonicalize_single_graph_source) {
        try appendCanonicalSingleGraphSourcesField(alloc, &out, object, &first);
    }

    if (@hasField(Object, "map")) {
        var it = object.map.iterator();
        while (it.next()) |entry| {
            if (!options.include_name and std.mem.eql(u8, entry.key_ptr.*, "name")) continue;
            if (canonicalize_single_graph_source and std.mem.eql(u8, entry.key_ptr.*, "source")) continue;
            if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) {
                try appendNormalizedInlineEnrichmentsField(alloc, &out, entry.value_ptr.*, &first);
                continue;
            }
            if (index_type == .graph and std.mem.eql(u8, entry.key_ptr.*, "artifact")) {
                try appendNormalizedGraphArtifactField(alloc, &out, entry.value_ptr.*, &first);
                continue;
            }
            if (index_type == .graph and std.mem.eql(u8, entry.key_ptr.*, "resolvers")) {
                try appendNormalizedGraphResolversField(alloc, &out, entry.value_ptr.*, &first);
                continue;
            }
            try appendField(alloc, &out, entry.key_ptr.*, entry.value_ptr.*, &first);
        }
    } else {
        var it = object.iterator();
        while (it.next()) |entry| {
            if (!options.include_name and std.mem.eql(u8, entry.key_ptr.*, "name")) continue;
            if (canonicalize_single_graph_source and std.mem.eql(u8, entry.key_ptr.*, "source")) continue;
            if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) {
                try appendNormalizedInlineEnrichmentsField(alloc, &out, entry.value_ptr.*, &first);
                continue;
            }
            if (index_type == .graph and std.mem.eql(u8, entry.key_ptr.*, "artifact")) {
                try appendNormalizedGraphArtifactField(alloc, &out, entry.value_ptr.*, &first);
                continue;
            }
            if (index_type == .graph and std.mem.eql(u8, entry.key_ptr.*, "resolvers")) {
                try appendNormalizedGraphResolversField(alloc, &out, entry.value_ptr.*, &first);
                continue;
            }
            try appendField(alloc, &out, entry.key_ptr.*, entry.value_ptr.*, &first);
        }
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

fn appendNormalizedGraphArtifactField(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value, first: *bool) !void {
    if (value != .object) return appendField(alloc, out, "artifact", value, first);
    const producer = value.object.get("producer");
    if (producer == null or producer.? == .null) return appendField(alloc, out, "artifact", value, first);
    if (value.object.get("producer_json")) |legacy| if (legacy != .null) return error.InvalidCreateIndexRequest;
    var normalized = std.json.ObjectMap{};
    defer normalized.deinit(alloc);
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "producer")) continue;
        try normalized.put(alloc, entry.key_ptr.*, entry.value_ptr.*);
    }
    try normalized.put(alloc, "producer_json", producer.?);
    try appendField(alloc, out, "artifact", .{ .object = normalized }, first);
}

fn appendNormalizedGraphResolversField(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value, first: *bool) !void {
    if (value != .array) return appendField(alloc, out, "resolvers", value, first);
    if (!first.*) try out.append(alloc, ',');
    first.* = false;
    try out.appendSlice(alloc, "\"resolvers\":[");
    for (value.array.items, 0..) |item, i| {
        if (i != 0) try out.append(alloc, ',');
        if (item != .object) return error.InvalidCreateIndexRequest;
        if (item.object.get("suppress")) |policy| if (policy != .null) {
            const raw = try stringifyJsonAlloc(alloc, policy);
            defer alloc.free(raw);
            @import("antfly_resolver").curation.validateConfig(alloc, raw) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCreateIndexRequest;
        };
        if (item.object.get("adjudicate")) |policy| if (policy != .null) {
            const raw = try stringifyJsonAlloc(alloc, policy);
            defer alloc.free(raw);
            @import("antfly_local_sources").functions_resolver_adjudication.validate(alloc, raw) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCreateIndexRequest;
            if (item.object.get("scorer") == null and item.object.get("scorer_json") == null) return error.InvalidCreateIndexRequest;
        };
        const scorer = item.object.get("scorer");
        if (scorer == null or scorer.? == .null) {
            if (item.object.get("scorer_json")) |legacy| {
                if (legacy != .null) {
                    if (legacy != .string) return error.InvalidCreateIndexRequest;
                    // Empty is the legacy spelling for a deterministic
                    // resolver without a matcher scorer.
                    if (legacy.string.len > 0) try validateGraphScorerJson(alloc, legacy.string);
                }
            }
            try appendCanonicalPublicValue(alloc, out, item, null);
            continue;
        }
        if (item.object.get("scorer_json")) |legacy| if (legacy != .null) return error.InvalidCreateIndexRequest;
        try validatePublicCreatedShape(scorer.?, .graph_scorer);
        const scorer_json = try stringifyJsonAlloc(alloc, scorer.?);
        defer alloc.free(scorer_json);
        try validateGraphScorerJson(alloc, scorer_json);
        var normalized = std.json.ObjectMap{};
        defer normalized.deinit(alloc);
        var it = item.object.iterator();
        while (it.next()) |entry| {
            if (std.mem.eql(u8, entry.key_ptr.*, "scorer")) continue;
            try normalized.put(alloc, entry.key_ptr.*, entry.value_ptr.*);
        }
        try normalized.put(alloc, "scorer_json", .{ .string = scorer_json });
        try appendCanonicalPublicValue(alloc, out, .{ .object = normalized }, null);
    }
    try out.append(alloc, ']');
}

fn validateGraphScorerJson(alloc: std.mem.Allocator, raw: []const u8) !void {
    var scorer = matcher.Scorer.parse(alloc, raw) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCreateIndexRequest,
    };
    scorer.deinit();
}

/// Expand before persisting so scheduling, review and invalidation still use
/// ordinary, independently versioned artifacts. Never fan out a single PUT.
fn expandCaptioning(alloc: std.mem.Allocator, item: std.json.Value, name: []const u8, siblings: ?[]const std.json.Value) !?[]u8 {
    const V = std.json.Value;
    const invalid = error.InvalidArtifactEnrichmentRequest;
    const producer = item.object.get("producer") orelse return null;
    if (producer != .object) return null;
    const config = producer.object.get("config") orelse return null;
    if (config != .object) return null;
    const cap = config.object.get("captioning") orelse return null;
    const kind = item.object.get("kind") orelse return invalid;
    const typ = producer.object.get("type") orelse return invalid;
    if (cap != .object or kind != .string or !std.mem.eql(u8, kind.string, "asset") or typ != .string or !std.mem.eql(u8, typ.string, "document_extraction")) return invalid;
    const pair = config.object.contains("ocr");
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    var visual_name = name;
    if (pair) {
        const literal = config.object.get("ocr").?;
        if (literal != .object) return invalid;
        if (literal.object.get("mode")) |m| if (m == .string and std.mem.eql(u8, m.string, "visual_descriptions")) return invalid;
        visual_name = try std.fmt.allocPrint(a, "{s}_visuals", .{name});
        for (siblings orelse return invalid) |sibling| {
            if (sibling != .object) return invalid;
            const other = sibling.object.get("name") orelse return invalid;
            if (other == .string and std.mem.eql(u8, other.string, visual_name)) return invalid;
        }
    }
    const reader = cap.object.contains("reader");
    if (reader == cap.object.contains("generator")) return invalid;
    var opts = V{ .object = .{} };
    try opts.object.put(a, "mode", .{ .string = "visual_descriptions" });
    const granularity = cap.object.get("granularity") orelse V{ .string = "auto" };
    if (granularity != .string) return invalid;
    const g = std.meta.stringToEnum(enum { auto, region, page }, granularity.string) orelse return invalid;
    const format: []const u8 = if (g == .page or (g == .auto and !reader and !cap.object.contains("regions"))) "page" else if (reader) "grounding" else "regions";
    try opts.object.put(a, "caption_format", .{ .string = format });
    var it = cap.object.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const field = std.meta.stringToEnum(enum { reader, generator, granularity, selection, pages, regions, revision, render, execution }, key) orelse return invalid;
        const target: []const u8 = switch (field) {
            .granularity, .execution => continue,
            .selection => "caption_selection",
            .pages => "caption_pages",
            .regions => "caption_regions",
            .revision => "caption_revision",
            else => key,
        };
        try opts.object.put(a, target, entry.value_ptr.*);
    }
    // Clone once. Mutating the request tree would invalidate caller-owned
    // object maps and could leak the visual settings into the literal recipe.
    var copy = try std.json.parseFromSliceLeaky(V, a, try stringifyJsonAlloc(a, item), .{});
    var cfg = copy.object.getPtr("producer").?.object.getPtr("config").?;
    _ = cfg.object.orderedRemove("captioning");
    var literal_json: []const u8 = "";
    if (pair) {
        literal_json = try normalizeArtifactEnrichmentConfigJson(a, copy.object, name);
        _ = copy.object.orderedRemove("execution");
        _ = copy.object.orderedRemove("full_text_index");
        try copy.object.put(a, "name", .{ .string = visual_name });
    } else if (config.object.contains("transcription")) return invalid;
    if (cap.object.get("execution")) |budget| {
        if (copy.object.contains("execution")) return invalid;
        try copy.object.put(a, "execution", budget);
    }
    cfg = copy.object.getPtr("producer").?.object.getPtr("config").?;
    _ = cfg.object.orderedRemove("native_text");
    _ = cfg.object.orderedRemove("transcription");
    try cfg.object.put(a, "ocr", opts);
    try cfg.object.put(a, "route_preset", .{ .string = "explicit_only" });
    try cfg.object.put(a, "routes", try std.json.parseFromSliceLeaky(V, a,
        \\[{"extractor":{"type":"pdf","unit":"page"}}]
    , .{}));
    const visual_json = try normalizeArtifactEnrichmentConfigJson(a, copy.object, visual_name);
    if (!pair) return try alloc.dupe(u8, visual_json);
    return try std.mem.concat(alloc, u8, &.{ literal_json, ",", visual_json });
}

test "enrichment shorthand captioning expands independent producers and rejects ambiguous PUT" {
    const a = std.testing.allocator;
    const raw =
        \\{"name":"units","kind":"asset","field":"url","content_type":"application/json","producer":{"type":"document_extraction","config":{"ocr":{"reader":{"provider":"antfly","model":"acme/literal@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}},"captioning":{"reader":{"provider":"antfly","model":"acme/visual@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},"selection":"explicit","pages":[2],"execution":{"max_output_tokens_per_item":40}}}}}
    ;
    try std.testing.expectError(error.InvalidArtifactEnrichmentRequest, parseArtifactEnrichmentRequest(a, "units", raw));
    var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    const index_body = try std.mem.concat(a, u8, &.{ "{\"type\":\"full_text\",\"field\":\"text\",\"enrichments\":[", raw, "]}" });
    defer a.free(index_body);
    const index = try parseCreateIndexRequest(a, "literal", index_body);
    defer a.free(index);
    try std.testing.expect(std.mem.indexOf(u8, index, "units_visuals") != null);
    const expanded = (try expandCaptioning(a, parsed.value, "units", &.{})).?;
    defer a.free(expanded);
    const list = try std.mem.concat(a, u8, &.{ "[", expanded, "]" });
    defer a.free(list);
    var pair = try std.json.parseFromSlice(std.json.Value, a, list, .{});
    defer pair.deinit();
    const items = pair.value.array.items;
    try std.testing.expectEqual(2, items.len);
    try std.testing.expectError(error.InvalidArtifactEnrichmentRequest, expandCaptioning(a, parsed.value, "units", items));
    try std.testing.expectEqualStrings("units_visuals", items[1].object.get("name").?.string);
    try std.testing.expect(!items[0].object.contains("execution") and items[1].object.contains("execution"));
    try std.testing.expect(std.mem.indexOf(u8, items[0].object.get("producer_json").?.string, "caption") == null);
    const visual = items[1].object.get("producer_json").?.string;
    try std.testing.expect(std.mem.indexOf(u8, visual, "literal") == null);
    try std.testing.expect(std.mem.indexOf(u8, visual, "caption_pages") != null);
    const single = try parseArtifactEnrichmentRequest(a, "photos",
        \\{"kind":"asset","field":"url","producer":{"type":"document_extraction","config":{"captioning":{"generator":{"provider":"openai","model":"vision"}}}}}
    );
    defer a.free(single);
    try std.testing.expect(std.mem.indexOf(u8, single, "visual_descriptions") != null);
}

fn appendNormalizedInlineEnrichmentsField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
    first_root_field: *bool,
) !void {
    if (value == .null) {
        try appendField(alloc, out, "enrichments", value, first_root_field);
        return;
    }
    if (value != .array) return error.InvalidCreateIndexRequest;
    if (!first_root_field.*) try out.append(alloc, ',');
    first_root_field.* = false;
    try out.appendSlice(alloc, "\"enrichments\":[");
    for (value.array.items, 0..) |item, i| {
        if (item != .object) return error.InvalidCreateIndexRequest;
        const name = item.object.get("name") orelse return error.InvalidCreateIndexRequest;
        if (name != .string or name.string.len == 0) return error.InvalidCreateIndexRequest;
        try rejectInlineContextSources(item.object);
        const expanded = expandCaptioning(alloc, item, name.string, value.array.items) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidCreateIndexRequest,
        };
        const normalized = expanded orelse normalizeArtifactEnrichmentConfigJson(alloc, item.object, name.string) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidCreateIndexRequest,
        };
        defer alloc.free(normalized);
        if (i > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, normalized);
    }
    try out.append(alloc, ']');
}

fn indexObjectGet(object: anytype, key: []const u8) ?std.json.Value {
    const Object = @TypeOf(object);
    return if (@hasField(Object, "map")) object.map.get(key) else object.get(key);
}

fn appendCanonicalSingleGraphSourcesField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    object: anytype,
    first_root_field: *bool,
) !void {
    const source_value = indexObjectGet(object, "source") orelse return error.InvalidCreateIndexRequest;
    if (source_value != .object) return error.InvalidCreateIndexRequest;

    if (!first_root_field.*) try out.append(alloc, ',');
    first_root_field.* = false;
    try out.appendSlice(alloc, "\"sources\":[{");
    var first_source_field = true;
    var source_it = source_value.object.iterator();
    while (source_it.next()) |entry| {
        if (entry.value_ptr.* == .null or std.mem.eql(u8, entry.key_ptr.*, "kind")) continue;
        try appendField(alloc, out, entry.key_ptr.*, entry.value_ptr.*, &first_source_field);
    }

    try out.appendSlice(alloc, "}]");
}

fn validatePublicIndexObject(object: anytype) !void {
    const Object = @TypeOf(object);
    const explicit_type = if (@hasField(Object, "map"))
        object.map.get("type")
    else
        object.get("type");
    if (explicit_type) |value| {
        if (value != .string) return error.InvalidCreateIndexRequest;
    }
    const index_type = public_index_contract.parseKind(extractPublicIndexType(object) orelse "full_text") orelse
        return error.InvalidCreateIndexRequest;
    try validatePublicInlineArtifactEnrichments(object);
    try validatePublicIndexFields(object, index_type);
    try validatePublicIndexFieldRelationships(object, index_type);
    try validatePublicNestedIndexFields(object, index_type);
}

fn publicRelationshipFieldActive(object: anytype, field: []const u8) bool {
    const value = indexObjectGet(object, field) orelse return false;
    return switch (value) {
        .null => false,
        // Defaulted false is semantically absent for an opt-in mode such as
        // `external`; generated clients commonly serialize that default.
        .bool => |enabled| enabled,
        else => true,
    };
}

fn validatePublicIndexFieldRelationships(object: anytype, index_type: public_index_contract.Kind) !void {
    const has_sources = publicRelationshipFieldActive(object, "sources");
    switch (index_type) {
        .full_text => {
            if (has_sources and publicRelationshipFieldActive(object, "artifact_name"))
                return error.InvalidCreateIndexRequest;
        },
        .graph => {
            if (has_sources and publicRelationshipFieldActive(object, "source"))
                return error.InvalidCreateIndexRequest;
        },
        .embeddings => {
            if (has_sources) {
                const conflicts = [_][]const u8{
                    "external",
                    "field",
                    "template",
                    "chunker",
                };
                for (conflicts) |field| {
                    if (publicRelationshipFieldActive(object, field))
                        return error.InvalidCreateIndexRequest;
                }
            }
        },
        .algebraic => {},
        .relational => {
            const keys = indexObjectGet(object, "keys") orelse return error.InvalidCreateIndexRequest;
            try validatePublicCreatedShape(keys, .relational_keys);
            if (indexObjectGet(object, "where")) |conditions| {
                if (conditions != .null) try validatePublicCreatedShape(conditions, .relational_predicates);
            }
        },
    }
}

fn validatePublicNestedIndexFields(object: anytype, index_type: public_index_contract.Kind) !void {
    const Object = @TypeOf(object);
    const sources = if (@hasField(Object, "map")) object.map.get("sources") else object.get("sources");
    if (sources) |value| {
        if (value != .null) try validatePublicArtifactSources(value, switch (index_type) {
            .graph => .graph_sources,
            .full_text => .full_text_sources,
            else => .artifact_sources,
        });
    }
    const source = if (@hasField(Object, "map")) object.map.get("source") else object.get("source");
    if (index_type == .embeddings) {
        const chunker = if (@hasField(Object, "map")) object.map.get("chunker") else object.get("chunker");
        if (chunker) |value| {
            if (value != .null) try validatePublicCreatedShape(value, .chunker);
        }
        const execution = if (@hasField(Object, "map")) object.map.get("execution") else object.get("execution");
        if (execution) |value| {
            if (value != .null) try validatePublicCreatedShape(value, .index_execution);
        }
        return;
    }
    if (index_type != .graph) return;

    if (source) |value| {
        if (value != .null) try validatePublicCreatedShape(value, .graph_source);
    }

    const artifact = if (@hasField(Object, "map")) object.map.get("artifact") else object.get("artifact");
    if (artifact) |value| {
        if (value != .null) try validatePublicGraphArtifact(value);
    }

    const graph_shapes = .{
        .{ "algebraic_planning", public_index_contract.CreatedObjectShape.graph_algebraic_planning },
        .{ "metrics", public_index_contract.CreatedObjectShape.graph_metrics },
    };
    inline for (graph_shapes) |field_shape| {
        const value = if (@hasField(Object, "map")) object.map.get(field_shape[0]) else object.get(field_shape[0]);
        if (value) |nested| {
            if (nested != .null) try validatePublicCreatedShape(nested, field_shape[1]);
        }
    }

    const edge_types = if (@hasField(Object, "map")) object.map.get("edge_types") else object.get("edge_types");
    if (edge_types) |value| {
        if (value != .null) try validatePublicCreatedShape(value, .edge_types);
    }

    const resolvers = if (@hasField(Object, "map")) object.map.get("resolvers") else object.get("resolvers");
    if (resolvers) |value| {
        if (value != .null) try validatePublicCreatedShape(value, .graph_resolvers);
    }
}

fn validatePublicArtifactSources(value: std.json.Value, shape: public_index_contract.CreatedObjectShape) !void {
    try validatePublicCreatedShape(value, shape);
    if (value.array.items.len == 0 or value.array.items.len > public_index_contract.max_artifact_sources)
        return error.InvalidCreateIndexRequest;

    for (value.array.items, 0..) |source, i| {
        const artifact = source.object.get("artifact").?.string;
        for (value.array.items[0..i]) |previous| {
            if (std.mem.eql(u8, previous.object.get("artifact").?.string, artifact))
                return error.InvalidCreateIndexRequest;
        }
    }
}

fn validatePublicCreatedShape(value: std.json.Value, shape: public_index_contract.CreatedObjectShape) !void {
    if (shape == .graph_metric_filter and value == .object and
        publicRelationshipFieldActive(value.object, "mode") and publicRelationshipFieldActive(value.object, "types")) return error.InvalidCreateIndexRequest;
    if (!public_index_contract.createdValueMatchesShape(shape, value)) return error.InvalidCreateIndexRequest;
    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                if (!public_index_contract.isAllowedCreatedObjectField(shape, entry.key_ptr.*))
                    return error.InvalidCreateIndexRequest;
                // Generated SDKs use null for absent optional members. The
                // canonicalizer drops them, so admission must treat them as
                // omission before applying the non-null wire type contract.
                if (entry.value_ptr.* == .null) continue;
                if (!public_index_contract.createdFieldValueMatches(shape, entry.key_ptr.*, entry.value_ptr.*))
                    return error.InvalidCreateIndexRequest;
                if (shape == .execution_policy and entry.value_ptr.integer <= 0)
                    return error.InvalidCreateIndexRequest;
                const child_shape = public_index_contract.createdObjectShapeForChild(shape, entry.key_ptr.*);
                if (child_shape != .unrestricted) try validatePublicCreatedShape(entry.value_ptr.*, child_shape);
            }
        },
        .array => |array| {
            const item_shape = public_index_contract.createdObjectShapeForArrayItem(shape);
            for (array.items) |item| try validatePublicCreatedShape(item, item_shape);
        },
        else => unreachable,
    }
}

fn validatePublicGraphArtifact(value: std.json.Value) !void {
    if (!public_index_contract.createdValueMatchesShape(.graph_artifact, value))
        return error.InvalidCreateIndexRequest;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (!public_index_contract.isAllowedGraphArtifactRequestField(entry.key_ptr.*))
            return error.InvalidCreateIndexRequest;
        if (entry.value_ptr.* == .null) continue;
        if (std.mem.eql(u8, entry.key_ptr.*, "producer_json") or std.mem.eql(u8, entry.key_ptr.*, "producer")) {
            if (entry.value_ptr.* != .object) return error.InvalidCreateIndexRequest;
        } else if (!public_index_contract.createdFieldValueMatches(.graph_artifact, entry.key_ptr.*, entry.value_ptr.*)) {
            return error.InvalidCreateIndexRequest;
        }
        const child_shape = public_index_contract.createdObjectShapeForChild(.graph_artifact, entry.key_ptr.*);
        if (child_shape != .unrestricted) try validatePublicCreatedShape(entry.value_ptr.*, child_shape);
    }
}

fn validatePublicInlineArtifactEnrichments(object: anytype) !void {
    const Object = @TypeOf(object);
    const enrichments = if (@hasField(Object, "map"))
        object.map.get("enrichments")
    else
        object.get("enrichments");
    const value = enrichments orelse return;
    if (value == .null) return;
    if (value != .array) return error.InvalidCreateIndexRequest;
    for (value.array.items) |item| {
        if (!public_index_contract.createdValueMatchesShape(.enrichment, item))
            return error.InvalidCreateIndexRequest;
        if (item != .object) return error.InvalidCreateIndexRequest;
        try rejectInlineContextSources(item.object);
        validatePublicArtifactEnrichmentObject(item.object) catch
            return error.InvalidCreateIndexRequest;
    }
}

fn validateCreateTableIndexesValue(value: std.json.Value) !void {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidCreateTableRequest,
    };

    var it = object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object) return error.InvalidCreateTableRequest;
        try validateCreateTableIndexName(entry.key_ptr.*);
        if (entry.value_ptr.object.get("name")) |name_value| {
            if (name_value != .string or !std.mem.eql(u8, name_value.string, entry.key_ptr.*))
                return error.InvalidCreateTableRequest;
        }
        try coverage_policy.validateIndexRecipeFields(entry.value_ptr.*);
        validatePublicIndexObject(entry.value_ptr.object) catch return error.InvalidCreateTableRequest;
    }
}

fn stringifyNormalizedDecisionProducer(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    var raw = try stringifyJsonAlloc(alloc, value);
    errdefer alloc.free(raw);
    if (try @import("ocr_policy.zig").newProducer(alloc, raw)) |updated| {
        alloc.free(raw);
        raw = updated;
    }
    if (try @import("antfly_decisions").cascade.normalizeDisabledAgreementJson(alloc, raw, &.{ "config", "decider" })) |normalized| {
        alloc.free(raw);
        return normalized;
    }
    return raw;
}

fn normalizeArtifactEnrichmentConfigJson(
    alloc: std.mem.Allocator,
    object: anytype,
    artifact_name: []const u8,
) ![]u8 {
    try validatePublicArtifactEnrichmentObject(object);

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    try out.append(alloc, '{');
    var first = true;
    const Object = @TypeOf(object);
    const contains_name = if (@hasField(Object, "map")) object.map.contains("name") else object.contains("name");
    if (!contains_name) {
        try appendField(alloc, &out, "name", .{ .string = artifact_name }, &first);
    }

    // The `transcriber` shorthand is expanded here so the stored index config
    // carries the same write-only `producer_json` a hand-written request
    // would, and every reader downstream sees one enrichment shape.
    const transcriber = if (@hasField(Object, "map")) object.map.get("transcriber") else object.get("transcriber");
    const has_producer_json = if (if (@hasField(Object, "map")) object.map.get("producer_json") else object.get("producer_json")) |legacy| legacy != .null else false;
    const producer = if (@hasField(Object, "map")) object.map.get("producer") else object.get("producer");
    const has_content_type = if (@hasField(Object, "map")) object.map.contains("content_type") else object.contains("content_type");
    if (producer) |typed| {
        if (typed != .null) {
            if (has_producer_json or (transcriber != null and transcriber.? != .null)) return error.InvalidArtifactEnrichmentRequest;
            const producer_json = try stringifyNormalizedDecisionProducer(alloc, typed);
            defer alloc.free(producer_json);
            try appendField(alloc, &out, "producer_json", .{ .string = producer_json }, &first);
        }
    }
    if (transcriber) |shorthand| {
        if (shorthand != .null) {
            const kind = if (@hasField(Object, "map")) object.map.get("kind") else object.get("kind");
            if (kind == null or kind.? != .string or !std.mem.eql(u8, kind.?.string, "asset") or has_producer_json)
                return error.InvalidArtifactEnrichmentRequest;
            const producer_json = enrichment_config_validation.transcriberShorthandProducerJsonAlloc(alloc, shorthand) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidArtifactEnrichmentRequest,
            };
            defer alloc.free(producer_json);
            try appendField(alloc, &out, "producer_json", .{ .string = producer_json }, &first);
            if (!has_content_type) try appendField(alloc, &out, "content_type", .{ .string = "application/json" }, &first);
        }
    }

    if (@hasField(Object, "map")) {
        var it = object.map.iterator();
        while (it.next()) |entry| {
            if (std.mem.eql(u8, entry.key_ptr.*, "transcriber") or std.mem.eql(u8, entry.key_ptr.*, "producer")) continue;
            if (std.mem.eql(u8, entry.key_ptr.*, "producer_json") and entry.value_ptr.* == .object) {
                const producer_json = try stringifyNormalizedDecisionProducer(alloc, entry.value_ptr.*);
                defer alloc.free(producer_json);
                try appendField(alloc, &out, entry.key_ptr.*, .{ .string = producer_json }, &first);
            } else {
                try appendField(alloc, &out, entry.key_ptr.*, entry.value_ptr.*, &first);
            }
        }
    } else {
        var it = object.iterator();
        while (it.next()) |entry| {
            if (std.mem.eql(u8, entry.key_ptr.*, "transcriber") or std.mem.eql(u8, entry.key_ptr.*, "producer")) continue;
            if (std.mem.eql(u8, entry.key_ptr.*, "producer_json") and entry.value_ptr.* == .object) {
                const producer_json = try stringifyNormalizedDecisionProducer(alloc, entry.value_ptr.*);
                defer alloc.free(producer_json);
                try appendField(alloc, &out, entry.key_ptr.*, .{ .string = producer_json }, &first);
            } else {
                try appendField(alloc, &out, entry.key_ptr.*, entry.value_ptr.*, &first);
            }
        }
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

/// Context sources need the table's catalog identity to resolve and check;
/// declare them through the enrichment endpoint once the table exists.
fn rejectInlineContextSources(object: std.json.ObjectMap) !void {
    inline for (.{ "context_sources", "refresh" }) |field| if (object.get(field)) |value| if (value != .null) {
        std.log.warn("inline enrichment rejected: field={s} is declared through PUT /tables/{{table}}/enrichments/{{name}}", .{field});
        return error.InvalidCreateIndexRequest;
    };
}

fn validatePublicArtifactEnrichmentObject(object: anytype) !void {
    const Object = @TypeOf(object);
    if (@hasField(Object, "map")) {
        var it = object.map.iterator();
        while (it.next()) |entry| {
            try validatePublicArtifactEnrichmentField(entry.key_ptr.*, entry.value_ptr.*);
        }
    } else {
        var it = object.iterator();
        while (it.next()) |entry| {
            try validatePublicArtifactEnrichmentField(entry.key_ptr.*, entry.value_ptr.*);
        }
    }
    const mode = if (@hasField(Object, "map")) object.map.get("embedding_input") else object.get("embedding_input");
    if (mode) |input| if (input == .string and std.mem.eql(u8, input.string, "pdf_page_images")) {
        const kind = (if (@hasField(Object, "map")) object.map.get("kind") else object.get("kind")) orelse return error.InvalidArtifactEnrichmentRequest;
        if (kind != .string or !std.mem.eql(u8, kind.string, "embedding")) return error.InvalidArtifactEnrichmentRequest;
    };
}

fn validatePublicArtifactEnrichmentField(field: []const u8, value: std.json.Value) !void {
    // Context-source dependencies (#1634): the public declaration is
    // admitted by the enrichment endpoint, which resolves table identities
    // and checks cycles against the catalog; the stored form is internal.
    if (std.mem.eql(u8, field, "context_sources_json")) return error.InvalidArtifactEnrichmentRequest;
    if (std.mem.eql(u8, field, "context_sources") or std.mem.eql(u8, field, "refresh")) {
        if (value != .null and value != .object) return error.InvalidArtifactEnrichmentRequest;
        return;
    }
    if (!public_index_contract.isAllowedEnrichmentRequestField(field)) return error.InvalidArtifactEnrichmentRequest;
    if (value == .null) return;
    if (std.mem.eql(u8, field, "producer")) {
        if (value != .object) return error.InvalidArtifactEnrichmentRequest;
        return;
    }
    if (std.mem.eql(u8, field, "producer_json")) {
        if (value != .string and value != .object) return error.InvalidArtifactEnrichmentRequest;
        return;
    }
    if (!public_index_contract.createdFieldValueMatches(.enrichment, field, value))
        return error.InvalidArtifactEnrichmentRequest;
    if (std.mem.eql(u8, field, "execution")) {
        validatePublicCreatedShape(value, .execution_policy) catch return error.InvalidArtifactEnrichmentRequest;
    }
    if (std.mem.eql(u8, field, "neighbor_context")) {
        validatePublicCreatedShape(value, .enrichment_neighbor_context) catch return error.InvalidArtifactEnrichmentRequest;
    }
    if (std.mem.eql(u8, field, "seed")) {
        validatePublicCreatedShape(value, .enrichment_seed_mapping) catch return error.InvalidArtifactEnrichmentRequest;
    }
}

test "resolver adjudication public policy validates and redacts frozen credentials" {
    const a = std.testing.allocator;
    const request =
        \\{"type":"graph","resolvers":[{"name":"concepts","table":"entities","source_artifact":"kg","resolution_artifact":"resolved","key_template":"{{_entity.text}}","scorer":{"comparisons":[]},"adjudicate":{"decider":{"provider":"antfly","model":"fixture","api_key":"private-key"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Are these the same entity?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9}}}]}
    ;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), request, .{});
    const normalized = try normalizeIndexConfigJson(a, value.object, "g", .{ .include_name = true, .default_type = true });
    defer a.free(normalized);
    const public = try indexes_api.encodeCreatedIndexConfig(a, "g", normalized);
    defer a.free(public);
    try std.testing.expect(std.mem.indexOf(u8, public, "private-key") == null);
    try std.testing.expect(std.mem.indexOf(u8, public, "\"adjudicate\":") != null);
    const resolver = &value.object.getPtr("resolvers").?.array.items[0];
    try resolver.object.getPtr("adjudicate").?.object.put(arena.allocator(), "silent_typo", .{ .bool = true });
    try std.testing.expectError(error.InvalidCreateIndexRequest, normalizeIndexConfigJson(a, value.object, "g", .{ .include_name = true, .default_type = true }));
}

test "resolver curation public policy preserves suppression and rejects misspelled rules" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(),
        \\{"type":"graph","resolvers":[{"name":"concepts","table":"entities","source_artifact":"kg","resolution_artifact":"resolved","key_template":"concept/{{uslug _entity.text}}","suppress":{"keys":["concept/note"],"texts":["content"],"min_text_chars":3}}]}
    , .{});
    const normalized = try normalizeIndexConfigJson(a, value.object, "g", .{ .include_name = true, .default_type = true });
    defer a.free(normalized);
    const public = try indexes_api.encodeCreatedIndexConfig(a, "g", normalized);
    defer a.free(public);
    try std.testing.expect(std.mem.indexOf(u8, public, "\"suppress\":") != null);
    try value.object.getPtr("resolvers").?.array.items[0].object.getPtr("suppress").?.object.put(arena.allocator(), "min_chars", .{ .integer = 3 });
    try std.testing.expectError(error.InvalidCreateIndexRequest, normalizeIndexConfigJson(a, value.object, "g", .{ .include_name = true, .default_type = true }));
}

test "typed enrichment producer and graph scorer normalize to legacy storage fields" {
    const alloc = std.testing.allocator;
    const enrichment = try parseArtifactEnrichmentRequest(alloc, "units",
        \\{"name":"units","kind":"asset","field":"url","producer":{"type":"document_extraction","config":{"api_key":"private"}}}
    );
    defer alloc.free(enrichment);
    try std.testing.expect(std.mem.indexOf(u8, enrichment, "\"producer_json\":\"{") != null);
    try std.testing.expect(std.mem.indexOf(u8, enrichment, "\"producer\":") == null);
    try std.testing.expectError(error.UseTypedProducer, parseArtifactEnrichmentRequest(alloc, "units",
        \\{"name":"units","kind":"asset","field":"url","producer":{"type":"document_extraction","config":{}},"producer_json":null}
    ));
    try std.testing.expectError(error.UseTypedProducer, parseArtifactEnrichmentRequest(alloc, "units",
        \\{"name":"units","kind":"asset","producer":{"type":"document_extraction"},"producer_json":"{}"}
    ));

    const graph = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"graph","artifact":{"name":"mentions","kind":"asset","source":{"type":"field","value":"body"},"producer":{"type":"document_extraction","config":{"api_key":"private-graph-key"}}},"resolvers":[{"name":"r","table":"entities","source_artifact":"mentions","resolution_artifact":"resolved","key_template":"{{text}}","scorer":{"comparisons":[],"combine":{"bias":1}}}]}
    , .{});
    defer graph.deinit();
    const normalized = try normalizeIndexConfigJson(alloc, graph.value.object, "g", .{ .include_name = true, .default_type = true });
    defer alloc.free(normalized);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"scorer_json\":\"{") != null);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"scorer\":") == null);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"producer_json\":{") != null);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "private-graph-key") != null);
    const public = try indexes_api.encodeCreatedIndexConfig(alloc, "g", normalized);
    defer alloc.free(public);
    try std.testing.expect(std.mem.indexOf(u8, public, "\"scorer\":{") != null);
    try std.testing.expect(std.mem.indexOf(u8, public, "\"comparisons\":[]") != null);
    try std.testing.expect(std.mem.indexOf(u8, public, "scorer_json") == null);
    try std.testing.expect(std.mem.indexOf(u8, public, "private-graph-key") == null);
    try std.testing.expect(std.mem.indexOf(u8, public, "producer_json") == null);
    const legacy_scorer = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"graph","resolvers":[{"name":"r","table":"entities","source_artifact":"mentions","resolution_artifact":"resolved","key_template":"{{text}}","scorer_json":"{\"comparisons\":[],\"opaque_secret\":\"hidden-scorer\"}"}]}
    , .{});
    defer legacy_scorer.deinit();
    try std.testing.expectError(error.UseTypedScorer, normalizeIndexConfigJson(alloc, legacy_scorer.value.object, "g", .{ .include_name = true, .default_type = true }));
    const legacy_normalized = try stringifyJsonAlloc(alloc, legacy_scorer.value);
    defer alloc.free(legacy_normalized);
    const legacy_public = try indexes_api.encodeCreatedIndexConfig(alloc, "g", legacy_normalized);
    defer alloc.free(legacy_public);
    try std.testing.expect(std.mem.indexOf(u8, legacy_public, "\"comparisons\":[]") != null);
    try std.testing.expect(std.mem.indexOf(u8, legacy_public, "hidden-scorer") == null);
    const invalid_scorer = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"graph","resolvers":[{"name":"r","table":"entities","source_artifact":"mentions","resolution_artifact":"resolved","key_template":"{{text}}","scorer":{"comparisons":[{"name":"bad","left":"text","right":"name","levels":[{"when":"unknown > 0.5","weight":1}]}]}}]}
    , .{});
    defer invalid_scorer.deinit();
    try std.testing.expectError(error.InvalidCreateIndexRequest, normalizeIndexConfigJson(alloc, invalid_scorer.value.object, "g", .{ .include_name = true, .default_type = true }));
}

test "empty legacy graph scorer remains a deterministic resolver" {
    const alloc = std.testing.allocator;
    const graph = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"graph","resolvers":[{"name":"r","table":"entities","source_artifact":"mentions","resolution_artifact":"resolved","key_template":"{{text}}","scorer_json":""}]}
    , .{});
    defer graph.deinit();
    const normalized = try stringifyJsonAlloc(alloc, graph.value);
    defer alloc.free(normalized);
    const public = try indexes_api.encodeCreatedIndexConfig(alloc, "g", normalized);
    defer alloc.free(public);
    try std.testing.expect(std.mem.indexOf(u8, public, "scorer_json") == null);
    try std.testing.expect(std.mem.indexOf(u8, public, "\"scorer\":") == null);
}

fn extractPublicIndexType(object: anytype) ?[]const u8 {
    const Object = @TypeOf(object);
    if (@hasField(Object, "map")) {
        const value = object.map.get("type") orelse return null;
        return switch (value) {
            .string => |str| str,
            else => null,
        };
    }
    const value = object.get("type") orelse return null;
    return switch (value) {
        .string => |str| str,
        else => null,
    };
}

fn validatePublicIndexFields(object: anytype, index_type: public_index_contract.Kind) !void {
    const Object = @TypeOf(object);
    if (@hasField(Object, "map")) {
        var it = object.map.iterator();
        while (it.next()) |entry| {
            if (!public_index_contract.isAllowedConfigField(index_type, entry.key_ptr.*)) return error.InvalidCreateIndexRequest;
            if (entry.value_ptr.* != .null and
                !public_index_contract.rootFieldValueMatches(index_type, entry.key_ptr.*, entry.value_ptr.*))
                return error.InvalidCreateIndexRequest;
        }
        return;
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        if (!public_index_contract.isAllowedConfigField(index_type, entry.key_ptr.*)) return error.InvalidCreateIndexRequest;
        if (entry.value_ptr.* != .null and
            !public_index_contract.rootFieldValueMatches(index_type, entry.key_ptr.*, entry.value_ptr.*))
            return error.InvalidCreateIndexRequest;
    }
}

fn isArtifactBackedFullTextIndex(object: anytype) bool {
    const Object = @TypeOf(object);
    if (@hasField(Object, "map")) {
        return object.map.contains("artifact_name") or object.map.contains("sources") or object.map.contains("enrichments");
    }
    return object.contains("artifact_name") or object.contains("sources") or object.contains("enrichments");
}

fn normalizeCreateTableIndexesFromValue(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return normalizeCreateTableIndexesWithDefaults(alloc, value, true);
}

fn normalizeCreateTableIndexesWithDefaults(alloc: std.mem.Allocator, value: std.json.Value, include_default: bool) ![]u8 {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidCreateTableRequest,
    };

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    if (include_default) try appendDefaultFullTextIndexEntry(alloc, &out, &first);
    var it = object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object) return error.InvalidCreateTableRequest;
        try validateCreateTableIndexName(entry.key_ptr.*);
        const normalized = normalizeIndexConfigJson(alloc, entry.value_ptr.object, entry.key_ptr.*, .{
            .include_name = true,
            .default_type = true,
        }) catch |err| switch (err) {
            error.InvalidCreateIndexRequest => return error.InvalidCreateTableRequest,
            else => return err,
        };
        defer alloc.free(normalized);
        if (include_default and std.mem.eql(u8, entry.key_ptr.*, "default") and
            isPublicFullTextType(extractPublicIndexType(entry.value_ptr.object) orelse "full_text") and
            !isArtifactBackedFullTextIndex(entry.value_ptr.object)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        try out.appendSlice(alloc, normalized);
    }
    try out.append(alloc, '}');
    const normalized = try out.toOwnedSlice(alloc);
    defer alloc.free(normalized);
    // The typed OpenAPI path must establish the same durable incarnation
    // contract as the compatibility parser in tables.zig. Without it, inline
    // embedding indexes are provisioned with a derived runtime identity while
    // the catalog retains an identity-less config; readiness then correctly
    // rejects every otherwise healthy shard as a config mismatch.
    return try coverage_policy.withMissingIncarnationsAlloc(alloc, normalized);
}

fn appendDefaultFullTextIndexEntry(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    first: *bool,
) !void {
    if (!first.*) try out.append(alloc, ',');
    first.* = false;
    try appendJsonString(alloc, out, tables_api.default_full_text_index_name);
    try out.append(alloc, ':');
    try out.appendSlice(alloc, "{\"name\":\"");
    try out.appendSlice(alloc, tables_api.default_full_text_index_name);
    try out.appendSlice(alloc, "\",\"type\":\"full_text\"}");
}

fn validateCreateTableIndexName(index_name: []const u8) !void {
    if (index_name.len == 0 or (std.mem.eql(u8, index_name, "_resolver_record_store") or std.mem.eql(u8, index_name, "_resolver_record_owners") or std.mem.eql(u8, index_name, "_resolver_curation") or std.mem.eql(u8, index_name, "_resolver_namespaces") or std.mem.eql(u8, index_name, "_curation_proposals"))) return error.InvalidCreateTableRequest;
    if (isReservedFullTextIndexName(index_name)) return error.InvalidCreateTableRequest;
}

fn isReservedFullTextIndexName(index_name: []const u8) bool {
    return std.mem.startsWith(u8, index_name, "full_text_index");
}

fn isReservedPublicCreateIndexName(index_name: []const u8) bool {
    return (std.mem.eql(u8, index_name, "_resolver_record_store") or std.mem.eql(u8, index_name, "_resolver_record_owners") or std.mem.eql(u8, index_name, "_resolver_curation") or std.mem.eql(u8, index_name, "_resolver_namespaces") or std.mem.eql(u8, index_name, "_curation_proposals")) or isReservedFullTextIndexName(index_name) or
        std.mem.eql(u8, index_name, "default");
}

fn isPublicFullTextType(index_type: []const u8) bool {
    return std.mem.eql(u8, index_type, "full_text");
}

fn appendField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    key: []const u8,
    value: std.json.Value,
    first: *bool,
) !void {
    // Generated SDKs encode absent optional fields as JSON null. Treat those
    // exactly like omission so typed and raw callers converge on one stored
    // configuration.
    if (value == .null) return;
    if (!first.*) try out.append(alloc, ',');
    first.* = false;
    const encoded_key = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(key, .{})});
    defer alloc.free(encoded_key);
    try out.appendSlice(alloc, encoded_key);
    try out.append(alloc, ':');
    try appendCanonicalPublicValue(alloc, out, value, key);
}

fn appendCanonicalPublicValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
    field_name: ?[]const u8,
) !void {
    // Opaque producer documents are write-only and provider-significant, so
    // preserve their internal null values while canonicalizing public config.
    if (field_name) |name| {
        if (std.mem.eql(u8, name, "producer_json")) {
            if (value == .string) {
                const normalized = try @import("antfly_decisions").cascade.normalizeDisabledAgreementJson(alloc, value.string, &.{ "config", "decider" });
                defer if (normalized) |raw| alloc.free(raw);
                const encoded = try stringifyJsonAlloc(alloc, normalized orelse value.string);
                defer alloc.free(encoded);
                return out.appendSlice(alloc, encoded);
            }
            const encoded = try stringifyNormalizedDecisionProducer(alloc, value);
            defer alloc.free(encoded);
            return out.appendSlice(alloc, encoded);
        }
        if (std.mem.eql(u8, name, "adjudicate") and value == .object) {
            const raw = try stringifyJsonAlloc(alloc, value);
            defer alloc.free(raw);
            if (try @import("antfly_decisions").cascade.normalizeDisabledAgreementJson(alloc, raw, &.{"decider"})) |normalized| {
                defer alloc.free(normalized);
                const parsed = try ant_json.parseFromSlice(ant_json.Value, alloc, normalized, .{ .parse_numbers = false });
                defer parsed.deinit();
                return appendCanonicalPublicValue(alloc, out, parsed.value, null);
            }
        }
    }

    switch (value) {
        .object => |object| {
            try out.append(alloc, '{');
            var first = true;
            var it = object.iterator();
            while (it.next()) |entry| {
                if (entry.value_ptr.* == .null) continue;
                if (!first) try out.append(alloc, ',');
                first = false;
                try appendJsonString(alloc, out, entry.key_ptr.*);
                try out.append(alloc, ':');
                try appendCanonicalPublicValue(alloc, out, entry.value_ptr.*, entry.key_ptr.*);
            }
            try out.append(alloc, '}');
        },
        .array => |array| {
            try out.append(alloc, '[');
            for (array.items, 0..) |item, index| {
                if (index > 0) try out.append(alloc, ',');
                try appendCanonicalPublicValue(alloc, out, item, null);
            }
            try out.append(alloc, ']');
        },
        else => {
            const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
            defer alloc.free(encoded);
            try out.appendSlice(alloc, encoded);
        },
    }
}

fn appendRawJsonField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    key: []const u8,
    raw_json: []const u8,
    first: *bool,
) !void {
    if (!first.*) try out.append(alloc, ',');
    first.* = false;
    try appendJsonString(alloc, out, key);
    try out.append(alloc, ':');
    try out.appendSlice(alloc, raw_json);
}

fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

test "table contract parses create table via generated openapi type" {
    var req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"num_shards\":1,\"description\":\"docs\",\"indexes\":{\"default\":{\"name\":\"default\",\"type\":\"full_text\"}},\"schema\":{\"default_type\":\"doc\"}}",
    );
    defer req.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u32, 1), req.num_shards);
    try std.testing.expectEqualStrings("docs", req.description.?);
    var indexes = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.indexes_json.?, .{});
    defer indexes.deinit();
    try std.testing.expectEqual(@as(usize, 1), indexes.value.object.count());
    const default_index = indexes.value.object.get(tables_api.default_full_text_index_name).?;
    try std.testing.expectEqualStrings(tables_api.default_full_text_index_name, default_index.object.get("name").?.string);
    try std.testing.expectEqualStrings("full_text", default_index.object.get("type").?.string);
    try std.testing.expect(coverage_policy.incarnation(default_index) != null);
    try std.testing.expect(std.mem.indexOf(u8, req.schema_json.?, "\"default_type\":\"doc\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.schema_json.?, "\"version\":0") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.schema_json.?, "\"version\":null") == null);
}

test "table contract preserves multi shard create table requests" {
    var req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"num_shards\":4,\"description\":\"docs\"}",
    );
    defer req.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u32, 4), req.num_shards);
}

test "table contract admits embedding indexes backed by configured inference connections" {
    const a = std.testing.allocator;
    var config = try @import("antfly_local_sources").common_config.Config.parseFromSlice(a,
        \\{"connections":{"provider":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"openai","url":"https://gateway.internal/v1"}}}}
    );
    defer config.deinit();
    const body =
        \\{"num_shards":1,"indexes":{"semantic":{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"openai","model":"connections/provider/models/text-embedding-3-small"}}}}
    ;
    try std.testing.expectError(error.InvalidCreateTableRequest, parseCreateTableRequest(a, body));
    var req = try parseCreateTableRequestWithOptions(a, body, .{ .inference_connections = &config.connections });
    defer req.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, req.indexes_json.?, "connections/provider/models/text-embedding-3-small") != null);
}

test "table contract rejects zero shard create table requests" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, "{\"num_shards\":0}"),
    );
}

test "table contract reports the bounded initial shard range" {
    try std.testing.expectError(
        error.CreateTableShardCountOutOfRange,
        parseCreateTableRequest(std.testing.allocator, "{\"num_shards\":1025}"),
    );
    try std.testing.expectEqualStrings(
        tables_api.table_initial_ranges_error_message,
        createTableRequestErrorMessage(error.CreateTableShardCountOutOfRange, ""),
    );
}

test "table contract encodes internal create table request back to public json" {
    var req: tables_api.CreateTableRequest = .{
        .num_shards = 1,
        .description = try std.testing.allocator.dupe(u8, "docs"),
        .indexes_json = try std.testing.allocator.dupe(u8, "{\"full_text_index_v0\":{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"}}"),
        .schema_json = try std.testing.allocator.dupe(
            u8,
            "{\"version\":0,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}}}",
        ),
    };
    defer req.deinit(std.testing.allocator);

    const body = try encodeCreateTableRequest(std.testing.allocator, req);
    defer std.testing.allocator.free(body);
    var parsed = try metadata_server_openapi.server.parseCreateTableBody(std.testing.allocator, body);
    defer parsed.deinit();
    var raw = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, body, .{});
    defer raw.deinit();
    const root = raw.value.object;

    try std.testing.expectEqual(@as(i64, 1), parsed.value.num_shards.?);
    try std.testing.expectEqualStrings("docs", parsed.value.description.?);
    try std.testing.expect(parsed.value.indexes != null);
    try std.testing.expect(parsed.value.indexes.?.map.count() == 1);
    try std.testing.expect(parsed.value.indexes.?.map.get("full_text_index_v0") != null);
    try std.testing.expect(parsed.value.schema != null);
    try std.testing.expect(root.get("indexes_json") == null);
    try std.testing.expect(root.get("schema_json") == null);
}

test "table contract accepts create table with explicit null optional fields" {
    var req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"num_shards\":1,\"description\":null,\"indexes\":null,\"schema\":null,\"replication_sources\":null}",
    );
    defer req.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u32, 1), req.num_shards);
    try std.testing.expectEqual(@as(?[]u8, null), req.description);
    try std.testing.expect(req.indexes_json != null);
}

test "table contract rejects malformed schema payloads" {
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"document_schemas\":{\"doc\":{}}}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableSchemaRequest,
        parseCreateTableRequest(std.testing.allocator, "{\"schema\":{\"ttl_duration_ns\":-1}}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableSchemaRequest,
        parseCreateTableRequest(std.testing.allocator, "{\"schema\":{\"dynamic_templates\":[{\"name\":\"rank\",\"path_match\":\"rank\",\"mapping\":{\"type\":\"numeric\",\"doc_values\":true}}]}}"),
    );
}

test "table contract rejects caller-managed schema update versions" {
    try std.testing.expectError(
        error.SchemaVersionManagedByBackend,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"version\":7,\"document_schemas\":{}}"),
    );
}

test "table contract rejects caller-managed create schema versions" {
    try std.testing.expectError(
        error.SchemaVersionManagedByBackend,
        parseCreateTableRequest(std.testing.allocator, "{\"schema\":{\"version\":7}}"),
    );
    try std.testing.expectEqual(
        CreateTableRequestErrorDisposition.bad_request,
        classifyCreateTableRequestError(error.SchemaVersionManagedByBackend),
    );
    try std.testing.expectEqualStrings(
        "schema.version is managed by Antfly; omit it",
        createTableRequestErrorMessage(error.SchemaVersionManagedByBackend, "{\"schema\":{\"version\":7}}"),
    );
}

test "table contract normalizes index create request against path name" {
    const config_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "embed_idx",
        "{\"type\":\"embeddings\",\"name\":\"embed_idx\",\"dimension\":3}",
    );
    defer std.testing.allocator.free(config_json);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"dimension\":3}",
        config_json,
    );
}

test "table contract preserves embeddings create request fields" {
    const config_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "embed_idx",
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":384}",
    );
    defer std.testing.allocator.free(config_json);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":384}",
        config_json,
    );
}

test "table contract admits leann dense index requests" {
    const alloc = std.testing.allocator;
    const config_json = try parseCreateIndexRequest(
        alloc,
        "embed_idx",
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":8,\"algorithm\":\"leann\",\"leann\":{\"max_degree\":16}}",
    );
    defer alloc.free(config_json);
    try ant_json.testing.expectEqualJsonText(
        alloc,
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":8,\"algorithm\":\"leann\",\"leann\":{\"max_degree\":16}}",
        config_json,
    );
    for ([_][]const u8{
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":8,\"algorithm\":\"faiss\"}",
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":8,\"algorithm\":\"leann\",\"leann\":16}",
    }) |bad| {
        try std.testing.expectError(error.InvalidCreateIndexRequest, parseCreateIndexRequest(alloc, "embed_idx", bad));
    }
}

test "table contract admits and preserves multi-source index requests" {
    const cases = [_]struct {
        name: []const u8,
        body: []const u8,
        expected_sources: []const u8,
    }{
        .{
            .name = "document_text",
            .body = "{\"type\":\"full_text\",\"field\":\"text\",\"sources\":[{\"artifact\":\"document_units_v1\",\"field\":\"summary\"},{\"artifact\":\"document_chunks_v1\"}]}",
            .expected_sources = "\"sources\":[{\"artifact\":\"document_units_v1\",\"field\":\"summary\"},{\"artifact\":\"document_chunks_v1\"}]",
        },
        .{
            .name = "document_vectors",
            .body = "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"document_dense_v1\"},{\"artifact\":\"document_chunk_dense_v1\"}]}",
            .expected_sources = "\"sources\":[{\"artifact\":\"document_dense_v1\"},{\"artifact\":\"document_chunk_dense_v1\"}]",
        },
        .{
            .name = "document_graph",
            .body = "{\"type\":\"graph\",\"sources\":[{\"artifact\":\"document_relations_v1\",\"path\":\"$.relations[*]\"},{\"artifact\":\"document_links_v1\",\"format\":\"extraction_graph\"}]}",
            .expected_sources = "\"sources\":[{\"artifact\":\"document_relations_v1\",\"path\":\"$.relations[*]\"},{\"artifact\":\"document_links_v1\",\"format\":\"extraction_graph\"}]",
        },
    };

    for (cases) |case| {
        const config_json = try parseCreateIndexRequest(std.testing.allocator, case.name, case.body);
        defer std.testing.allocator.free(config_json);
        try std.testing.expect(std.mem.indexOf(u8, config_json, case.expected_sources) != null);

        const response = try indexes_api.encodeCreatedIndexConfig(std.testing.allocator, case.name, config_json);
        defer std.testing.allocator.free(response);
        try std.testing.expect(std.mem.indexOf(u8, response, case.expected_sources) != null);
    }
}

test "table contract enforces stable graph source identities and numeric targets" {
    const config_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "document_graph",
        "{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"nodes\":{\"target\":42}}]}",
    );
    defer std.testing.allocator.free(config_json);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"target\":42") != null);

    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "document_graph",
            "{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"nodes\":{\"source\":42,\"target\":\"doc:b\"},\"edge\":{\"edge_id\":\"fact:42\"}}]}",
        ),
    );

    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "document_graph",
            "{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"nodes\":{\"source\":true,\"target\":\"doc:b\"}}]}",
        ),
    );
}

test "table contract admits and projects explicit embedding vector space" {
    const config_json = try parseCreateIndexRequest(std.testing.allocator, "document_vectors", "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"document_dense_v1\"},{\"artifact\":\"document_chunk_dense_v1\"}],\"enrichments\":[{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"field\":\"semantic_content\",\"chunk_size\":512},{\"name\":\"document_dense_v1\",\"kind\":\"embedding\",\"field\":\"semantic_content\",\"expected_dims\":3,\"vector_space\":\"searchaf:v1\"},{\"name\":\"document_chunk_dense_v1\",\"kind\":\"embedding\",\"field\":\"text\",\"source_artifact_name\":\"document_chunks_v1\",\"expected_dims\":3,\"vector_space\":\"searchaf:v1\"}]}");
    defer std.testing.allocator.free(config_json);
    try std.testing.expect(std.mem.count(u8, config_json, "\"vector_space\":\"searchaf:v1\"") == 2);

    const response = try indexes_api.encodeCreatedIndexConfig(std.testing.allocator, "document_vectors", config_json);
    defer std.testing.allocator.free(response);
    try std.testing.expect(std.mem.count(u8, response, "\"vector_space\":\"searchaf:v1\"") == 2);
}

test "create index request defers upstream artifact resolution to merged catalog" {
    const config_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "document_vectors",
        "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"document_chunk_dense_v1\"}],\"enrichments\":[{\"name\":\"document_chunk_dense_v1\",\"kind\":\"embedding\",\"field\":\"text\",\"source_artifact_name\":\"document_chunks_v1\",\"expected_dims\":3}]}",
    );
    defer std.testing.allocator.free(config_json);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "document_chunks_v1") != null);
}

test "table contract rejects malformed multi-source members" {
    const invalid = [_][]const u8{
        "{\"type\":\"full_text\",\"sources\":[]}",
        "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"dense_v1\"},{\"artifact\":\"dense_v1\"}]}",
        "{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"path\":\"$.relations[*]\"},{\"artifact\":\"relations_v1\",\"path\":\"$.links[*]\"}]}",
        "{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"chunks_v1\",\"field\":\"\"}]}",
        "{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"chunks_v1\",\"path\":\"$.text\"}]}",
        "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{}]}",
        "{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"dense_v1\"}],\"enrichments\":[{\"name\":\"dense_v1\",\"kind\":\"embedding\",\"field\":\"body\",\"vector_space\":\"\"}]}",
        "{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"chunks_v1\"}],\"enrichments\":[{\"name\":\"chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":512,\"vector_space\":\"dense-v1\"}]}",
        "{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"unknown\":true}]}",
    };
    for (invalid) |body| {
        try std.testing.expectError(
            error.InvalidCreateIndexRequest,
            parseCreateIndexRequest(std.testing.allocator, "multi", body),
        );
    }
}

test "table contract retains pinned embedding identity through table and index admission and responses" {
    const a = std.testing.allocator;
    const identity = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const index = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"google/embeddinggemma-2\",\"api_url\":\"http://localhost:8082\",\"model_identity\":\"" ++ identity ++ "\"}}";
    var table = try parseCreateTableRequest(a, "{\"indexes\":{\"vectors\":" ++ index ++ "}}");
    defer table.deinit(a);
    var catalog = try std.json.parseFromSlice(std.json.Value, a, table.indexes_json.?, .{});
    defer catalog.deinit();
    try std.testing.expectEqualStrings(identity, catalog.value.object.get("vectors").?.object.get("embedder").?.object.get("model_identity").?.string);
    const normalized = try parseCreateIndexRequest(a, "vectors", index);
    defer a.free(normalized);
    const response = try indexes_api.encodeCreatedIndexConfig(a, "vectors", normalized);
    defer a.free(response);
    var created = try std.json.parseFromSlice(std.json.Value, a, response, .{});
    defer created.deinit();
    try std.testing.expectEqualStrings(identity, created.value.object.get("embedder").?.object.get("model_identity").?.string);
}

test "table contract public response omits unknown nested provider fields" {
    const config_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "embed_idx",
        "{\"type\":\"embeddings\",\"dimension\":384,\"embedder\":{\"provider\":\"openai\",\"model\":\"text-embedding-3-small\",\"client_value\":\"private-unknown-field\",\"settings\":{\"opaque\":\"private-nested-value\"}}}",
    );
    defer std.testing.allocator.free(config_json);

    const response = try indexes_api.encodeCreatedIndexConfig(std.testing.allocator, "embed_idx", config_json);
    defer std.testing.allocator.free(response);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"publication_policy\":\"progressive\",\"dimension\":384,\"embedder\":{\"provider\":\"openai\",\"model\":\"text-embedding-3-small\"}}",
        response,
    );
}

test "table contract canonicalizes generated optional null fields" {
    var request = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"num_shards\":1,\"description\":null,\"indexes\":{\"title_body\":{\"description\":null,\"version\":null,\"enrichments\":null,\"coverage_policy\":null,\"external\":null,\"sparse\":null,\"dimension\":3,\"field\":null,\"template\":\"{{title}} {{body}}\",\"embedder\":{\"provider\":\"antfly\",\"model\":\"antfly-embed-v1\",\"api_url\":\"http://127.0.0.1:8080/ai/v1\",\"dimensions\":null},\"summarizer\":null,\"chunker\":null,\"execution\":null,\"type\":\"embeddings\"}},\"schema\":null,\"replication_sources\":null}",
    );
    defer request.deinit(std.testing.allocator);
    var indexes = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, request.indexes_json.?, .{});
    defer indexes.deinit();
    var index_it = indexes.value.object.iterator();
    while (index_it.next()) |entry| {
        try std.testing.expect(coverage_policy.incarnation(entry.value_ptr.*) != null);
        _ = entry.value_ptr.object.swapRemove(coverage_policy.incarnation_field);
    }
    try ant_json.testing.expectEqualJsonValue(
        std.testing.allocator,
        "{\"full_text_index_v0\":{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"},\"title_body\":{\"name\":\"title_body\",\"type\":\"embeddings\",\"dimension\":3,\"template\":\"{{title}} {{body}}\",\"embedder\":{\"provider\":\"antfly\",\"model\":\"antfly-embed-v1\",\"api_url\":\"http://127.0.0.1:8080/ai/v1\"}}}",
        indexes.value,
    );
}

test "table contract preserves graph metric configuration and rejects malformed nested values" {
    const alloc = std.testing.allocator;
    const body =
        \\{"type":"graph","metrics":{"rank":{"kind":"pagerank","max_iterations":20,"edge_filter":{"mode":null,"types":["selected"]}}}}
    ;
    const config = try parseCreateIndexRequest(alloc, "graph_idx", body);
    defer alloc.free(config);
    try ant_json.testing.expectEqualJsonText(alloc,
        \\{"name":"graph_idx","type":"graph","metrics":{"rank":{"kind":"pagerank","max_iterations":20,"edge_filter":{"types":["selected"]}}}}
    , config);
    for ([_][]const u8{
        "{\"metrics\":[]}",
        "{\"metrics\":{\"rank\":{\"kind\":\"bogus\"}}}",
        "{\"metrics\":{\"rank\":{\"max_iterations\":0}}}",
        "{\"metrics\":{\"rank\":{\"damping\":1}}}",
        "{\"metrics\":{\"rank\":{\"secret\":true}}}",
        "{\"metrics\":{\"rank\":{\"edge_filter\":{\"types\":[]}}}}",
        "{\"metrics\":{\"rank\":{\"edge_filter\":{\"mode\":\"all\",\"types\":[\"selected\"]}}}}",
    }) |fields| {
        const invalid = try std.fmt.allocPrint(alloc, "{{\"type\":\"graph\",{s}", .{fields[1..]});
        defer alloc.free(invalid);
        try std.testing.expectError(error.InvalidCreateIndexRequest, parseCreateIndexRequest(alloc, "graph_idx", invalid));
    }
}

test "table contract preserves typed artifact-backed graph configuration" {
    const body =
        \\{"type":"graph","source":{"artifact":"relations_v1","path":"$.relations[*]","format":"extraction_relation","mention_edge_type":"mentions","nodes":{"model":"document","target":"{{ _item.target.text }}"},"edge":{"type":"{{ _item.predicate }}","weight":0.75,"metadata":{"source":"{{ _item.source }}"}},"context":{"doc_fields":["title","body"]}},"artifact":{"name":"relations_v1","kind":"asset","source":{"type":"template","value":"{{ body }}"},"content_type":"application/json","producer":{"type":"document_extraction","api_key":"write-only"},"execution":{"batch_items":8,"batch_bytes":262144}},"algebraic_planning":{"bounded_traversal":{"law":"provenance_semiring"}},"edge_types":[{"name":"mentions"}],"resolvers":[{"name":"kg","table":"entities","source_artifact":"relations_v1","resolution_artifact":"resolution_v1","key_template":"{{ lower _entity.label }}/{{ slug _entity.text }}","candidate_search":"prefix","config_generation":1}]}
    ;
    const config_json = try parseCreateIndexRequest(std.testing.allocator, "relations_graph", body);
    defer std.testing.allocator.free(config_json);
    try ant_json.testing.expectSubsetJsonText(
        std.testing.allocator,
        "{\"name\":\"relations_graph\",\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"nodes\":{\"model\":\"document\",\"target\":\"{{ _item.target.text }}\"},\"edge\":{\"weight\":0.75},\"context\":{\"doc_fields\":[\"title\",\"body\"]}}],\"artifact\":{\"name\":\"relations_v1\",\"source\":{\"type\":\"template\",\"value\":\"{{ body }}\"},\"execution\":{\"batch_items\":8,\"batch_bytes\":262144}},\"algebraic_planning\":{\"bounded_traversal\":{\"law\":\"provenance_semiring\"}},\"resolvers\":[{\"name\":\"kg\",\"candidate_search\":\"prefix\"}]}",
        config_json,
    );

    var table_req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"indexes\":{\"relations_graph\":" ++ body ++ "}}",
    );
    defer table_req.deinit(std.testing.allocator);
    try ant_json.testing.expectSubsetJsonText(
        std.testing.allocator,
        "{\"relations_graph\":{\"type\":\"graph\",\"sources\":[{\"artifact\":\"relations_v1\",\"nodes\":{\"model\":\"document\"},\"edge\":{\"weight\":0.75},\"context\":{\"doc_fields\":[\"title\",\"body\"]}}],\"algebraic_planning\":{\"bounded_traversal\":{\"law\":\"provenance_semiring\"}},\"resolvers\":[{\"name\":\"kg\"}]}}",
        table_req.indexes_json.?,
    );
}

test "table contract rejects ambiguous index source spellings" {
    const invalid = [_][]const u8{
        "{\"type\":\"full_text\",\"artifact_name\":\"chunks_v1\",\"sources\":[{\"artifact\":\"chunks_v2\"}]}",
        "{\"type\":\"graph\",\"source\":{\"artifact\":\"relations_v1\"},\"sources\":[{\"artifact\":\"relations_v2\"}]}",
        "{\"type\":\"graph\",\"source\":{\"artifact\":\"relations_v1\"},\"nodes\":{\"model\":\"document\"},\"sources\":[{\"artifact\":\"relations_v2\"}]}",
        "{\"type\":\"graph\",\"source\":{\"artifact\":\"relations_v1\",\"nodes\":{\"model\":\"document\"}},\"nodes\":{\"model\":\"external\"}}",
        "{\"type\":\"embeddings\",\"dimension\":3,\"field\":\"body\",\"sources\":[{\"artifact\":\"dense_v1\"}]}",
        "{\"type\":\"embeddings\",\"dimension\":3,\"external\":true,\"sources\":[{\"artifact\":\"dense_v1\"}]}",
    };
    for ([_][]const u8{
        "{\"type\":\"embeddings\",\"dimension\":3,\"source_artifact_name\":\"chunks_v1\"}",
        "{\"type\":\"embeddings\",\"dimension\":3,\"embedding_name\":\"dense_v1\",\"sources\":[{\"artifact\":\"dense_v2\"}]}",
    }) |body| {
        try std.testing.expectError(error.UseEmbeddingSources, parseCreateIndexRequest(std.testing.allocator, "legacy", body));
    }
    for (invalid) |body| {
        try std.testing.expectError(
            error.InvalidCreateIndexRequest,
            parseCreateIndexRequest(std.testing.allocator, "ambiguous", body),
        );
    }

    // Generated clients commonly serialize defaulted false booleans. That is
    // not an active external mode and must remain compatible with sources.
    const defaulted_external = try parseCreateIndexRequest(
        std.testing.allocator,
        "vectors",
        "{\"type\":\"embeddings\",\"dimension\":3,\"external\":false,\"sources\":[{\"artifact\":\"dense_v1\"}]}",
    );
    defer std.testing.allocator.free(defaulted_external);
}

test "table contract rejects unknown fields in closed nested index objects" {
    const invalid_requests = [_][]const u8{
        \\{"type":"graph","source":{"artifact":"relations_v1","client_value":"private"}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","client_value":"private"}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset"}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"chunk","source":{"type":"field","value":"relations"}}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","source":{"type":"field","value":""}}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","source":{"type":"document","value":"relations"}}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","source":{"type":"template","value":42}}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","source":{"type":"field","value":"relations","client_value":"private"}}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","source":"relations"}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","field":"relations"}}
        ,
        \\{"type":"graph","artifact":{"name":"relations_v1","kind":"asset","source":{"type":"field","value":"relations"},"execution":{"batch_items":0}}}
        ,
        \\{"type":"graph","source":{"artifact":"relations_v1","format":"unsupported"}}
        ,
        \\{"type":"graph","source":{"kind":"document_field","artifact":"relations_v1"}}
        ,
        \\{"type":"graph","source":{"kind":"artifact","artifact":"relations_v1"}}
        ,
        \\{"type":"graph","resolvers":[{"name":"kg","table":"entities","source_artifact":"relations_v1","resolution_artifact":"resolution_v1","key_template":"{{label}}","client_value":"private"}]}
        ,
        \\{"type":"graph","edge_types":[{"name":"mentions","client_value":"private"}]}
        ,
        \\{"type":"graph","edge_types":[{"name":"mentions","required_metadata":{"client_value":"private"}}]}
        ,
        \\{"type":"graph","edge_types":[{"topology":"graph"}]}
        ,
        \\{"type":"graph","source":{"artifact":"relations_v1","path":{"client_value":"private"}}}
        ,
        \\{"type":"graph","resolvers":[{"name":"kg","table":"entities","source_artifact":"relations_v1","resolution_artifact":"resolution_v1","key_template":"{{label}}","candidate_limit":{"client_value":"private"}}]}
        ,
        \\{"type":"graph","nodes":{"model":"document"}}
        ,
        \\{"type":"graph","edge":{"type":"mentions"}}
        ,
        \\{"type":"graph","context":{"doc_fields":["title"]}}
        ,
        \\{"type":"graph","nodes":{"model":"document","client_value":"private"}}
        ,
        \\{"type":"graph","nodes":{"model":"unsupported"}}
        ,
        \\{"type":"graph","edge":{"weight":{"client_value":"private"}}}
        ,
        \\{"type":"graph","context":{"doc_fields":["title",""]}}
        ,
        \\{"type":"graph","algebraic_planning":{"bounded_traversal":{"law":"min_plus_semiring"}}}
        ,
        \\{"type":"graph","algebraic_planning":{"bounded_traversal":{"law":"provenance_semiring","client_value":"private"}}}
        ,
        \\{"type":"graph","algebraic_planning":{"bounded_traversal":{"law":"provenance_semiring","enabled":false}}}
        ,
        \\{"type":"embeddings","dimension":384,"chunker":{"provider":"antfly","model":"fixed","client_value":"private"}}
        ,
        \\{"type":"embeddings","dimension":384,"chunker":{"provider":"antfly","model":"fixed","text":{"target_tokens":500,"client_value":"private"}}}
        ,
        \\{"type":"embeddings","dimension":384,"chunker":{"provider":"antfly","model":{"client_value":"private"}}}
        ,
        \\{"type":"embeddings","dimension":384,"chunker":{"model":"fixed"}}
        ,
        \\{"type":"embeddings","dimension":384,"execution":{"embedding":{"batch_items":32,"client_value":"private"}}}
        ,
        \\{"type":"embeddings","dimension":384,"execution":{"embedding":{"batch_items":{"client_value":"private"}}}}
        ,
        \\{"type":"embeddings","dimension":384,"execution":{"client_value":{"batch_items":32}}}
        ,
        \\{"type":"embeddings","dimension":384,"template":{"client_value":"private"}}
        ,
    };
    for (invalid_requests) |request| {
        try std.testing.expectError(
            error.InvalidCreateIndexRequest,
            parseCreateIndexRequest(std.testing.allocator, "test_idx", request),
        );
    }
}

test "table contract preserves boolean hard separators in chunked indexes" {
    const a = std.testing.allocator;
    const values = [_]std.json.Value{ .{ .bool = true }, .{ .bool = false }, .null, .{ .integer = 1 }, .{ .string = "true" } };
    for (values) |value| {
        const body = try std.json.Stringify.valueAlloc(a, .{
            .type = "embeddings",
            .dimension = 3,
            .chunker = .{
                .provider = "antfly",
                .model = "fixed",
                .text = .{ .target_tokens = 4, .separator = " ", .hard_separator = value },
            },
        }, .{});
        defer a.free(body);
        if (value != .bool and value != .null) {
            try std.testing.expectError(error.InvalidCreateIndexRequest, parseCreateIndexRequest(a, "dense", body));
            continue;
        }
        const normalized = try parseCreateIndexRequest(a, "dense", body);
        defer a.free(normalized);
        const created = try indexes_api.encodeCreatedIndexConfig(a, "dense", normalized);
        defer a.free(created);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, created, .{});
        defer parsed.deinit();
        const text = parsed.value.object.get("chunker").?.object.get("text").?.object;
        try std.testing.expectEqualStrings(" ", text.get("separator").?.string);
        if (value == .null) {
            try std.testing.expect(!text.contains("hard_separator"));
        } else {
            try std.testing.expectEqual(value.bool, text.get("hard_separator").?.bool);
        }
    }
}

test "table contract treats nullable nested index fields as omitted" {
    const config_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "relations_graph",
        "{\"type\":\"graph\",\"source\":null,\"artifact\":null,\"algebraic_planning\":null,\"edge_types\":null,\"resolvers\":null}",
    );
    defer std.testing.allocator.free(config_json);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"name\":\"relations_graph\",\"type\":\"graph\"}",
        config_json,
    );

    const embedding_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "semantic_chunks",
        "{\"type\":\"embeddings\",\"dimension\":384,\"chunker\":{\"provider\":\"antfly\",\"model\":\"fixed\",\"text\":null,\"audio\":null},\"execution\":null}",
    );
    defer std.testing.allocator.free(embedding_json);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"name\":\"semantic_chunks\",\"type\":\"embeddings\",\"dimension\":384,\"chunker\":{\"provider\":\"antfly\",\"model\":\"fixed\"}}",
        embedding_json,
    );
}

test "external lake public table contract preserves boolean stored text source" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "true", "false" }) |value| {
        const config = try std.fmt.allocPrint(a, "{{\"type\":\"full_text\",\"field\":\"body\",\"store_source\":{s}}}", .{value});
        defer a.free(config);
        const body = try std.fmt.allocPrint(a, "{{\"indexes\":{{\"body_text\":{s}}}}}", .{config});
        defer a.free(body);
        var request = try parseCreateTableRequest(a, body);
        defer request.deinit(a);
        var indexes = try std.json.parseFromSlice(std.json.Value, a, request.indexes_json.?, .{});
        defer indexes.deinit();
        try std.testing.expectEqual(std.mem.eql(u8, value, "true"), indexes.value.object.get("body_text").?.object.get("store_source").?.bool);
        const index = try parseCreateIndexRequest(a, "body_text", config);
        defer a.free(index);
        const public = try indexes_api.encodeCreatedIndexConfig(a, "body_text", index);
        defer a.free(public);
        var response = try std.json.parseFromSlice(std.json.Value, a, public, .{});
        defer response.deinit();
        try std.testing.expectEqual(std.mem.eql(u8, value, "true"), response.value.object.get("store_source").?.bool);
    }
    for ([_][]const u8{ "1", "\"true\"", "[]", "{}" }) |value| {
        const config = try std.fmt.allocPrint(a, "{{\"type\":\"full_text\",\"store_source\":{s}}}", .{value});
        defer a.free(config);
        try std.testing.expectError(error.InvalidCreateIndexRequest, parseCreateIndexRequest(a, "body_text", config));
        const body = try std.fmt.allocPrint(a, "{{\"indexes\":{{\"body_text\":{s}}}}}", .{config});
        defer a.free(body);
        try std.testing.expectError(error.InvalidCreateTableRequest, parseCreateTableRequest(a, body));
    }
}

test "table contract rejects unsupported index kinds before admission" {
    const supported = [_][]const u8{
        "{\"indexes\":{\"search\":{\"type\":\"full_text\"}}}",
        "{\"indexes\":{\"semantic\":{\"type\":\"embeddings\",\"dimension\":3}}}",
        "{\"indexes\":{\"relations\":{\"type\":\"graph\"}}}",
        "{\"indexes\":{\"features\":{\"type\":\"algebraic\"}}}",
    };
    for (supported) |body| {
        var req = try parseCreateTableRequest(std.testing.allocator, body);
        req.deinit(std.testing.allocator);
    }

    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"legacy\":{\"type\":\"aknn_v0\"}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "legacy",
            "{\"type\":\"aknn_v0\"}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"bad\":{\"type\":7}}}",
        ),
    );
}

test "table contract rejects graph configs the runtime cannot materialize" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"relations\":{\"type\":\"graph\",\"source\":{\"artifact\":\"relations_v1\",\"path\":\"$.relations[0]\"}}}}",
        ),
    );
}

test "table contract rejects non-go full text fields" {
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "search_idx",
            "{\"name\":\"search_idx\",\"type\":\"full_text\",\"chunk_name\":\"serverless_chunk_preview\"}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"full_text_index_v1\":{\"type\":\"full_text\",\"chunk_name\":\"serverless_chunk_preview\"}}}",
        ),
    );
}

test "table contract maps the default alias and preserves named full-text indexes" {
    var req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"description\":\"docs\",\"indexes\":{\"default\":{},\"body_search\":{\"type\":\"full_text\",\"field\":\"body\"},\"embed_idx\":{\"type\":\"embeddings\",\"dimension\":384}}}",
    );
    defer req.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("docs", req.description.?);
    var indexes = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.indexes_json.?, .{});
    defer indexes.deinit();
    try std.testing.expect(indexes.value.object.get("default") == null);
    const full_text = indexes.value.object.get("full_text_index_v0").?.object;
    try std.testing.expectEqualStrings("full_text_index_v0", full_text.get("name").?.string);
    try std.testing.expectEqualStrings("full_text", full_text.get("type").?.string);
    const body_search = indexes.value.object.get("body_search").?.object;
    try std.testing.expectEqualStrings("body_search", body_search.get("name").?.string);
    try std.testing.expectEqualStrings("full_text", body_search.get("type").?.string);
    try std.testing.expectEqualStrings("body", body_search.get("field").?.string);
    const embedding = indexes.value.object.get("embed_idx").?.object;
    try std.testing.expectEqualStrings("embed_idx", embedding.get("name").?.string);
    try std.testing.expectEqualStrings("embeddings", embedding.get("type").?.string);
    try std.testing.expectEqual(@as(i64, 384), embedding.get("dimension").?.integer);
    try std.testing.expect(coverage_policy.incarnation(.{ .object = embedding }) != null);
}

test "table contract accepts public full text create index" {
    const config_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "search_idx",
        "{\"type\":\"full_text\"}",
    );
    defer std.testing.allocator.free(config_json);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"name\":\"search_idx\",\"type\":\"full_text\"}",
        config_json,
    );

    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "default",
            "{}",
        ),
    );
}

test "table contract accepts the transcriber enrichment shorthand" {
    const transcript_index =
        "{\"type\":\"full_text\",\"field\":\"text\",\"artifact_name\":\"call_chunks_v1\",\"enrichments\":[{\"name\":\"call_transcripts_v1\",\"kind\":\"asset\",\"field\":\"recording_url\",\"transcriber\":{\"provider\":\"antfly\",\"model\":\"openai/whisper-small\",\"language_code\":\"en\",\"timestamps\":true}},{\"name\":\"call_chunks_v1\",\"kind\":\"chunk\",\"source_artifact_name\":\"call_transcripts_v1\",\"field\":\"text\",\"chunk_size\":256}]}";
    const config_json = try parseCreateIndexRequest(std.testing.allocator, "call_text", transcript_index);
    defer std.testing.allocator.free(config_json);
    // The shorthand is expanded at admission into the write-only producer
    // document plus a JSON content type, so nothing downstream sees it.
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"transcriber\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"content_type\":\"application/json\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"producer_json\":\"{\\\"type\\\":\\\"document_extraction\\\",\\\"config\\\":{\\\"transcription\\\":{\\\"transcriber\\\":{\\\"provider\\\":\\\"antfly\\\"") != null);

    var table_req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"indexes\":{\"call_text\":" ++ transcript_index ++ "}}",
    );
    defer table_req.deinit(std.testing.allocator);
    try std.testing.expect(std.mem.indexOf(u8, table_req.indexes_json.?, "\"transcriber\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, table_req.indexes_json.?, "document_extraction") != null);

    // A chunk stream cannot hold transcripts, and the shorthand does not
    // combine with a hand-written producer.
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "call_text",
            "{\"type\":\"full_text\",\"field\":\"text\",\"enrichments\":[{\"name\":\"t\",\"kind\":\"chunk\",\"field\":\"url\",\"chunk_size\":8,\"transcriber\":{\"provider\":\"antfly\",\"model\":\"m\"}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "call_text",
            "{\"type\":\"full_text\",\"field\":\"text\",\"enrichments\":[{\"name\":\"t\",\"kind\":\"asset\",\"field\":\"url\",\"transcriber\":{\"provider\":\"antfly\",\"model\":\"m\"},\"producer\":{}}]}",
        ),
    );

    // The shorthand is an object; anything else is a malformed request.
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "call_text",
            "{\"type\":\"full_text\",\"field\":\"text\",\"enrichments\":[{\"name\":\"t\",\"kind\":\"asset\",\"field\":\"url\",\"transcriber\":\"antfly\"}]}",
        ),
    );
}

test "table contract preserves artifact-backed public full text indexes" {
    const artifact_index =
        "{\"type\":\"full_text\",\"field\":\"text\",\"artifact_name\":\"document_chunks_v1\",\"enrichments\":[{\"name\":\"document_units_v1\",\"kind\":\"asset\",\"field\":\"url\",\"content_type\":\"application/json\",\"producer\":{\"type\":\"document_extraction\",\"config\":{}}},{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"source_artifact_name\":\"document_units_v1\",\"field\":\"text\",\"chunk_size\":512,\"chunk_overlap\":50}]}";
    const config_json = try parseCreateIndexRequest(std.testing.allocator, "document_text", artifact_index);
    defer std.testing.allocator.free(config_json);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"field\":\"text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"artifact_name\":\"document_chunks_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"enrichments\"") != null);

    var table_req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"indexes\":{\"document_text\":" ++ artifact_index ++ "}}",
    );
    defer table_req.deinit(std.testing.allocator);
    try std.testing.expect(std.mem.indexOf(u8, table_req.indexes_json.?, "\"document_text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, table_req.indexes_json.?, "\"artifact_name\":\"document_chunks_v1\"") != null);

    const multi_source = try parseCreateIndexRequest(
        std.testing.allocator,
        "document_text_union",
        "{\"type\":\"full_text\",\"field\":\"text\",\"sources\":[{\"artifact\":\"title_chunks_v1\"},{\"artifact\":\"body_chunks_v1\"}]}",
    );
    defer std.testing.allocator.free(multi_source);
    try std.testing.expect(std.mem.indexOf(u8, multi_source, "\"field\":\"text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, multi_source, "\"sources\":[") != null);

    var multi_source_table = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"indexes\":{\"document_vectors\":{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"document_dense_v1\"}],\"embedder\":{\"provider\":\"antfly\",\"model\":\"antflydb/clipclap\"},\"enrichments\":[{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":512},{\"name\":\"document_dense_v1\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":3}]},\"document_text_union\":{\"type\":\"full_text\",\"field\":\"text\",\"sources\":[{\"artifact\":\"document_chunks_v1\"}]}}}",
    );
    defer multi_source_table.deinit(std.testing.allocator);
    try std.testing.expect(std.mem.indexOf(u8, multi_source_table.indexes_json.?, "\"document_text_union\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, multi_source_table.indexes_json.?, "\"sources\":[{\"artifact\":\"document_chunks_v1\"}]") != null);

    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(std.testing.allocator, "empty_field", "{\"type\":\"full_text\",\"field\":\"\"}"),
    );

    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "full_text_index_v1",
            "{}",
        ),
    );
}

test "table contract rejects invalid inline artifact enrichments before admission" {
    try std.testing.expectError(
        error.TableEnrichmentsRequireArtifactEndpoint,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"enrichments\":[{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"text\",\"chunk_size\":512}]}",
        ),
    );
    try std.testing.expectEqualStrings(
        "table-level enrichments must be registered with PUT /db/v1/tables/{tableName}/artifacts/{artifactName}/enrichment",
        createTableRequestErrorMessage(error.TableEnrichmentsRequireArtifactEndpoint, "{}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"document_text\":{\"type\":\"full_text\",\"artifact_name\":\"chunks\",\"enrichments\":[{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"text\"}]}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"document_text\":{\"type\":\"full_text\",\"enrichments\":\"not-an-array\"}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "document_text",
            "{\"type\":\"full_text\",\"enrichments\":[false]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "document_text",
            "{\"type\":\"full_text\",\"enrichments\":[{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"text\",\"chunk_size\":512,\"chunk_overalp\":50}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "document_text",
            "{\"type\":\"full_text\",\"enrichments\":[{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"text\",\"chunk_size\":512,\"execution\":{\"batch_itmes\":4}}]}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateIndexRequest,
        parseCreateIndexRequest(
            std.testing.allocator,
            "document_text",
            "{\"type\":\"full_text\",\"enrichments\":[{\"name\":\"units\",\"kind\":\"asset\",\"field\":\"url\",\"producer\":\"{\"}]}",
        ),
    );
}

test "table contract normalizes public artifact enrichment request" {
    const config_json = try parseArtifactEnrichmentRequest(
        std.testing.allocator,
        "document_chunks_v1",
        "{\"kind\":\"chunk\",\"source_artifact_name\":\"document_units_v1\",\"field\":\"text\",\"chunk_size\":512,\"chunk_overlap\":50,\"full_text_index\":true}",
    );
    defer std.testing.allocator.free(config_json);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"name\":\"document_chunks_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"kind\":\"chunk\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"full_text_index\":true") != null);

    try std.testing.expectError(
        error.InvalidArtifactEnrichmentRequest,
        parseArtifactEnrichmentRequest(
            std.testing.allocator,
            "document_chunks_v1",
            "{\"name\":\"other\",\"kind\":\"chunk\",\"field\":\"text\",\"chunk_size\":512}",
        ),
    );
    const asset_config_json = try parseArtifactEnrichmentRequest(
        std.testing.allocator,
        "document_units_v1",
        "{\"kind\":\"asset\",\"field\":\"url\",\"full_text_index\":true}",
    );
    defer std.testing.allocator.free(asset_config_json);
    try std.testing.expect(std.mem.indexOf(u8, asset_config_json, "\"name\":\"document_units_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, asset_config_json, "\"kind\":\"asset\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, asset_config_json, "\"full_text_index\":true") != null);

    // Field mappings (#1791): the member is public and its shape is closed.
    const seeded_config_json = try parseArtifactEnrichmentRequest(
        std.testing.allocator,
        "labels",
        "{\"kind\":\"asset\",\"content_type\":\"text/plain\",\"seed\":{\"field\":\"legacy\",\"format\":\"text\",\"on_missing\":null}}",
    );
    defer std.testing.allocator.free(seeded_config_json);
    try std.testing.expect(std.mem.indexOf(u8, seeded_config_json, "\"seed\":{\"field\":\"legacy\"") != null);
    for ([_][]const u8{
        "{\"kind\":\"asset\",\"seed\":\"legacy\"}",
        "{\"kind\":\"asset\",\"seed\":{\"format\":\"text\"}}",
        "{\"kind\":\"asset\",\"seed\":{\"field\":\"legacy\",\"on_missing\":\"ignore\"}}",
        "{\"kind\":\"asset\",\"seed\":{\"field\":\"legacy\",\"fields\":1}}",
        "{\"kind\":\"asset\",\"seed_json\":\"{}\"}",
    }) |invalid| try std.testing.expectError(error.InvalidArtifactEnrichmentRequest, parseArtifactEnrichmentRequest(std.testing.allocator, "labels", invalid));

    const embedding_config_json = try parseArtifactEnrichmentRequest(
        std.testing.allocator,
        "document_dense_v1",
        "{\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":384,\"producer\":{\"provider\":\"antfly\",\"model\":\"BAAI/bge-small-en-v1.5\",\"url\":\"http://127.0.0.1:8080/ai/v1\"}}",
    );
    defer std.testing.allocator.free(embedding_config_json);
    var parsed_embedding = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, embedding_config_json, .{});
    defer parsed_embedding.deinit();
    try std.testing.expectEqualStrings(
        "{\"provider\":\"antfly\",\"model\":\"BAAI/bge-small-en-v1.5\",\"url\":\"http://127.0.0.1:8080/ai/v1\"}",
        parsed_embedding.value.object.get("producer_json").?.string,
    );

    const inline_index_json = try parseCreateIndexRequest(
        std.testing.allocator,
        "document_vectors",
        "{\"type\":\"embeddings\",\"dimension\":384,\"sources\":[{\"artifact\":\"document_dense_v1\"}],\"enrichments\":[{\"name\":\"document_dense_v1\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":384,\"producer\":{\"provider\":\"antfly\",\"model\":\"BAAI/bge-small-en-v1.5\"}}]}",
    );
    defer std.testing.allocator.free(inline_index_json);
    var parsed_inline = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, inline_index_json, .{});
    defer parsed_inline.deinit();
    const inline_producer = parsed_inline.value.object.get("enrichments").?.array.items[0].object.get("producer_json").?;
    try std.testing.expect(inline_producer == .string);
    try std.testing.expectEqualStrings(
        "{\"provider\":\"antfly\",\"model\":\"BAAI/bge-small-en-v1.5\"}",
        inline_producer.string,
    );
}

test "table contract rejects reserved full text index names on create table" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"full_text_index_v1\":{\"type\":\"embeddings\",\"dimension\":3}}}",
        ),
    );
}

test "table contract rejects unsupported index kinds before catalog admission" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"unsupported_idx\":{\"type\":\"unsupported\"}}}",
        ),
    );
}

test "table contract rejects unknown fields for every public index variant" {
    const invalid_requests = [_][]const u8{
        "{\"type\":\"full_text\",\"unknown\":true}",
        "{\"type\":\"embeddings\",\"external\":true,\"dimension\":384,\"unknown\":true}",
        "{\"type\":\"graph\",\"unknown\":true}",
        "{\"type\":\"algebraic\",\"unknown\":true}",
    };
    for (invalid_requests) |request| {
        try std.testing.expectError(
            error.InvalidCreateIndexRequest,
            parseCreateIndexRequest(std.testing.allocator, "test_idx", request),
        );
    }

    const valid_with_common_fields = try parseCreateIndexRequest(
        std.testing.allocator,
        "embed_idx",
        "{\"type\":\"embeddings\",\"description\":\"semantic search\",\"version\":1,\"external\":true,\"dimension\":384}",
    );
    defer std.testing.allocator.free(valid_with_common_fields);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"description\":\"semantic search\",\"version\":1,\"external\":true,\"dimension\":384}",
        valid_with_common_fields,
    );
}

test "table contract keeps operational create request failures on the internal error path" {
    try std.testing.expectEqual(
        CreateTableRequestErrorDisposition.bad_request,
        classifyCreateTableRequestError(error.InvalidCreateTableRequest),
    );
    try std.testing.expectEqual(
        CreateTableRequestErrorDisposition.bad_request,
        classifyCreateTableRequestError(error.SyntaxError),
    );
    try std.testing.expectEqual(
        CreateTableRequestErrorDisposition.internal_failure,
        classifyCreateTableRequestError(error.OutOfMemory),
    );
    try std.testing.expectEqual(
        CreateTableRequestErrorDisposition.internal_failure,
        classifyCreateTableRequestError(error.EntropyUnavailable),
    );
    try std.testing.expectEqual(
        CreateTableRequestErrorDisposition.internal_failure,
        classifyCreateTableRequestError(error.Canceled),
    );

    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expectError(
        error.OutOfMemory,
        parseCreateTableRequest(failing.allocator(), "{}"),
    );
}

test "table contract normalizes table-definition indexes with versioned full text entries" {
    var parsed = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v1\":{\"type\":\"full_text\"},\"semantic_idx\":{\"type\":\"embeddings\",\"dimension\":3}}",
        .{},
    );
    defer parsed.deinit();

    const normalized = try normalizeTableDefinitionIndexesValueAlloc(std.testing.allocator, parsed.value);
    defer std.testing.allocator.free(normalized);

    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"full_text_index_v0\":{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"full_text_index_v1\":{\"name\":\"full_text_index_v1\",\"type\":\"full_text\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"semantic_idx\":{\"name\":\"semantic_idx\",\"type\":\"embeddings\",\"dimension\":3}") != null);
}

test "table contract preserves named full text indexes with matching name fields" {
    var req = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"num_shards\":1,\"indexes\":{\"search_idx\":{\"name\":\"search_idx\",\"type\":\"full_text\"},\"embed_idx\":{\"name\":\"embed_idx\",\"type\":\"embeddings\",\"external\":true,\"dimension\":3}}}",
    );
    defer req.deinit(std.testing.allocator);
    var indexes = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.indexes_json.?, .{});
    defer indexes.deinit();
    for ([_][]const u8{ "full_text_index_v0", "search_idx", "embed_idx" }) |name| {
        const config = indexes.value.object.get(name).?;
        try std.testing.expectEqualStrings(name, config.object.get("name").?.string);
        try std.testing.expectEqualStrings(if (std.mem.eql(u8, name, "embed_idx")) "embeddings" else "full_text", config.object.get("type").?.string);
        try std.testing.expect(coverage_policy.incarnation(config) != null);
    }
}

test "table contract preserves arbitrary public full text names in table-definition indexes" {
    var parsed = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        "{\"search_idx\":{\"type\":\"full_text\"}}",
        .{},
    );
    defer parsed.deinit();

    const normalized = try normalizeTableDefinitionIndexesValueAlloc(std.testing.allocator, parsed.value);
    defer std.testing.allocator.free(normalized);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"search_idx\":{\"name\":\"search_idx\",\"type\":\"full_text\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"full_text_index_v0\"") != null);
}

test "table contract rejects create-table index names that disagree with their map identity" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"body_search\":{\"name\":\"other\",\"type\":\"full_text\",\"field\":\"body\"}}}",
        ),
    );
}

test "table contract schema update error message explains public sortable replacement for doc values" {
    try std.testing.expectEqualStrings(
        "invalid schema update request: doc_values is internal; use sortable: true on scalar mappings",
        schemaUpdateRequestErrorMessage(error.InvalidSchemaUpdateRequest, "{\"dynamic_templates\":[{\"mapping\":{\"type\":\"keyword\",\"doc_values\":true}}]}"),
    );
    try std.testing.expectEqualStrings(
        "invalid schema update request",
        schemaUpdateRequestErrorMessage(error.InvalidSchemaUpdateRequest, "{\"dynamic_templates\":[{\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}"),
    );
    try std.testing.expectEqualStrings(
        "invalid create table request: schema doc_values is internal; use sortable: true on scalar mappings",
        createTableRequestErrorMessage(error.InvalidCreateTableSchemaRequest, "{\"schema\":{\"dynamic_templates\":[{\"mapping\":{\"type\":\"keyword\",\"doc_values\":true}}]}}"),
    );
    try std.testing.expectEqualStrings(
        "invalid create table request",
        createTableRequestErrorMessage(error.InvalidCreateTableSchemaRequest, "{\"schema\":{\"dynamic_templates\":[{\"mapping\":{\"type\":\"keyword\",\"sortable\":true}}]}}"),
    );
}

// The local materializer and metadata must publish the same default identity.
test "create table default index incarnation survives the system catalog hop" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "", "{}", "{\"indexes\":null}" }) |body| {
        var request = try parseCreateTableRequest(alloc, body);
        defer request.deinit(alloc);
        const encoded = try tables_api.encodeStoredCreateTableRequestAlloc(alloc, request);
        defer alloc.free(encoded);
        var stored = try tables_api.parseStoredCreateTableRequest(alloc, encoded);
        defer stored.deinit(alloc);
        var before = try std.json.parseFromSlice(std.json.Value, alloc, request.indexes_json.?, .{});
        defer before.deinit();
        var after = try std.json.parseFromSlice(std.json.Value, alloc, stored.indexes_json.?, .{});
        defer after.deinit();
        const incarnation = coverage_policy.incarnation(before.value.object.get("full_text_index_v0").?) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(incarnation, coverage_policy.incarnation(after.value.object.get("full_text_index_v0").?).?);
    }
}

test "lake SQL public create accepts an unpublished inference draft only for creation" {
    const a = std.testing.allocator;
    var draft = try parseCreateTableRequest(a, "{\"schema\":{\"storage_mode\":\"relational\",\"base_source\":{\"kind\":\"external\",\"format\":\"parquet\",\"table_id\":\"events\",\"uri\":\"file:///tmp/lake\"}}}");
    defer draft.deinit(a);
    try std.testing.expect(draft.schema_json != null);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, tables_api.parseSchemaUpdateRequest(a, draft.schema_json.?));
    try std.testing.expectError(error.InvalidCreateTableSchemaRequest, parseCreateTableRequest(a, "{\"schema\":{\"storage_mode\":\"relational\"}}"));
}

test "external lake public contract preserves opt-in indexes across metadata normalization" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "parquet", "iceberg" }) |format| {
        for ([_][]const u8{ "", ",\"indexes\":{}", ",\"indexes\":{\"label_text\":{\"type\":\"full_text\",\"field\":\"label\"}}" }) |indexes| {
            const body = try std.fmt.allocPrint(a, "{{\"schema\":{{\"storage_mode\":\"relational\",\"base_source\":{{\"kind\":\"external\",\"table_id\":\"lake\",\"format\":\"{s}\",\"uri\":\"file:///lake\"}}}}{s}}}", .{ format, indexes });
            defer a.free(body);
            var request = try parseCreateTableRequest(a, body);
            defer request.deinit(a);
            var parsed = try std.json.parseFromSlice(std.json.Value, a, request.indexes_json.?, .{});
            defer parsed.deinit();
            try std.testing.expect(!parsed.value.object.contains(tables_api.default_full_text_index_name));
            try std.testing.expectEqual(@as(usize, if (std.mem.indexOf(u8, indexes, "label_text") != null) 1 else 0), parsed.value.object.count());
            const encoded = try tables_api.encodeStoredCreateTableRequestAlloc(a, request);
            defer a.free(encoded);
            var stored = try tables_api.parseStoredCreateTableRequest(a, encoded);
            defer stored.deinit(a);
            try std.testing.expectEqualStrings(request.indexes_json.?, stored.indexes_json.?);
        }
    }
}

test "external lake public contract admits typed aggregate recipes and SDK optional nulls" {
    const a = std.testing.allocator;
    const body =
        \\{"type":"algebraic","derive_from_schema":true,"aggregates":[{"name":"total","op":"sum","measure":"amount","group_by":null},{"name":"rows","op":"count","measure":null}]}
    ;
    const normalized = try parseCreateIndexRequest(a, "stats", body);
    defer a.free(normalized);
    try @import("tables.zig").validatePublicAlgebraicIndexJson(a, normalized);
    const schema =
        \\{"version":0,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"amount":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const expanded = try @import("tables.zig").expandSchemaDerivedAlgebraicIndexAlloc(a, "lake", normalized, schema);
    defer a.free(expanded);
    const config_api = @import("antfly_local_sources").storage_db_algebraic_index_config;
    const runtime_config = try @import("antfly_local_sources").api_table_index_config.parseIndexConfig(a, "stats", expanded);
    defer a.free(runtime_config.name);
    defer a.free(runtime_config.config_json);
    var config = try std.json.parseFromSlice(config_api.Config, a, runtime_config.config_json, .{});
    defer config.deinit();
    try std.testing.expectEqual(@as(u32, 0), config.value.schema_version);
    try config_api.validateConfig(config.value);
    try @import("antfly_local_sources").storage_db_algebraic_index.validateConfig(config.value);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, expanded, .{});
    defer parsed.deinit();
    const mats = parsed.value.object.get("materializations").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), mats.len);
    try std.testing.expect(mats[0].object.get("group_by") == null);
    try std.testing.expect(mats[1].object.get("measure") == null);
    const indexes = try std.fmt.allocPrint(a, "{{\"stats\":{s}}}", .{expanded});
    defer a.free(indexes);
    const regenerated = try @import("tables.zig").regenerateAlgebraicIndexesFromSchemaAlloc(a, "lake", indexes, schema);
    defer a.free(regenerated);
    var after = try std.json.parseFromSlice(std.json.Value, a, regenerated, .{});
    defer after.deinit();
    try std.testing.expectEqual(@as(usize, 2), after.value.object.get("stats").?.object.get("materializations").?.array.items.len);
}

test "external lake public full text source storage round trips boolean opt in" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "true", "false", "null" }) |value| {
        const config = try std.fmt.allocPrint(a, "{{\"type\":\"full_text\",\"field\":\"body\",\"store_source\":{s}}}", .{value});
        defer a.free(config);
        const normalized = try parseCreateIndexRequest(a, "text", config);
        defer a.free(normalized);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, normalized, .{});
        defer parsed.deinit();
        if (std.mem.eql(u8, value, "null")) {
            try std.testing.expect(!parsed.value.object.contains("store_source"));
        } else {
            try std.testing.expectEqual(std.mem.eql(u8, value, "true"), parsed.value.object.get("store_source").?.bool);
        }
        // Exercise typed scalar parsing and the compatibility path used
        // when required OpenAPI scalars such as num_shards are omitted.
        for ([_][]const u8{ "", "\"num_shards\":1," }) |prefix| {
            const body = try std.fmt.allocPrint(a, "{{{s}\"indexes\":{{\"text\":{s}}}}}", .{ prefix, config });
            defer a.free(body);
            var request = try parseCreateTableRequest(a, body);
            defer request.deinit(a);
            var indexes = try std.json.parseFromSlice(std.json.Value, a, request.indexes_json.?, .{});
            defer indexes.deinit();
            const stored = indexes.value.object.get("text").?.object.get("store_source");
            if (std.mem.eql(u8, value, "null")) try std.testing.expect(stored == null) else try std.testing.expectEqual(std.mem.eql(u8, value, "true"), stored.?.bool);
        }
    }
    for ([_][]const u8{ "\"true\"", "1", "[]", "{}" }) |value| {
        const config = try std.fmt.allocPrint(a, "{{\"type\":\"full_text\",\"store_source\":{s}}}", .{value});
        defer a.free(config);
        try std.testing.expectError(error.InvalidCreateIndexRequest, parseCreateIndexRequest(a, "text", config));
    }
}

test "external lake public compatibility normalization preserves exact schema literals and private admission" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            var request = try parseCreateTableRequest(a,
                \\{"indexes":{"text":{"type":"full_text","field":"body","store_source":null}},"schema":{"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"amount":{"type":"number","default":9007199254740993.1}}}}}}}
            );
            defer request.deinit(a);
            try std.testing.expect(std.mem.indexOf(u8, request.schema_json.?, "9007199254740993.1") != null);
            try std.testing.expect(std.mem.indexOf(u8, request.indexes_json.?, "store_source") == null);
        }
    };
    try Check.run(std.testing.allocator);
    // Remapping may avoid allocations depending on the backing heap's layout.
    var stable = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Check.run, .{});
    try std.testing.expectError(error.InvalidCreateTableRequest, parseCreateTableRequest(std.testing.allocator,
        \\{"indexes":{"text":{"type":"full_text","store_source":true,"_index_incarnation":7}}}
    ));
}

test "grouped enrichment public normalization retains typed source and finite prior policy" {
    const a = std.testing.allocator;
    const group = try parseArtifactEnrichmentRequest(a, "turns",
        \\{"kind":"group","source":{"group_by":"thread","order_by":"ordinal","segment_by":"turn","field":"text","filter":{"term":{"speaker":["user","assistant"]}},"max_bytes":32768}}
    );
    defer a.free(group);
    const consumer = try parseArtifactEnrichmentRequest(a, "claims",
        \\{"kind":"asset","source_artifact_name":"turns","prior_context":{"artifact":"claims","render":"{{id}}","horizon_segments":8},"producer":{"type":"generator","config":{}}}
    );
    defer a.free(consumer);
    try std.testing.expect(std.mem.indexOf(u8, group, "group_by") != null);
    try std.testing.expect(std.mem.indexOf(u8, consumer, "prior_context") != null);
    try std.testing.expectError(error.InvalidArtifactEnrichmentRequest, parseArtifactEnrichmentRequest(a, "turns",
        \\{"kind":"group","source":{"group_by":"thread","order_by":"ordinal","field":"text","max_bytez":1}}
    ));
}

test "resolver adjudication public policy omits disabled guards before metadata forwarding" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const request =
        \\{"type":"graph","resolvers":[{"name":"concepts","table":"entities","source_artifact":"kg","resolution_artifact":"resolved","key_template":"{{_entity.text}}","scorer":{"comparisons":[]},"adjudicate":{"decider":{"decision_method":"cascade","cascade":{"stages":[{"name":"fast","decider":{"model":"fast"}},{"name":"strong","decider":{"model":"strong"},"when":{"probability_between":[0.3,0.9]}}]}},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9}}}]}
    ;
    const value = try std.json.parseFromSliceLeaky(std.json.Value, scratch, request, .{});
    const baseline = try normalizeIndexConfigJson(a, value.object, "g", .{ .include_name = true, .default_type = true });
    defer a.free(baseline);
    const disabled_json = try std.mem.replaceOwned(u8, scratch, request, "\"when\":", "\"require_agreement\":false,\"when\":");
    const disabled = try std.json.parseFromSliceLeaky(std.json.Value, scratch, disabled_json, .{});
    const normalized = try normalizeIndexConfigJson(a, disabled.object, "g", .{ .include_name = true, .default_type = true });
    defer a.free(normalized);
    try std.testing.expectEqualStrings(baseline, normalized);
    const producer =
        \\{"type":"decision","config":{"version":"v1","decider":{"decision_method":"cascade","cascade":{"stages":[{"name":"fast","decider":{"model":"fast"}},{"name":"strong","decider":{"model":"strong"},"require_agreement":false,"when":{"probability_between":[0.3,0.9]}}]}},"questions":[]}}
    ;
    const envelope = try std.fmt.allocPrint(scratch, "{{\"kind\":\"asset\",\"field\":\"text\",\"producer\":{s}}}", .{producer});
    const artifact = try parseArtifactEnrichmentRequest(a, "c", envelope);
    defer a.free(artifact);
    try std.testing.expect(std.mem.indexOf(u8, artifact, "require_agreement") == null);
    // The graph shorthand embeds the producer as an object; legacy enrichment
    // forwarding embeds it as a JSON string. Both must preserve epoch 30.
    for ([_]std.json.Value{
        try std.json.parseFromSliceLeaky(std.json.Value, scratch, producer, .{}),
        .{ .string = producer },
    }) |wire| {
        var output: std.ArrayListUnmanaged(u8) = .empty;
        defer output.deinit(a);
        try appendCanonicalPublicValue(a, &output, wire, "producer_json");
        try std.testing.expect(std.mem.indexOf(u8, output.items, "require_agreement") == null);
    }
}

test "PDF embedding input public contract round trips and validates modes" {
    const a = std.testing.allocator;
    const config = "{\"type\":\"embeddings\",\"dimension\":3,\"embedder\":{\"provider\":\"ollama\",\"model\":\"fixture\"},\"sources\":[{\"artifact\":\"pages\"}],\"enrichments\":[{\"name\":\"pages\",\"kind\":\"embedding\",\"template\":\"{{{content.resource.uri}}}\",\"embedding_input\":\"pdf_page_images\",\"expected_dims\":3}]}";
    const normalized = try parseCreateIndexRequest(a, "pdf_vectors", config);
    defer a.free(normalized);
    const created = try indexes_api.encodeCreatedIndexConfig(a, "pdf_vectors", normalized);
    defer a.free(created);
    try std.testing.expect(std.mem.indexOf(u8, created, "\"embedding_input\":\"pdf_page_images\"") != null);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), config, .{});
    const enrichment = &value.object.getPtr("enrichments").?.array.items[0];
    try enrichment.object.put(arena.allocator(), "embedding_input", .{ .string = "typo" });
    try std.testing.expectError(error.InvalidCreateIndexRequest, normalizeIndexConfigJson(a, value.object, "pdf_vectors", .{ .include_name = true, .default_type = true }));
    try enrichment.object.put(arena.allocator(), "embedding_input", .{ .string = "pdf_page_images" });
    try enrichment.object.put(arena.allocator(), "kind", .{ .string = "asset" });
    try std.testing.expectError(error.InvalidCreateIndexRequest, normalizeIndexConfigJson(a, value.object, "pdf_vectors", .{ .include_name = true, .default_type = true }));
}

test "PDF embedding input public contract rejects conflicting producer modes and text chunking" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources").api_local_indexes;
    const types = @import("antfly_local_sources").storage_db_types;
    const text = types.EnrichmentConfig{ .name = "pages", .kind = .embedding, .field = "pdf_uri", .expected_dims = 3 };
    var pdf = text;
    pdf.embedding_input = .pdf_page_images;
    try std.testing.expect(!try local.artifactEnrichmentConfigsEqual(a, text, pdf));
    try std.testing.expect(try local.artifactEnrichmentConfigsEqual(a, pdf, pdf));
    try std.testing.expectError(error.ConflictingEnrichmentConfig, local.validateArtifactEnrichmentConfigDefinitions(a, &.{ text, pdf }));
    try local.validateArtifactEnrichmentConfigDefinitions(a, &.{ pdf, pdf });
    pdf.field = "";
    pdf.template = "{{{content.resource.uri}}}";
    try local.validateArtifactEnrichmentConfigDefinitions(a, &.{pdf});
    pdf.chunk_size = 128;
    try std.testing.expectError(error.InvalidEnrichmentConfig, local.validateArtifactEnrichmentConfigDefinitions(a, &.{pdf}));
    pdf.chunk_size = 0;
    pdf.chunker_json = "{}";
    try std.testing.expectError(error.InvalidEnrichmentConfig, local.validateArtifactEnrichmentConfigDefinitions(a, &.{pdf}));
    pdf.chunker_json = "";
    pdf.kind = .asset;
    try std.testing.expectError(error.InvalidEnrichmentConfig, local.validateArtifactEnrichmentConfigDefinitions(a, &.{pdf}));
}

test "PDF embedding input public contract rejects upstream producers before publication" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources").api_local_indexes;
    const types = @import("antfly_local_sources").storage_db_types;
    const links = types.EnrichmentConfig{ .name = "links", .kind = .chunk, .field = "body", .chunk_size = 512 };
    var pages = types.EnrichmentConfig{ .name = "pages", .kind = .embedding, .field = "text", .source_artifact_name = "links", .embedding_input = .pdf_page_images, .expected_dims = 3 };
    for ([_][]const u8{ "links", "turns", "missing" }) |upstream| {
        pages.source_artifact_name = upstream;
        try std.testing.expectError(error.InvalidEnrichmentConfig, local.validateArtifactEnrichmentConfigs(a, &.{ links, pages }));
    }
    pages.source_artifact_name = "links";
    pages.embedding_input = .text;
    try local.validateArtifactEnrichmentConfigs(a, &.{ links, pages });
    const request = "{\"type\":\"embeddings\",\"dimension\":3,\"embedder\":{\"provider\":\"ollama\",\"model\":\"fixture\"},\"sources\":[{\"artifact\":\"pages\"}],\"enrichments\":[{\"name\":\"links\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":512},{\"name\":\"pages\",\"kind\":\"embedding\",\"field\":\"text\",\"source_artifact_name\":\"links\",\"embedding_input\":\"pdf_page_images\",\"expected_dims\":3}]}";
    try std.testing.expectError(error.InvalidCreateIndexRequest, parseCreateIndexRequest(a, "pdf_vectors", request));
}

test "PDF embedding input public contract rejects sparse consumers" {
    const a = std.testing.allocator;
    const pdf = "{\"vectors\":{\"type\":\"embeddings\",\"sparse\":true,\"sources\":[{\"artifact\":\"pages\"}],\"enrichments\":[{\"name\":\"pages\",\"kind\":\"embedding\",\"field\":\"uri\",\"embedding_input\":\"pdf_page_images\"}]}}";
    try std.testing.expectError(error.InvalidEnrichmentConfig, indexes_api.validateArtifactEnrichmentsForTableIndexesJson(a, pdf));
    const text = try std.mem.replaceOwned(u8, a, pdf, "pdf_page_images", "text");
    defer a.free(text);
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(a, text);
}

test "create table rejects replication sources for an external binding with default storage" {
    const a = std.testing.allocator;
    const schema = "{\"schema\":{\"storage_mode\":\"relational\",\"base_source\":{\"kind\":\"external\",\"format\":\"parquet\",\"uri\":\"s3://lake/events\",\"table_id\":\"events\",\"write_policy\":\"read_only\"}}";
    const sources = ",\"replication_sources\":[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"events\"}]}";
    try std.testing.expectError(error.ExternalTableReplicationSourcesUnsupported, parseCreateTableRequest(a, schema ++ sources));
    var external = try parseCreateTableRequest(a, schema ++ ",\"replication_sources\":[]}");
    defer external.deinit(a);
    var native = try parseCreateTableRequest(a, "{" ++ sources[1..]);
    defer native.deinit(a);
}

test "artifact replacement preserves the dense and sparse index owner on public readmission" {
    const a = std.testing.allocator;
    const route = (try @import("antfly_local_sources").common_config.provider_transport_route.configured()) orelse return error.SkipZigTest;
    if (!std.mem.eql(u8, route.transport, "https://new.review.test/ai/v1")) return error.SkipZigTest;
    const model = "embed@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for ([_]bool{ false, true }) |sparse| {
        const proposal = try std.json.Stringify.valueAlloc(a, .{ .type = "embeddings", .field = "body", .sparse = sparse, .embedder = .{ .provider = "antfly", .model = model } }, .{});
        defer a.free(proposal);
        const request = try parseCreateIndexRequest(a, "vectors", proposal);
        defer a.free(request);
        var installed = try std.json.parseFromSlice(std.json.Value, a, proposal, .{});
        defer installed.deinit();
        const arena = installed.arena.allocator();
        try installed.value.object.getPtr("embedder").?.object.put(arena, "url", .{ .string = route.logical });
        if (!sparse) try installed.value.object.put(arena, "dimension", .{ .integer = 3 });
        const identity = try @import("antfly_local_sources").inference_managed_embedder.embeddingSemanticProducerJsonAlloc(arena, installed.value);
        try installed.value.object.put(arena, "semantic_producer", .{ .string = identity });
        try installed.value.object.put(arena, "_index_incarnation", .{ .integer = 981 });
        const catalog = try std.json.Stringify.valueAlloc(a, .{ .vectors = installed.value }, .{});
        defer a.free(catalog);
        const normalized = try table_index_config.normalizeManagedEmbeddingIndexDimensionForCatalogJsonWithOptions(a, "vectors", request, catalog, .{ .inference_api_url = route.transport });
        defer a.free(normalized);
        const original = try std.json.Stringify.valueAlloc(a, installed.value, .{});
        defer a.free(original);
        try std.testing.expectEqualStrings(original, normalized);
    }
}

test "new typed OCR producers persist the model input resolution default" {
    const a = std.testing.allocator;
    const encoded = try parseArtifactEnrichmentRequest(a, "pages",
        \\{"kind":"asset","field":"url","producer":{"type":"document_extraction","config":{"ocr":{"reader":{"provider":"antfly","model":"reader"}}}}}
    );
    defer a.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, encoded, .{});
    defer parsed.deinit();
    const producer = parsed.value.object.get("producer_json").?.string;
    try std.testing.expect(std.mem.indexOf(u8, producer, "model_input") != null);
}

test "enrichment shorthand captioning joins only matching page identities" {
    try @import("antfly_local_sources").api_table_read_source.testVisualHierarchy();
}
