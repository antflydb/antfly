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

//! Stage a complete selection of standalone Lite tables under caller-owned definitions.
//! The input is only opened through storage/catalog readers. Its server state,
//! producer definitions, identities and jobs never become destination authority.
const std = @import("std");
const builtin = @import("builtin");
const local = @import("antfly_local_sources");
const staging = local.storage_lite_restore_staging;
const portable = local.storage_portable_backup;
const codec = local.storage_backup_codec;
const Scratch = codec.ArchiveScratch;
const backend_mod = local.storage_lite_backend;
const connection = local.storage_lite_connection;
const metadata = @import("../metadata/storage/apply_store.zig");
const Value = std.json.Value;
const Allocator = std.mem.Allocator;

pub const Options = struct {
    max_input_bytes: u64 = 512 * 1024 * 1024,
    max_expanded_bytes: u64 = 1024 * 1024 * 1024,
    max_document_bytes: usize = 16 * 1024 * 1024,
    max_documents: u64 = 250000,
    selection_is_literal: bool = false,
};

const Definition = struct {
    schema: Value,
    indexes: Value,
};

// An empty selection synchronizes every table in the source. A named definition
// map supplies a separate trusted schema/index policy for each table; the
// original single-table definition is still accepted for one selected table.
pub fn syncJsonAlloc(a: Allocator, input: []const u8, output: []const u8, selection: []const u8, definition_json: []const u8, options: Options) ![]u8 {
    if (input.len == 0 or !backend_mod.isAflitePath(output) or selection.len > 64 * 1024 or definition_json.len > 1024 * 1024 or options.max_input_bytes == 0 or options.max_expanded_bytes == 0)
        return error.InvalidArguments;
    var definitions = try std.json.parseFromSlice(Value, a, definition_json, .{});
    defer definitions.deinit();
    if (definitions.value != .object) return error.InvalidBackupRequest;
    const named = definitions.value.object.get("tables");
    if (named != null and (definitions.value.object.count() != 1 or named.? != .object or named.?.object.count() == 0 or named.?.object.count() > 256)) return error.InvalidBackupRequest;
    var names: std.ArrayList([]const u8) = .empty;
    defer names.deinit(a);
    if (options.selection_is_literal) {
        if (selection.len == 0 or selection.len > 256) return error.InvalidArguments;
        try names.append(a, selection);
    } else if (selection.len != 0) {
        var it = std.mem.splitScalar(u8, selection, ',');
        while (it.next()) |part| {
            const name = std.mem.trim(u8, part, " \t");
            if (name.len == 0 or name.len > 256 or names.items.len == 256) return error.InvalidArguments;
            for (names.items) |prior| if (std.mem.eql(u8, prior, name)) return error.InvalidArguments;
            try names.append(a, name);
        }
    }
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try requireAbsentOutput(io, output);
    var source = try std.Io.Dir.cwd().openFile(io, input, .{});
    defer source.close(io);
    if (!try source.tryLock(io, .shared)) return error.WriterLocked;
    defer source.unlock(io);
    const initial = try source.stat(io);
    if (initial.kind != .file or initial.size == 0 or initial.size > options.max_input_bytes) return error.BackupInputLimitExceeded;
    const source_digest = try fileDigest(io, source, initial.size);
    const physical = try backend_mod.checkFile(a, input);
    if (!physical.valid or physical.tail_bytes != 0 or physical.file_size != initial.size) return error.InvalidBackupRequest;

    var backend = try backend_mod.Handle.open(a, input, .{ .read_only = true });
    defer backend.deinit();
    if (!try backend.isStandaloneArtifact() and !backend.hasStandaloneRootAdoption()) return error.UnsupportedLiteInspectionLayout;
    var catalog = try metadata.RaftApplyStore.init(a, .{ .root_dir = "", .read_only = true, .borrowed_store = try backend.runtimeStoreForNamespace("system/metadata") });
    defer catalog.deinit();
    if (try catalog.standaloneRevision() == 0) return error.UnsupportedLiteInspectionLayout;
    const projection = try catalog.captureInspectionCatalog(a, local.common_group_ids.main_metadata_group_id, 4096, 16 * 1024 * 1024, .none);
    defer catalog.freeTables(a, projection.tables);
    defer catalog.freeRanges(a, projection.ranges);
    // Read each primary binding once. Do not consult/rebuild a potentially old
    // derived name index in the source. The map owns names until staging ends.
    var logical_tables: std.StringHashMap(usize) = .init(a);
    defer {
        var keys = logical_tables.keyIterator();
        while (keys.next()) |key| a.free(key.*);
        logical_tables.deinit();
    }
    const select_all = names.items.len == 0;
    if (select_all and (projection.tables.len == 0 or projection.tables.len > 256)) return error.UnsupportedLiteInspectionLayout;
    {
        var txn = try catalog.store.beginReadTxn();
        defer txn.abort();
        for (projection.tables, 0..) |table, index| {
            var binding = try @import("../system_catalog/storage.zig").getByIdLimited(a, &txn, local.common_group_ids.main_metadata_group_id, .table, table.table_id, 1024 * 1024);
            defer if (binding) |*value| value.deinit();
            const name = if (binding) |value| bound: {
                if (!std.mem.eql(u8, value.value.storage_name, table.name)) return error.InvalidCatalogRecord;
                if (value.value.parent_id != local.system_catalog_domain.default_namespace_id) {
                    if (select_all) return error.UnsupportedLiteInspectionLayout;
                    continue;
                }
                if (value.value.native_service != null) return error.UnsupportedLiteInspectionLayout;
                break :bound value.value.name;
            } else table.name;
            const owned = try insertLogicalTable(a, &logical_tables, name, index);
            if (select_all) try names.append(a, owned);
        }
    }
    if (named == null and names.items.len != 1) return error.InvalidBackupRequest;
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const scratch_name = try std.fmt.allocPrint(a, ".antfly.sync-{s}", .{std.fmt.bytesToHex(nonce, .lower)});
    defer a.free(scratch_name);
    const scratch = try std.fs.path.join(a, &.{ std.fs.path.dirname(output) orelse ".", scratch_name });
    defer a.free(scratch);
    try std.Io.Dir.cwd().createDir(io, scratch, .fromMode(0o700));
    defer std.Io.Dir.cwd().deleteTree(io, scratch) catch {};
    const temporary = try std.fs.path.join(a, &.{ scratch, "generation.aflite" });
    defer a.free(temporary);
    var documents: u64 = 0;
    var vectors: u64 = 0;
    var remaining_expanded = options.max_expanded_bytes;
    for (names.items, 0..) |table_name, table_index| {
        const definition_value = if (named) |map| map.object.get(table_name) orelse return error.InvalidBackupRequest else definitions.value;
        if (definition_value != .object or definition_value.object.count() != 2) return error.InvalidBackupRequest;
        const definition: Definition = .{
            .schema = definition_value.object.get("schema") orelse return error.InvalidBackupRequest,
            .indexes = definition_value.object.get("indexes") orelse return error.InvalidBackupRequest,
        };
        try validateDefinition(definition);
        const schema_json = try std.json.Stringify.valueAlloc(a, definition.schema, .{});
        defer a.free(schema_json);
        const indexes_json = try std.json.Stringify.valueAlloc(a, definition.indexes, .{});
        defer a.free(indexes_json);
        const output_indexes_json = try local.api_coverage_policy.withMissingIncarnationsAlloc(a, indexes_json);
        defer a.free(output_indexes_json);
        var output_indexes = try std.json.parseFromSlice(Value, a, output_indexes_json, .{});
        defer output_indexes.deinit();
        var table_options = options;
        table_options.max_documents -= documents;
        table_options.max_expanded_bytes = remaining_expanded;
        const table = projection.tables[logical_tables.get(table_name) orelse return error.TableNotFound];
        try table.storage.requireServerPrimaryAvailable();
        if (table.storage.engine != .local or table.storage_migration != null or table.lake_index_catalog_json.len != 0) return error.UnsupportedLiteInspectionLayout;
        if (!try jsonEqual(a, table.schema_json, schema_json) or !try emptyArray(a, table.replication_sources_json)) return error.InvalidBackupRequest;
        try requireIndexes(a, table.indexes_json, definition.indexes);
        if (table.read_schema_json.len != 0) return error.UnsupportedBackupMigrationState;
        var selected_range: ?@TypeOf(projection.ranges[0]) = null;
        for (projection.ranges) |range| if (range.table_id == table.table_id) {
            if (selected_range != null or range.start_key.len != 0) return error.UnsupportedLiteInspectionLayout;
            if (range.end_key) |end| if (end.len != 0) return error.UnsupportedLiteInspectionLayout;
            selected_range = range;
        };
        const range = selected_range orelse return error.UnsupportedLiteInspectionLayout;
        const namespace = try std.fmt.allocPrint(a, "group-{d}/table-db", .{range.group_id});
        defer a.free(namespace);
        var store = try local.storage_docstore.DocStore.openRuntime(a, try backend.runtimeStoreForNamespace(namespace));
        defer store.close();
        const expected_identity: local.storage_db_doc_identity.Namespace = .{
            .table_id = table.table_id,
            .shard_id = if (range.doc_identity_shard_id != 0) range.doc_identity_shard_id else range.group_id,
            .range_id = if (range.doc_identity_range_id != 0) range.doc_identity_range_id else if (range.range_id != 0) range.range_id else range.group_id,
        };
        try verifySourceNamespace(&backend, namespace, &store, expected_identity);

        // The portable inspector seeks through the archive. Keep its bytes in
        // a separate authenticated stream from the spans replayed into Lite.
        var archive = try Scratch.create(a, io, scratch);
        defer archive.deinit();
        var buffer: [64 * 1024]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var writer = archive.writer(&buffer);
        var limited = staging.LimitedWriter.init(&writer.interface, Scratch.maxLogicalLength(remaining_expanded));
        portable.exportPortableToWriterWithOptions(a, &store, &limited.interface, .{
            .spool = .{ .io = io, .directory = scratch, .max_bytes = remaining_expanded },
        }) catch |err| {
            if (limited.exceeded) return error.BackupExpansionLimitExceeded;
            if (writer.failure) |failure| return failure;
            return err;
        };
        try writer.end();
        var expanded_bytes: u64 = 0;

        {
            var target = try openTableDestination(a, temporary, table_index == 0, table_index);
            defer target.close();
            try target.db.setSchemaJson(a, schema_json);
            // Only caller-owned indexes exist while copying data. Use normal
            // native mutations so artifact cardinality and publication counters
            // are maintained together with the document/vector records.
            var it = output_indexes.value.object.iterator();
            while (it.next()) |entry| {
                const public_json = try std.json.Stringify.valueAlloc(a, entry.value_ptr.*, .{});
                defer a.free(public_json);
                const config = try local.api_table_index_config.parseIndexConfig(a, entry.key_ptr.*, public_json);
                defer a.free(config.name);
                defer a.free(config.config_json);
                try target.db.addIndex(config);
            }
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var spool = try Scratch.create(a, io, scratch);
            defer spool.deinit();
            var copy: Copy = .{
                .a = a,
                .directory = arena.allocator(),
                .spool = &spool,
                .target = &target,
                .definition = definition,
                .options = table_options,
            };
            defer copy.decoder.deinit(a);
            // The exporter writes metadata first. Validate the file once and
            // stage the data in one replay, even when vectors precede their rows.
            var reader = codec.FileReader.initScratch(io, &archive);
            const inspection = try portable.inspectPortableReader(a, &reader, .{
                .max_input_bytes = remaining_expanded,
                .max_logical_bytes = remaining_expanded,
                .max_metadata_bytes = 16 * 1024 * 1024,
                .max_document_bytes = options.max_document_bytes,
            }, &copy, Copy.visit);
            expanded_bytes = @max(inspection.size_bytes, inspection.logical_bytes);
            try copy.restoreDocuments();
            try target.db.runUntilIdle();
            try target.db.sync(true);
            try target.db.syncIndexes(true);
            documents += copy.documents;
            vectors += copy.vectors;
            // Assign the public name to the fresh standalone table. Its native
            // root identity was fixed before building any derived indexes.
            const identity = destinationIdentity(table_index);
            var target_catalog = try metadata.RaftApplyStore.init(a, .{ .root_dir = "", .borrowed_store = try target.backend.runtimeStoreForNamespace("system/metadata") });
            defer target_catalog.deinit();
            try target_catalog.updateStandaloneCatalog(local.common_group_ids.main_metadata_group_id, try target_catalog.standaloneRevision(), .{
                .replace = table_index == 0,
                .auxiliary_json = "{}",
                .tables = &.{.{ .table_id = identity.table_id, .name = table_name, .schema_json = schema_json, .indexes_json = output_indexes_json, .desired_replica_count = 1 }},
                .ranges = &.{.{ .table_id = identity.table_id, .group_id = identity.shard_id, .range_id = identity.range_id, .doc_identity_shard_id = identity.shard_id, .doc_identity_range_id = identity.range_id, .start_key = "" }},
            });
            try target.backend.markStandaloneArtifact();
        }
        remaining_expanded -= expanded_bytes;
    }
    // Do not publish an output if the source name or bytes changed while the
    // read-only catalog and portable readers were using it.
    var final_source = try std.Io.Dir.cwd().openFile(io, input, .{});
    defer final_source.close(io);
    if (!local.api_local_backups.localArtifactStatsEqual(initial, try final_source.stat(io)) or !std.mem.eql(u8, &source_digest, &try fileDigest(io, final_source, initial.size))) return error.SourceFileChanged;
    const result = result: {
        const file = try std.Io.Dir.cwd().openFile(io, temporary, .{});
        defer file.close(io);
        const stat = try file.stat(io);
        if (stat.size > options.max_expanded_bytes) return error.BackupExpansionLimitExceeded;
        try file.sync(io);
        break :result .{ .size = stat.size, .digest = try fileDigest(io, file, stat.size) };
    };
    const json = try std.json.Stringify.valueAlloc(a, .{
        .report_version = 1,
        .operation = "sync",
        .mode = "replace",
        .source = .{ .sha256 = &source_digest, .size_bytes = initial.size, .tables = projection.tables.len },
        .output = .{ .sha256 = &result.digest, .size_bytes = result.size, .table = if (names.items.len == 1) names.items[0] else null, .tables = names.items },
        .inventory = .{ .documents = documents, .artifact_records = vectors, .shards = names.items.len },
    }, .{});
    errdefer a.free(json);
    try publishOutput(io, temporary, output, staging.confirmPublishedFileDurability);
    return json;
}

fn verifySourceNamespace(backend: *backend_mod.Handle, namespace: []const u8, store: *local.storage_docstore.DocStore, expected: local.storage_db_doc_identity.Namespace) !void {
    var read = try store.beginReadTxn();
    defer read.abort();
    if (try local.storage_db_doc_identity.loadNamespaceTxn(&read)) |actual| {
        if (!actual.eql(expected)) return error.IdentityNamespaceMismatch;
        return;
    }
    // Lite persists document identity lazily on the first write. An empty
    // namespace still needs a durable physical root for the catalog's group.
    const root = if (backend.root_namespace_alias) |alias|
        (if (std.mem.eql(u8, alias, namespace)) "root" else namespace)
    else
        namespace;
    if (try backend.existingRootIncarnation(root) == null or
        try read.hasPrefix(&.{local.storage_internal_keys.user_namespace}) or
        try read.hasPrefix(&.{local.storage_internal_keys.identity_namespace}))
        return error.IdentityNamespaceMismatch;
}

// A dangling symlink also occupies --out. The final rename arbitrates publication.
fn requireAbsentOutput(io: std.Io, output: []const u8) !void {
    _ = std.Io.Dir.cwd().statFile(io, output, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    return error.PathAlreadyExists;
}

fn publishOutput(io: std.Io, temporary: []const u8, output: []const u8, comptime confirmDurability: anytype) !void {
    // Zig uses a link/unlink fallback on other hosts. Require a single rename.
    switch (builtin.os.tag) {
        .linux, .macos, .windows => try std.Io.Dir.renamePreserve(.cwd(), temporary, .cwd(), output, io),
        else => return error.OperationUnsupported,
    }
    confirmDurability(io, output) catch return error.DurabilityOutcomeUnknown;
    const source_parent = std.fs.path.dirname(temporary) orelse ".";
    const destination_parent = std.fs.path.dirname(output) orelse ".";
    if (!std.mem.eql(u8, source_parent, destination_parent))
        confirmDurability(io, temporary) catch return error.DurabilityOutcomeUnknown;
}

fn insertLogicalTable(a: Allocator, tables: *std.StringHashMap(usize), name: []const u8, index: usize) ![]const u8 {
    const entry = try tables.getOrPut(name);
    if (entry.found_existing) return error.UnsupportedLiteInspectionLayout;
    errdefer _ = tables.remove(name);
    entry.key_ptr.* = try a.dupe(u8, name);
    entry.value_ptr.* = index;
    return entry.key_ptr.*;
}

fn destinationIdentity(index: usize) @TypeOf(connection.embeddedRootIdentity()) {
    var identity = connection.embeddedRootIdentity();
    identity.table_id += index;
    identity.shard_id += index;
    identity.range_id += index;
    return identity;
}

fn openDestination(a: Allocator, path: []const u8, create: bool) !connection.Connection {
    return openTableDestination(a, path, create, 0);
}

fn openTableDestination(a: Allocator, path: []const u8, create: bool, index: usize) !connection.Connection {
    var backend = if (create)
        try backend_mod.Handle.create(a, path, true)
    else
        try backend_mod.Handle.open(a, path, .{});
    errdefer backend.deinit();
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const identity = destinationIdentity(index);
    const namespace = try std.fmt.allocPrint(a, "group-{d}/table-db", .{identity.shard_id});
    defer a.free(namespace);
    var options: db_mod.OpenOptions = .{
        .open_mode = .writer,
        .identity_namespace = identity,
        .online_source_authority = .native,
    };
    // Construct directly in the standalone namespace. Adopting an embedded
    // root after index construction changes its durable root incarnation and
    // invalidates the vector publication proof on the first server open.
    try backend.configureDbOpenOptionsForNamespace(&options, namespace);
    var db = try db_mod.DB.open(a, namespace, options);
    errdefer db.close();
    return .{ .backend = backend, .db = db, .open_mode = options.open_mode };
}

fn validateDefinition(definition: Definition) !void {
    if (definition.schema != .object or definition.indexes != .object or definition.indexes.object.count() == 0 or definition.indexes.object.count() > 64) return error.InvalidBackupRequest;
    var it = definition.indexes.object.iterator();
    while (it.next()) |entry| {
        const index = entry.value_ptr.*;
        if (index != .object or entry.key_ptr.len == 0 or entry.key_ptr.len > 256) return error.InvalidBackupRequest;
        const name = index.object.get("name") orelse return error.InvalidBackupRequest;
        const kind = index.object.get("type") orelse return error.InvalidBackupRequest;
        if (name != .string or !std.mem.eql(u8, name.string, entry.key_ptr.*) or kind != .string) return error.InvalidBackupRequest;
        if (std.mem.eql(u8, kind.string, "full_text")) {
            if (index.object.count() != 2) return error.InvalidBackupRequest;
        } else if (std.mem.eql(u8, kind.string, "embeddings")) {
            if (index.object.count() != 5) return error.InvalidBackupRequest;
            const external = index.object.get("external") orelse return error.InvalidBackupRequest;
            const dims = index.object.get("dimension") orelse return error.InvalidBackupRequest;
            const metric = index.object.get("distance_metric") orelse return error.InvalidBackupRequest;
            if (external != .bool or !external.bool or dims != .integer or dims.integer <= 0 or dims.integer > 65535 or metric != .string or
                (!std.mem.eql(u8, metric.string, "cosine") and !std.mem.eql(u8, metric.string, "l2_squared") and !std.mem.eql(u8, metric.string, "inner_product"))) return error.InvalidBackupRequest;
        } else return error.InvalidBackupRequest;
    }
    const default_index = definition.indexes.object.get("full_text_index_v0") orelse return error.InvalidBackupRequest;
    if (!std.mem.eql(u8, default_index.object.get("type").?.string, "full_text")) return error.InvalidBackupRequest;
}

const Copy = struct {
    const Span = struct {
        offset: usize,
        len: usize,

        fn read(self: Span, comptime T: type, a: Allocator, spool: *Scratch) ![]T {
            const values = try a.alloc(T, @divExact(self.len, @sizeOf(T)));
            errdefer a.free(values);
            try spool.read(self.offset, std.mem.sliceAsBytes(values));
            return values;
        }
    };

    const max_batch_documents = 64;
    const max_batch_bytes = 16 * 1024 * 1024;
    // Bound the temporary JSON value tree independently of the encoded size.
    const max_vector_components_per_document = 256 * 1024;

    const Vector = struct {
        name: []const u8,
        values: Span,
        next: ?*Vector,
    };

    const VectorGroup = struct {
        first: ?*Vector = null,
        components: usize = 0,
    };

    a: Allocator,
    directory: Allocator,
    spool: *Scratch,
    target: *connection.Connection,
    definition: Definition,
    options: Options,
    decoder: portable.InspectionDocumentDecoder = .{},
    document_blocks: std.ArrayList(Span) = .empty,
    pending_vectors: std.StringHashMapUnmanaged(VectorGroup) = .empty,
    documents: u64 = 0,
    vectors: u64 = 0,
    version_floor: u64 = 0,

    fn stage(self: *Copy, bytes: []const u8) !Span {
        const offset = self.spool.length;
        const end = std.math.add(usize, offset, bytes.len) catch return error.BackupExpansionLimitExceeded;
        if (end > Scratch.maxLogicalLength(self.options.max_expanded_bytes)) return error.BackupExpansionLimitExceeded;
        try self.spool.append(bytes);
        return .{ .offset = offset, .len = bytes.len };
    }

    fn visit(self: *Copy, kind: codec.BlockType, payload: []const u8) !void {
        switch (kind) {
            .metadata_batch => {
                try self.decoder.metadataLimited(self.a, payload, 16 * 1024 * 1024);
                var reader = try codec.KeyValueBatchReader.init(payload);
                while (try reader.next()) |entry| {
                    if (std.mem.eql(u8, entry.key, local.storage_ttl.document_version_watermark_key)) {
                        if (entry.value.len != 8) return error.InvalidBackupRequest;
                        self.version_floor = std.mem.readInt(u64, entry.value[0..8], .little);
                    }
                    if (std.mem.endsWith(u8, entry.key, ":enrichments") or std.mem.endsWith(u8, entry.key, ":resolvers")) {
                        if (!try emptyArray(self.a, entry.value)) return error.InvalidBackupRequest;
                    }
                }
            },
            .document_batch => {
                const span = try self.stage(payload);
                try self.document_blocks.append(self.directory, span);
            },
            .embedding_batch => {
                var reader = try codec.VectorBatchReader.init(.embedding_batch, payload);
                if (reader.remaining == 0) return;
                const vector = try self.a.alloc(f32, reader.dimension.?);
                defer self.a.free(vector);
                while (try reader.next()) |entry| {
                    entry.copyValues(vector);
                    try self.stageVector(reader.index_name, entry.doc_key, vector);
                }
            },
            .artifact_batch => {
                var reader = try codec.KeyValueBatchReader.init(payload);
                while (try reader.next()) |entry| {
                    var ref = (try local.storage_db_artifact_ids.decodeArtifactPublicIdAlloc(self.a, entry.key)) orelse return error.InvalidBackupRequest;
                    defer ref.deinit(self.a);
                    if (ref.kind != .embedding or ref.chunk_id != null or ref.window_index != null or ref.unit_id != null or ref.source != null or ref.revision != null or ref.derivation_revision != null) return error.InvalidBackupRequest;
                    const vector = try local.storage_db_enrichment_artifact_codec.decodeDenseEmbeddingAlloc(self.a, entry.value);
                    defer self.a.free(vector);
                    try self.stageVector(ref.name, ref.document_id, vector);
                }
            },
            // Framing and source identities are verified, never installed.
            .bundle_manifest, .cluster_manifest, .table_manifest, .shard_header, .shard_footer, .file_footer, .doc_identity_batch => {},
            else => return error.InvalidBackupRequest,
        }
    }

    fn stageVector(self: *Copy, name: []const u8, doc_key: []const u8, vector: []const f32) !void {
        const index = self.definition.indexes.object.getEntry(name) orelse return error.InvalidBackupRequest;
        const dims = index.value_ptr.object.get("dimension") orelse return error.InvalidBackupRequest;
        if (vector.len != dims.integer) return error.InvalidBackupRequest;
        for (vector) |v| if (!std.math.isFinite(v)) return error.InvalidBackupRequest;
        const group = try self.pending_vectors.getOrPut(self.directory, doc_key);
        if (!group.found_existing) {
            group.key_ptr.* = try self.directory.dupe(u8, doc_key);
            group.value_ptr.* = .{};
        }
        if (vector.len > max_vector_components_per_document - group.value_ptr.components)
            return error.SyncMutationLimitExceeded;
        const record = try self.directory.create(Vector);
        record.* = .{
            .name = index.key_ptr.*,
            .values = try self.stage(std.mem.sliceAsBytes(vector)),
            .next = group.value_ptr.first,
        };
        group.value_ptr.first = record;
        group.value_ptr.components += vector.len;
        self.vectors += 1;
    }

    fn restoreDocuments(self: *Copy) !void {
        var batch = RestoreBatch.init(self.a);
        defer batch.deinit();
        for (self.document_blocks.items) |span| {
            const payload = try span.read(u8, self.a, self.spool);
            defer self.a.free(payload);
            var entries = try codec.DocumentBatchReader.init(payload);
            while (try entries.next()) |entry| try self.restoreDocument(entry, &batch);
        }
        try self.flushBatch(&batch);
        if (self.pending_vectors.count() != 0) return error.InvalidBackupRequest;
        // A table with only deleted rows can still carry a version floor.
        if (self.version_floor != 0) {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, self.version_floor, .little);
            try self.target.db.core.store.put(local.storage_ttl.document_version_watermark_key, &bytes);
        }
    }

    const RestoreBatch = struct {
        arena: std.heap.ArenaAllocator,
        writes: [max_batch_documents]local.storage_db_types.BatchWrite = undefined,
        count: usize = 0,
        bytes: usize = 0,
        versions: std.StringHashMapUnmanaged(u64) = .empty,
        sources: std.StringHashMapUnmanaged(i128) = .empty,

        fn init(a: Allocator) RestoreBatch {
            return .{ .arena = std.heap.ArenaAllocator.init(a) };
        }

        fn deinit(self: *RestoreBatch) void {
            self.versions.deinit(self.arena.child_allocator);
            self.sources.deinit(self.arena.child_allocator);
            self.arena.deinit();
        }
    };

    fn flushBatch(self: *Copy, batch: *RestoreBatch) !void {
        if (batch.count == 0) return;
        try self.target.db.batchInternal(.{ .writes = batch.writes[0..batch.count], .sync_level = .write }, null, .{
            .restore_timestamps = &batch.versions,
            .restore_ttl_sources = &batch.sources,
            .restore_document_version_floor = self.version_floor,
            .preserve_logical_values = true,
        });
        self.version_floor = 0;
        batch.count = 0;
        batch.bytes = 0;
        batch.versions.clearRetainingCapacity();
        batch.sources.clearRetainingCapacity();
        _ = batch.arena.reset(.free_all);
    }

    fn restoreDocument(self: *Copy, entry: codec.DocumentEntry, batch: *RestoreBatch) !void {
        if (self.documents == self.options.max_documents or entry.value_flags & codec.doc_value_flag_relational_row != 0)
            return error.BackupInputLimitExceeded;
        var arena = std.heap.ArenaAllocator.init(self.a);
        defer arena.deinit();
        const a = arena.allocator();
        const json = try self.decoder.documentJsonLimitedAlloc(a, entry, self.options.max_document_bytes);
        var document = try std.json.parseFromSliceLeaky(Value, a, json, .{});
        // Reserved write directives are only added from validated vector records.
        if (document != .object or document.object.contains("_edges") or document.object.contains("_embeddings"))
            return error.InvalidBackupRequest;
        if (batch.versions.contains(entry.key)) return error.InvalidBackupRequest;
        const stored_key = try local.storage_internal_keys.documentKeyAlloc(a, entry.key);
        if (self.target.db.core.store.get(a, stored_key)) |_| {
            return error.InvalidBackupRequest;
        } else |err| switch (err) {
            error.NotFound => {},
            else => return err,
        }

        var value = json;
        if (self.pending_vectors.fetchRemove(entry.key)) |group| {
            var embeddings: Value = .{ .object = .empty };
            var next = group.value.first;
            while (next) |vector| : (next = vector.next) {
                if (embeddings.object.contains(vector.name)) return error.InvalidBackupRequest;
                const values = try vector.values.read(f32, a, self.spool);
                var array: Value = .{ .array = std.json.Array.init(a) };
                try array.array.ensureTotalCapacity(values.len);
                for (values) |v| array.array.appendAssumeCapacity(.{ .float = @floatCast(v) });
                try embeddings.object.put(a, vector.name, array);
            }
            try document.object.put(a, "_embeddings", embeddings);
            value = try std.json.Stringify.valueAlloc(a, document, .{});
        }
        const bytes = entry.key.len +| value.len;
        if (bytes > max_batch_bytes) return error.SyncMutationLimitExceeded;
        if (batch.count == max_batch_documents or bytes > max_batch_bytes - batch.bytes)
            try self.flushBatch(batch);
        const owned = batch.arena.allocator();
        const key = try owned.dupe(u8, entry.key);
        batch.writes[batch.count] = .{ .key = key, .value = try owned.dupe(u8, value) };
        try batch.versions.put(self.a, key, entry.timestamp_ns);
        if (entry.ttl_source_ns orelse (if (entry.timestamp_ns != 0) @as(?i128, entry.timestamp_ns) else null)) |source|
            try batch.sources.put(self.a, key, source);
        batch.count += 1;
        batch.bytes += bytes;
        self.documents += 1;
    }
};

fn emptyArray(a: Allocator, json: []const u8) !bool {
    if (json.len == 0) return true;
    var parsed = try std.json.parseFromSlice(Value, a, json, .{});
    defer parsed.deinit();
    return parsed.value == .array and parsed.value.array.items.len == 0;
}

fn jsonEqual(a: Allocator, left: []const u8, right: []const u8) !bool {
    var l = try std.json.parseFromSlice(Value, a, left, .{});
    defer l.deinit();
    var r = try std.json.parseFromSlice(Value, a, right, .{});
    defer r.deinit();
    return valueEqual(l.value, r.value);
}

fn valueEqual(left: Value, right: Value) bool {
    if (std.meta.activeTag(left) != std.meta.activeTag(right)) return false;
    return switch (left) {
        .null => true,
        .bool => |v| v == right.bool,
        .integer => |v| v == right.integer,
        .float => |v| v == right.float,
        .number_string => |v| std.mem.eql(u8, v, right.number_string),
        .string => |v| std.mem.eql(u8, v, right.string),
        .array => |v| blk: {
            if (v.items.len != right.array.items.len) break :blk false;
            for (v.items, right.array.items) |x, y| if (!valueEqual(x, y)) break :blk false;
            break :blk true;
        },
        .object => |v| blk: {
            if (v.count() != right.object.count()) break :blk false;
            var it = v.iterator();
            while (it.next()) |entry| if (!valueEqual(entry.value_ptr.*, right.object.get(entry.key_ptr.*) orelse break :blk false)) break :blk false;
            break :blk true;
        },
    };
}

fn requireIndexes(a: Allocator, json: []const u8, expected: Value) !void {
    var parsed = try std.json.parseFromSlice(Value, a, json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidBackupRequest;
    var it = parsed.value.object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object) return error.InvalidBackupRequest;
        _ = entry.value_ptr.object.orderedRemove("_index_incarnation");
        _ = entry.value_ptr.object.orderedRemove("_coverage_incarnation");
    }
    if (!valueEqual(parsed.value, expected)) return error.InvalidBackupRequest;
}

fn fileDigest(io: std.Io, file: std.Io.File, size: u64) ![64]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    var buffer: [64 * 1024]u8 = undefined;
    var offset: u64 = 0;
    while (offset < size) {
        const n: usize = @intCast(@min(buffer.len, size - offset));
        if (try file.readPositionalAll(io, buffer[0..n], offset) != n) return error.SourceFileChanged;
        h.update(buffer[0..n]);
        offset += n;
    }
    return std.fmt.bytesToHex(h.finalResult(), .lower);
}

const test_schema = "{\"version\":0,\"ttl_duration_ns\":4000000000000000000,\"ttl_field\":\"observed_at\",\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"additionalProperties\":true,\"properties\":{\"content\":{\"type\":\"string\",\"x-antfly-types\":[\"text\"]}}}}}}";
const test_indexes = "{\"full_text_index_v0\":{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"},\"vectors\":{\"name\":\"vectors\",\"type\":\"embeddings\",\"external\":true,\"dimension\":2,\"distance_metric\":\"cosine\"},\"vectors_alt\":{\"name\":\"vectors_alt\",\"type\":\"embeddings\",\"external\":true,\"dimension\":2,\"distance_metric\":\"cosine\"}}";
const test_definition = "{\"schema\":" ++ test_schema ++ ",\"indexes\":" ++ test_indexes ++ "}";

fn createTestSource(a: Allocator, path: []const u8, producer: bool) !void {
    return createTestSourceWithLayout(a, path, producer, .normal);
}

const TestLayout = enum { normal, missing_range, mismatched_identity, schema_migration, empty, multi_batch };

fn createTestSourceWithLayout(a: Allocator, path: []const u8, producer: bool, layout: TestLayout) !void {
    var source = try connection.Connection.create(a, path, true);
    defer source.close();
    try source.db.setSchemaJson(a, test_schema);
    for ([_][]const u8{ "vectors", "vectors_alt" }) |name| {
        const config = try local.api_table_index_config.parseIndexConfig(a, name, "{\"type\":\"embeddings\",\"external\":true,\"dimension\":2,\"distance_metric\":\"cosine\"}");
        defer a.free(config.name);
        defer a.free(config.config_json);
        try source.db.addIndex(config);
    }
    if (layout != .empty) {
        try source.db.batch(.{ .writes = &.{
            .{ .key = "one", .value = "{\"content\":\"first searchable record\",\"_embeddings\":{\"vectors\":[1,0],\"vectors_alt\":[0,1]}}" },
            .{ .key = "two", .value = "{\"content\":\"keyword only record\"}" },
        }, .sync_level = .write });
        try source.db.sync(true);
        const ttl_one = try local.storage_internal_keys.ttlKeyAlloc(a, "one");
        defer a.free(ttl_one);
        const ttl_two = try local.storage_internal_keys.ttlKeyAlloc(a, "two");
        defer a.free(ttl_two);
        const historical = try local.storage_ttl.encodeTimestampAlloc(a, 1234, -42);
        defer a.free(historical);
        try source.db.core.store.putBatch(&.{.{ .key = ttl_one, .value = historical }}, &.{ttl_two});
    }
    if (layout == .multi_batch) {
        var keys: [Copy.max_batch_documents + 1][16]u8 = undefined;
        var writes: [keys.len]local.storage_db_types.BatchWrite = undefined;
        for (&writes, &keys, 0..) |*write, *key, index| {
            write.* = .{
                .key = try std.fmt.bufPrint(key, "extra-{d:0>3}", .{index}),
                .value = "{\"content\":\"batch boundary\"}",
            };
        }
        try source.db.batch(.{ .writes = &writes, .sync_level = .write });
        try source.db.sync(true);
    }
    if (producer) try source.db.core.store.putBatch(&.{.{ .key = "\x00\x00__metadata__:enrichments", .value = "[{\"name\":\"hidden\",\"kind\":\"chunk\",\"source_field\":\"content\"}]" }}, &.{});
    const identity = connection.embeddedRootIdentity();
    const namespace = try std.fmt.allocPrint(a, "group-{d}/table-db", .{identity.shard_id});
    defer a.free(namespace);
    try source.backend.adoptEmbeddedRootAsNamespace(namespace);
    var catalog = try metadata.RaftApplyStore.init(a, .{ .root_dir = "", .borrowed_store = try source.backend.runtimeStoreForNamespace("system/metadata") });
    defer catalog.deinit();
    try catalog.updateStandaloneCatalog(local.common_group_ids.main_metadata_group_id, 0, .{
        .replace = true,
        .auxiliary_json = "{}",
        .import_catalog = .{ .revision = 1, .next_id = identity.table_id + 1, .resources = &.{.{ .kind = .table, .id = identity.table_id, .parent_id = local.system_catalog_domain.default_namespace_id, .name = "records", .storage_name = "physical-records" }} },
        .tables = &.{.{ .table_id = identity.table_id, .name = "physical-records", .schema_json = test_schema, .read_schema_json = if (layout == .schema_migration) test_schema else "", .indexes_json = test_indexes, .desired_replica_count = 1 }},
        .ranges = &.{.{ .table_id = identity.table_id, .group_id = if (layout == .missing_range) identity.shard_id + 1 else identity.shard_id, .range_id = identity.range_id, .doc_identity_shard_id = identity.shard_id, .doc_identity_range_id = if (layout == .mismatched_identity) identity.range_id + 1 else identity.range_id, .start_key = "" }},
    });
    // This deliberately is not a runnable restore-job record. A full server
    // startup must not be used to inspect or admit this source.
    for ([_][]const u8{ "system/api-restore-jobs", "system/auth-users", "system/auth-casbin" }) |name| {
        const state = try source.backend.runtimeStoreForNamespace(name);
        var write = try state.beginWrite();
        errdefer write.abort();
        try write.put("source-only-state", "must not become destination authority");
        try write.commit();
    }
    try source.backend.markStandaloneArtifact();
}

test "data sync preserves documents and partial external vectors without source jobs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const input = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(input);
    const output = try std.fs.path.join(a, &.{ root, "result.aflite" });
    defer a.free(output);
    try createTestSource(a, input, false);
    var source = try std.Io.Dir.cwd().openFile(io, input, .{});
    defer source.close(io);
    const before = try fileDigest(io, source, (try source.stat(io)).size);
    const report = try syncJsonAlloc(a, input, output, "records", test_definition, .{});
    defer a.free(report);
    var parsed = try std.json.parseFromSlice(Value, a, report, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("inventory").?.object.get("documents").?.integer);
    try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("inventory").?.object.get("artifact_records").?.integer);
    try std.testing.expectEqualStrings(&before, parsed.value.object.get("source").?.object.get("sha256").?.string);
    try std.testing.expectEqualStrings(&before, &try fileDigest(io, source, (try source.stat(io)).size));
    var result = try openDestination(a, output, false);
    defer result.close();
    try std.testing.expectEqual(@as(?u64, 1234), try local.storage_ttl.readTimestamp(result.db.core.store, a, "one"));
    try std.testing.expectEqual(@as(?i128, -42), try local.storage_ttl.readSourceTimestamp(result.db.core.store, a, "one"));
    try std.testing.expectEqual(@as(?u64, null), try local.storage_ttl.readTimestamp(result.db.core.store, a, "two"));
    const stats = try result.db.stats(a);
    defer local.storage_db_types.freeDBStats(a, stats);
    for (stats.indexes) |index| if (index.kind == .dense_vector) {
        try std.testing.expect(index.publication_target_ready);
        try std.testing.expectEqual(@as(u64, 1), index.publication_target_count);
        try std.testing.expectEqual(@as(u64, 1), index.doc_count);
        const manager = result.db.core.index_manager;
        if (manager.vectorBlockProjectionRequiredForDenseIndex(index.name))
            try std.testing.expect(manager.vectorBlockReadyForDenseIndex(index.name));
    };
    var one = (try result.db.lookup(a, "one", .{})) orelse return error.MissingDocument;
    defer one.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, one.json, "first searchable record") != null);
    const vector_key = try local.storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(a, "one", "vectors");
    defer a.free(vector_key);
    const actual = try result.db.core.store.get(a, vector_key);
    defer a.free(actual);
    const expected = try local.storage_db_enrichment_artifact_codec.encodeAuthoredDenseEmbeddingAlloc(a, &.{ 1, 0 });
    defer a.free(expected);
    try std.testing.expectEqualSlices(u8, expected, actual);
    for ([_]struct { request: []const u8, expected: []const u8 }{
        .{ .request = "{\"full_text_search\":{\"match\":\"keyword\",\"field\":\"content\"},\"indexes\":[\"full_text_index_v0\"],\"limit\":10}", .expected = "\"two\"" },
        .{ .request = "{\"embeddings\":{\"vectors\":[1,0]},\"indexes\":[\"vectors\"],\"limit\":1}", .expected = "\"one\"" },
        .{ .request = "{\"embeddings\":{\"vectors_alt\":[0,1]},\"indexes\":[\"vectors_alt\"],\"limit\":1}", .expected = "\"one\"" },
    }) |query| {
        var request = try local.api_query.parsePublicQueryRequest(a, null, "records", query.request);
        defer request.deinit(a);
        var hits = try result.db.search(a, request.req);
        defer hits.deinit();
        var response = try local.api_query.encodeQueryResponses(a, "records", request.req, .{}, hits);
        defer response.deinit(a);
        if (std.mem.indexOf(u8, response.json, query.expected) == null) std.debug.print("restore query expected {s}: {s}\n", .{ query.expected, response.json });
        try std.testing.expect(std.mem.indexOf(u8, response.json, query.expected) != null);
    }
    for ([_][]const u8{ "system/api-restore-jobs", "system/auth-users", "system/auth-casbin" }) |name| {
        const state = try result.backend.runtimeStoreForNamespace(name);
        var read = try state.beginRead();
        defer read.abort();
        try std.testing.expectError(error.NotFound, read.get("source-only-state"));
    }
}

test "data sync rejects hidden producers and never replaces an existing output" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const input = try std.fs.path.join(a, &.{ root, "producer.aflite" });
    defer a.free(input);
    const output = try std.fs.path.join(a, &.{ root, "previous.aflite" });
    defer a.free(output);
    try createTestSource(a, input, true);
    try std.testing.expectError(error.InvalidBackupRequest, syncJsonAlloc(a, input, output, "records", test_definition, .{}));
    try std.testing.expectError(error.BackupInputLimitExceeded, syncJsonAlloc(a, input, output, "records", test_definition, .{ .max_input_bytes = 1 }));
    var previous = try std.Io.Dir.cwd().createFile(io, output, .{ .read = true, .exclusive = true });
    defer previous.close(io);
    try previous.writePositionalAll(io, "previous generation", 0);
    try std.testing.expectError(error.PathAlreadyExists, syncJsonAlloc(a, input, output, "records", test_definition, .{}));
    var bytes: [19]u8 = undefined;
    try std.testing.expectEqual(@as(usize, bytes.len), try previous.readPositionalAll(io, &bytes, 0));
    try std.testing.expectEqualStrings("previous generation", &bytes);
}

test "data sync fails closed on limits corruption and existing outputs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const input = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(input);
    const output = try std.fs.path.join(a, &.{ root, "result.aflite" });
    defer a.free(output);
    try createTestSource(a, input, false);
    try std.testing.expectError(error.TableNotFound, syncJsonAlloc(a, input, output, "absent", test_definition, .{}));
    try std.testing.expectError(error.BackupExpansionLimitExceeded, syncJsonAlloc(a, input, output, "records", test_definition, .{ .max_expanded_bytes = 16 }));
    try std.testing.expectError(error.BackupInputLimitExceeded, syncJsonAlloc(a, input, output, "records", test_definition, .{ .max_documents = 1 }));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, output, .{}));
    {
        var previous = try std.Io.Dir.cwd().createFile(io, output, .{ .read = true, .exclusive = true });
        defer previous.close(io);
        try previous.writePositionalAll(io, "previous generation", 0);
        try std.testing.expectError(error.PathAlreadyExists, syncJsonAlloc(a, input, output, "records", test_definition, .{}));
        var bytes: [19]u8 = undefined;
        try std.testing.expectEqual(@as(usize, bytes.len), try previous.readPositionalAll(io, &bytes, 0));
        try std.testing.expectEqualStrings("previous generation", &bytes);
    }
    try std.Io.Dir.cwd().deleteFile(io, output);
    {
        var source = try std.Io.Dir.cwd().openFile(io, input, .{ .mode = .read_write });
        defer source.close(io);
        try source.writePositionalAll(io, "trailing garbage", (try source.stat(io)).size);
    }
    try std.testing.expectError(error.InvalidBackupRequest, syncJsonAlloc(a, input, output, "records", test_definition, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, output, .{}));
}

fn addSecondTestTable(a: Allocator, path: []const u8, table_name: []const u8) !void {
    var source = try openTableDestination(a, path, false, 1);
    defer source.close();
    try source.db.setSchemaJson(a, test_schema);
    for ([_][]const u8{ "vectors", "vectors_alt" }) |name| {
        const config = try local.api_table_index_config.parseIndexConfig(a, name, "{\"type\":\"embeddings\",\"external\":true,\"dimension\":2,\"distance_metric\":\"cosine\"}");
        defer a.free(config.name);
        defer a.free(config.config_json);
        try source.db.addIndex(config);
    }
    try source.db.batch(.{ .writes = &.{.{ .key = "one", .value = "{\"content\":\"independent second table\",\"_embeddings\":{\"vectors\":[0,1]}}" }}, .sync_level = .write });
    try source.db.runUntilIdle();
    try source.db.sync(true);
    try source.db.syncIndexes(true);
    const identity = destinationIdentity(1);
    var catalog = try metadata.RaftApplyStore.init(a, .{ .root_dir = "", .borrowed_store = try source.backend.runtimeStoreForNamespace("system/metadata") });
    defer catalog.deinit();
    try catalog.updateStandaloneCatalog(local.common_group_ids.main_metadata_group_id, try catalog.standaloneRevision(), .{
        .tables = &.{.{ .table_id = identity.table_id, .name = table_name, .schema_json = test_schema, .indexes_json = test_indexes, .desired_replica_count = 1 }},
        .ranges = &.{.{ .table_id = identity.table_id, .group_id = identity.shard_id, .range_id = identity.range_id, .doc_identity_shard_id = identity.shard_id, .doc_identity_range_id = identity.range_id, .start_key = "" }},
    });
}

test "data sync stages all or selected tables atomically with aggregate limits" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const input = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(input);
    try createTestSource(a, input, false);
    try addSecondTestTable(a, input, "other");
    const definitions = "{\"tables\":{\"records\":" ++ test_definition ++ ",\"other\":" ++ test_definition ++ "}}";
    for ([_][]const u8{ "", "records,other", "other" }, 0..) |selection, run| {
        const output = try std.fmt.allocPrint(a, "{s}/result-{d}.aflite", .{ root, run });
        defer a.free(output);
        const report = try syncJsonAlloc(a, input, output, selection, definitions, .{});
        defer a.free(report);
        var parsed = try std.json.parseFromSlice(Value, a, report, .{});
        defer parsed.deinit();
        const names = parsed.value.object.get("output").?.object.get("tables").?.array.items;
        try std.testing.expectEqual(@as(usize, if (run == 2) 1 else 2), names.len);
        for (names, 0..) |name, index| {
            var target = try openTableDestination(a, output, false, index);
            defer target.close();
            var doc = (try target.db.lookup(a, "one", .{})) orelse return error.MissingDocument;
            defer doc.deinit(a);
            const expected = if (std.mem.eql(u8, name.string, "other")) "independent second table" else "first searchable record";
            try std.testing.expect(std.mem.indexOf(u8, doc.json, expected) != null);
            var hits = try target.db.search(a, .{
                .index_name = "vectors",
                .dense = .{ .vector = &.{ 1, 0 }, .k = 1 },
                .limit = 1,
            });
            defer hits.deinit();
            try std.testing.expectEqual(@as(usize, 1), hits.hits.len);
        }
    }
    const output = try std.fs.path.join(a, &.{ root, "rejected.aflite" });
    defer a.free(output);
    try std.testing.expectError(error.BackupInputLimitExceeded, syncJsonAlloc(a, input, output, "records,other", definitions, .{ .max_documents = 2 }));
    try std.testing.expectError(error.InvalidArguments, syncJsonAlloc(a, input, output, "records,records", definitions, .{}));
    try std.testing.expectError(error.InvalidArguments, syncJsonAlloc(a, input, output, "records,", definitions, .{}));
    try std.testing.expectError(error.InvalidBackupRequest, syncJsonAlloc(a, input, output, "", test_definition, .{}));
    const missing = "{\"tables\":{\"records\":" ++ test_definition ++ "}}";
    try std.testing.expectError(error.InvalidBackupRequest, syncJsonAlloc(a, input, output, "records,other", missing, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, output, .{}));
}

test "data sync selects a literal table name containing a comma" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const input = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(input);
    const output = try std.fs.path.join(a, &.{ root, "result.aflite" });
    defer a.free(output);
    try createTestSource(a, input, false);
    try addSecondTestTable(a, input, "records,other");
    const report = try syncJsonAlloc(a, input, output, "records,other", test_definition, .{ .selection_is_literal = true });
    defer a.free(report);
    var parsed = try std.json.parseFromSlice(Value, a, report, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("records,other", parsed.value.object.get("output").?.object.get("table").?.string);
}

test "data sync restores across bounded batch boundaries" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const input = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(input);
    const output = try std.fs.path.join(a, &.{ root, "result.aflite" });
    defer a.free(output);
    try createTestSourceWithLayout(a, input, false, .multi_batch);
    const report = try syncJsonAlloc(a, input, output, "records", test_definition, .{});
    defer a.free(report);
    var parsed = try std.json.parseFromSlice(Value, a, report, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, Copy.max_batch_documents + 3), parsed.value.object.get("inventory").?.object.get("documents").?.integer);
    var result = try openDestination(a, output, false);
    defer result.close();
    var last = (try result.db.lookup(a, "extra-064", .{})) orelse return error.MissingDocument;
    defer last.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, last.json, "batch boundary") != null);
    try std.testing.expectEqual(@as(?i128, -42), try local.storage_ttl.readSourceTimestamp(result.db.core.store, a, "one"));
}

test "data sync archive replay authenticates seeks across scratch pages" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    var archive = try Scratch.create(a, io, directory);
    defer archive.deinit();

    const page = 64 * 1024;
    const payload = try a.alloc(u8, 2 * page + 17);
    defer a.free(payload);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i);
    var buffer: [127]u8 = undefined;
    var writer = archive.writer(&buffer);
    try writer.interface.writeAll(payload[0..113]);
    try writer.interface.writeAll(payload[113..]);
    try writer.end();

    const file = archive.fileForTest();
    try std.testing.expectEqual(Scratch.diskLength(payload.len), (try file.stat(io)).size);
    var bytes: [64]u8 = undefined;
    try std.testing.expectEqual(bytes.len, try file.readPositionalAll(io, &bytes, 0));
    try std.testing.expect(!std.mem.eql(u8, &bytes, payload[0..bytes.len]));
    const first = bytes[0];
    const reader = codec.FileReader.initScratch(io, &archive);
    for ([_]usize{ payload.len - bytes.len, page - 7 }) |offset| {
        try std.testing.expectEqual(bytes.len, try reader.readAt(&bytes, offset));
        try std.testing.expectEqualSlices(u8, payload[offset..][0..bytes.len], &bytes);
    }
    // The most recent read left the second page cached. Seeking back to
    // the first page must authenticate its bytes again.
    try file.writePositionalAll(io, &.{first ^ 1}, 0);
    try std.testing.expectError(error.AuthenticationFailed, reader.readAt(&bytes, 0));
}

test "data sync borrows dense rows and stages independent values with one vector buffer" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(directory);
    var spool = try Scratch.create(a, std.testing.io, directory);
    defer spool.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    var indexes: Value = .{ .object = .empty };
    var definition: Value = .{ .object = .empty };
    try definition.object.put(owned, "dimension", .{ .integer = 2 });
    try indexes.object.put(owned, "idx", definition);
    var buffer: [2]f32 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(std.mem.asBytes(&buffer));
    var copy: Copy = .{
        .a = scratch.allocator(),
        .directory = owned,
        .spool = &spool,
        .target = undefined,
        .definition = .{ .schema = .null, .indexes = indexes },
        .options = .{},
    };
    const entries = [_]codec.EmbeddingEntry{
        .{ .doc_key = "first", .hash_id = 0, .vector = &.{ 1, -2 } },
        .{ .doc_key = "second", .hash_id = 0, .vector = &.{ -3, 4 } },
    };
    const payload = try codec.encodeEmbeddingBatch(a, "idx", 2, &entries);
    defer a.free(payload);
    try std.testing.expectError(error.Truncated, copy.visit(.embedding_batch, payload[0 .. payload.len - 1]));
    try std.testing.expectEqual(0, spool.length);
    try copy.visit(.embedding_batch, payload);
    @memset(payload, 0);
    @memset(&buffer, 0);
    for (entries) |entry| {
        const group = copy.pending_vectors.get(entry.doc_key).?;
        const staged = try group.first.?.values.read(f32, a, &spool);
        defer a.free(staged);
        try std.testing.expectEqualSlices(f32, entry.vector, staged);
    }
}

test "data sync bounds grouped vectors before building a document mutation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    var spool = try Scratch.create(a, io, directory);
    defer spool.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const dimensions = 65535;
    var indexes: Value = .{ .object = .empty };
    const scratch = arena.allocator();
    for ([_][]const u8{ "a", "b", "c", "d", "e" }) |name| {
        var definition: Value = .{ .object = .empty };
        try definition.object.put(scratch, "dimension", .{ .integer = dimensions });
        try indexes.object.put(scratch, name, definition);
    }
    var copy: Copy = .{
        .a = a,
        .directory = scratch,
        .spool = &spool,
        .target = undefined,
        .definition = .{ .schema = .null, .indexes = indexes },
        .options = .{},
    };
    const values = try a.alloc(f32, dimensions);
    defer a.free(values);
    @memset(values, 1);
    // One full block fits before tag accounting. Failure must leave no bytes.
    const block = std.mem.sliceAsBytes(values)[0 .. 64 * 1024];
    const budget = copy.options.max_expanded_bytes;
    copy.options.max_expanded_bytes = block.len;
    try std.testing.expectError(error.BackupExpansionLimitExceeded, copy.stage(block));
    try std.testing.expectEqual(0, spool.length);
    try std.testing.expectEqual(0, (try spool.fileForTest().stat(io)).size);
    copy.options.max_expanded_bytes = budget;
    for ([_][]const u8{ "a", "b", "c", "d" }) |name| try copy.stageVector(name, "one", values);
    try std.testing.expectError(error.SyncMutationLimitExceeded, copy.stageVector("e", "one", values));
    try std.testing.expectEqual(@as(u64, 4), copy.vectors);

    const file = spool.fileForTest();
    try std.testing.expectEqual(Scratch.diskLength(spool.length), (try file.stat(io)).size);
    var wire: [128]u8 = undefined;
    try std.testing.expectEqual(wire.len, try file.readPositionalAll(io, &wire, 0));
    try std.testing.expect(std.mem.indexOf(u8, &wire, std.mem.sliceAsBytes(values[0..16])) == null);
    wire[0] ^= 1;
    try file.writePositionalAll(io, wire[0..1], 0);
    const first: Copy.Span = .{ .offset = 0, .len = std.mem.sliceAsBytes(values).len };
    try std.testing.expectError(error.AuthenticationFailed, first.read(f32, a, &spool));
}

test "data sync requires an initialized physical identity and rejects schema migration" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const output = try std.fs.path.join(a, &.{ root, "result.aflite" });
    defer a.free(output);
    for ([_]TestLayout{ .missing_range, .mismatched_identity, .schema_migration, .empty }) |layout| {
        const input = try std.fmt.allocPrint(a, "{s}/{s}.aflite", .{ root, @tagName(layout) });
        defer a.free(input);
        try createTestSourceWithLayout(a, input, false, layout);
        if (layout == .empty) {
            const report = try syncJsonAlloc(a, input, output, "records", test_definition, .{});
            defer a.free(report);
            var parsed = try std.json.parseFromSlice(Value, a, report, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(@as(i64, 0), parsed.value.object.get("inventory").?.object.get("documents").?.integer);
        } else {
            const expected = if (layout == .schema_migration) error.UnsupportedBackupMigrationState else error.IdentityNamespaceMismatch;
            try std.testing.expectError(expected, syncJsonAlloc(a, input, output, "records", test_definition, .{}));
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, output, .{}));
        }
    }
}

test "data sync accepts a long destination filename" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const input = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(input);
    const stem: [240]u8 = @splat('a');
    const output = try std.fs.path.join(a, &.{ root, &(stem ++ ".aflite".*) });
    defer a.free(output);
    try createTestSource(a, input, false);
    const report = try syncJsonAlloc(a, input, output, "records", test_definition, .{});
    defer a.free(report);
    const stat = try std.Io.Dir.cwd().statFile(io, output, .{});
    try std.testing.expect(stat.size != 0);
}

test "data sync rejects occupied output entries before opening the source" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const missing = try std.fs.path.join(a, &.{ root, "missing-source.aflite" });
    defer a.free(missing);
    const output = try std.fs.path.join(a, &.{ root, "occupied.aflite" });
    defer a.free(output);
    {
        const file = try tmp.dir.createFile(io, "occupied.aflite", .{});
        defer file.close(io);
        try file.writePositionalAll(io, "existing generation", 0);
    }
    try std.testing.expectError(error.PathAlreadyExists, syncJsonAlloc(a, missing, output, "records", test_definition, .{}));
    try tmp.dir.deleteFile(io, "occupied.aflite");
    try tmp.dir.createDir(io, "occupied.aflite", .default_dir);
    try std.testing.expectError(error.PathAlreadyExists, syncJsonAlloc(a, missing, output, "records", test_definition, .{}));
    try tmp.dir.deleteDir(io, "occupied.aflite");
    try tmp.dir.symLink(io, "missing-target.aflite", "occupied.aflite", .{});
    try std.testing.expectError(error.PathAlreadyExists, syncJsonAlloc(a, missing, output, "records", test_definition, .{}));
    try std.testing.expectEqual(.sym_link, (try tmp.dir.statFile(io, "occupied.aflite", .{ .follow_symlinks = false })).kind);
    try tmp.dir.deleteFile(io, "occupied.aflite");
    try std.testing.expectError(error.FileNotFound, syncJsonAlloc(a, missing, output, "records", test_definition, .{}));
}

test "data sync retains published output on durability failure and rejects a racing publisher" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const temporary = try std.fs.path.join(a, &.{ root, "temporary.aflite" });
    defer a.free(temporary);
    const output = try std.fs.path.join(a, &.{ root, "published.aflite" });
    defer a.free(output);
    {
        const file = try tmp.dir.createFile(io, "temporary.aflite", .{});
        defer file.close(io);
        try file.writePositionalAll(io, "complete generation", 0);
    }
    const Failure = struct {
        fn confirm(_: std.Io, _: []const u8) !void {
            return error.InputOutput;
        }
    };
    try requireAbsentOutput(io, output);
    try std.testing.expectError(error.DurabilityOutcomeUnknown, publishOutput(io, temporary, output, Failure.confirm));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "temporary.aflite", .{}));
    const file = try tmp.dir.openFile(io, "published.aflite", .{});
    defer file.close(io);
    try std.testing.expectEqual(@as(u64, 1), (try file.stat(io)).nlink);
    var bytes: [19]u8 = undefined;
    try std.testing.expectEqual(bytes.len, try file.readPositionalAll(io, &bytes, 0));
    try std.testing.expectEqualStrings("complete generation", &bytes);
    try std.testing.expectError(error.PathAlreadyExists, requireAbsentOutput(io, output));
    {
        const competing = try tmp.dir.createFile(io, "temporary.aflite", .{});
        defer competing.close(io);
        try competing.writePositionalAll(io, "competing generation", 0);
    }
    // A publisher that passed its earlier check still cannot replace this file.
    try std.testing.expectError(error.PathAlreadyExists, publishOutput(io, temporary, output, Failure.confirm));
    try std.testing.expectEqual(bytes.len, try file.readPositionalAll(io, &bytes, 0));
    try std.testing.expectEqualStrings("complete generation", &bytes);
}

test "data sync logical name map owns names and rejects duplicate bindings" {
    const a = std.testing.allocator;
    var tables: std.StringHashMap(usize) = .init(a);
    defer {
        var keys = tables.keyIterator();
        while (keys.next()) |key| a.free(key.*);
        tables.deinit();
    }
    for (0..256) |index| {
        const transient = try std.fmt.allocPrint(a, "table-{d}", .{index});
        defer a.free(transient);
        _ = try insertLogicalTable(a, &tables, transient, index);
    }
    try std.testing.expectEqual(@as(usize, 255), tables.get("table-255").?);
    try std.testing.expectError(error.UnsupportedLiteInspectionLayout, insertLogicalTable(a, &tables, "table-0", 256));
    try std.testing.expectEqual(@as(usize, 0), tables.get("table-0").?);
    try std.testing.expectEqual(@as(u32, 256), tables.count());
}
