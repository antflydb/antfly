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

//! Authorized native publication selection. Absence or stale coverage is an
//! automatic fallback; explicitly requested indexes fail closed.
const std = @import("std");
const ant_json = @import("antfly-json");
const local = @import("antfly_local_sources");
const catalog = local.metadata_lake_index_catalog;
const sql = local.sql_catalog;
const Store = @import("lake_index_store.zig").Store;
const coverage = @import("lake_index_coverage.zig");
const Context = local.serverless_query_lake_read_context.Context;
const A = std.mem.Allocator;

pub const Policy = enum { automatic, required };
pub const Selected = struct {
    state: std.json.Parsed(catalog.State),
    delete_objects: catalog.Digest,
    inventory_lease: ?@import("lake_index_decoded_metadata.zig").Owned(InventoryMetadata) = null,
    directory_lease: ?@import("lake_index_decoded_metadata.zig").Owned(@import("lake_index_directory.zig").Document) = null,
    pub fn publication(self: Selected) catalog.Publication {
        return self.state.value.published.?;
    }
    pub fn deinit(self: *Selected) void {
        if (self.inventory_lease) |owned| owned.release();
        if (self.directory_lease) |owned| owned.release();
        self.state.deinit();
        self.* = undefined;
    }
};

pub fn select(a: A, table: sql.Table, source: *local.serverless_query_lake_serving.ServingSource, store: *Store, context: Context, policy: Policy) !?Selected {
    return selectCached(a, table, source, store, context, policy, null);
}
pub fn selectCached(a: A, table: sql.Table, source: *local.serverless_query_lake_serving.ServingSource, store: *Store, context: Context, policy: Policy, cache: ?*local.serverless_query_lake_serving_cache.Cache) !?Selected {
    return selectCachedWithLease(a, table, source, store, context, policy, cache, null);
}
pub fn selectCachedWithLease(a: A, table: sql.Table, source: *local.serverless_query_lake_serving.ServingSource, store: *Store, context: Context, policy: Policy, cache: ?*local.serverless_query_lake_serving_cache.Cache, reader: ?*@import("lake_index_reader_lease.zig").Handle) !?Selected {
    return selectCachedWithLeasePipelined(a, table, source, store, context, policy, cache, reader, null, null);
}
pub fn selectCachedWithLeasePipelined(a: A, table: sql.Table, source: *local.serverless_query_lake_serving.ServingSource, store: *Store, context: Context, policy: Policy, cache: ?*local.serverless_query_lake_serving_cache.Cache, reader: ?*@import("lake_index_reader_lease.zig").Handle, pending: ?*@import("lake_publication_opening.zig").Pending, statement: ?local.common_topology_records.TableRecord) !?Selected {
    try context.ensureActive();
    return selectVerified(a, table, source, store, context, cache, reader, pending, statement, policy == .required) catch |err| {
        try context.ensureActive();
        if (err == error.OutOfMemory) return err;
        if (policy == .required) return err;
        return null;
    };
}
fn selectVerified(a: A, table: sql.Table, source: *local.serverless_query_lake_serving.ServingSource, store: *Store, context: Context, cache: ?*local.serverless_query_lake_serving_cache.Cache, reader: ?*@import("lake_index_reader_lease.zig").Handle, pending: ?*@import("lake_publication_opening.zig").Pending, statement: ?local.common_topology_records.TableRecord, required: bool) !Selected {
    const definitions = table.external_indexes orelse return error.ExternalLakeIndexUnavailable;
    var state = try catalog.parse(a, definitions.catalog_json);
    errdefer state.deinit();
    const published = state.value.published orelse return error.ExternalLakeIndexUnavailable;
    if (published.inventory.byte_len > (local.serverless_external_source_mod.codec.DecodeLimits{}).max_artifact_bytes) return error.ExternalSourceInventoryTooLarge;
    const changed = !std.mem.eql(u8, &published.signature.desired, &definitions.desired);
    if (changed and statement == null) return error.ExternalLakeIndexDefinitionChanged;
    if (!std.mem.eql(u8, &published.signature.store, &store.identity)) return error.ExternalLakeIndexStoreChanged;
    const binding = (table.external_base_source orelse return error.InvalidExternalTableBinding).binding;
    if (!std.mem.eql(u8, &published.signature.credentials, &try source.credentialIdentity(binding))) return error.ExternalLakeIndexCredentialsChanged;
    store.implementation.cloud_io = context.io;
    const normalized = readCancellation(&context);
    try store.bindPublication(published, normalized);
    if (store.cloud_binding) |*bound| bound.reader.trace = context.trace;
    var artifacts = store.artifactStore();
    artifacts.allocator = a;
    const cached: ?@import("lake_index_aggregate_artifact.zig").CachedRead = if (cache) |shared| .{ .cache = shared, .scope = store.cache_identity, .context = context } else null;
    if (cached) |read| {
        if (pending) |pipeline| {
            // Pending workers can outlive this frame. They enforce the
            // deadline through their own copy of read.context.
            try pipeline.start(store, published, read, if (context.cancellation) |token| .{ .ptr = token.ptr, .is_cancelled_fn = token.is_cancelled_fn } else .none);
        } else try @import("lake_publication_opening.zig").warm(store, published, read, normalized);
    }
    var inventory_lease: ?@import("lake_index_decoded_metadata.zig").Owned(InventoryMetadata) = null;
    errdefer if (inventory_lease) |owned| owned.release();
    var owned_inventory: ?InventoryMetadata = null;
    defer if (owned_inventory) |*owned| {
        owned.by_id.deinit(a);
        owned.inventory.deinit(a);
    };
    var pinned_delete_objects: catalog.Digest = undefined;
    // Only a required ranked statement can select an older coverage cut.
    // An opportunistic SQL plan must keep its original scan on fallback.
    const prefix = required and statement != null and reader != null and binding.format == .parquet and
        binding.snapshot_mode == .current and binding.write_policy == .read_only and binding.catalog == null and
        !local.serverless_query_lake_parquet_manifest.isManifest(binding.source_uri);
    if (published.source_navigation != null) {
        // Fresh source discovery remains mandatory. The publication contributes
        // a compact authenticated proof, not another archive-sized inventory.
        const navigation = @import("lake_source_navigation.zig");
        var root_arena = std.heap.ArenaAllocator.init(a);
        defer root_arena.deinit();
        var root_pin: ?@import("lake_index_decoded_metadata.zig").Owned(navigation.Root) = null;
        defer if (root_pin) |pin| pin.release();
        const ref = published.source_navigation.?;
        const root = if (cached) |shared| loaded: {
            root_pin = try @import("lake_index_decoded_metadata.zig").acquire(navigation.Root, shared, artifacts, ref, normalized, navigation.load);
            break :loaded root_pin.?.value.*;
        } else try navigation.load(root_arena.allocator(), artifacts, ref, normalized, null);
        const expected_domain = @import("lake_index_publication.zig").uploadDomainWithNamespace(table.id, store.identity, published.namespace);
        if (prefix and root.count < source.fileCount()) {
            if (!std.mem.eql(u8, &root.domain, &expected_domain)) return error.InvalidExternalLakeIndexCoverage;
            try context.ensureActive();
            var prior = try InventoryMetadata.loadInventory(source.alloc, artifacts, published.inventory, readCancellation(&context), cached);
            errdefer prior.deinit(source.alloc);
            try context.ensureActive();
            try validateNavigationIdentity(root, expected_domain, prior, prior.files.len);
            try validatePrefixPublication(source, prior, context);
            try source.takePrefixPublication(prior, context);
        }
        try validateNavigationIdentity(root, expected_domain, source.inventory, source.fileCount());
        try local.serverless_query_lake_scan_plan.validateBindingInventoryIdentity(binding, source.inventory);
        const immutable_proof = source.immutable_objects and source.plan_identity != null and root.coverage != null and
            root.coverage.?.plan != null and std.mem.eql(u8, &source.plan_identity.?, &root.coverage.?.plan.?) and
            reader != null and cached != null and store.reopen_options != null;
        const data = if (immutable_proof) root.coverage.?.data else coverage.dataDigest(try coverage.pinData(source, context, null, null));
        // Delete object versions are always freshly qualified, including when
        // the data census is inherited from an identical immutable plan.
        const pinned = try coverage.finishReadDigest(source, context, data);
        if (!std.mem.eql(u8, &published.signature.source, &pinned.source)) return error.ExternalLakeIndexSourceChanged;
        pinned_delete_objects = pinned.delete_objects;
        if (immutable_proof) try @import("lake_verified_file_selector.zig").install(source, store, published, root, cached.?, reader.?);
    } else {
        try source.ensureInventory(context);
        if (cached) |shared| inventory_lease = try @import("lake_index_decoded_metadata.zig").acquire(InventoryMetadata, shared, artifacts, published.inventory, normalized, InventoryMetadata.load) else owned_inventory = try InventoryMetadata.load(a, artifacts, published.inventory, normalized, null);
        const metadata = if (inventory_lease) |owned| owned.value else &owned_inventory.?;
        const inventory = metadata.inventory;
        try local.serverless_query_lake_scan_plan.validateBindingInventoryIdentity(binding, inventory);
        if (prefix and inventory.files.len < source.fileCount()) {
            try validatePrefixPublication(source, inventory, context);
            try source.bindPrefixPublication(inventory, context);
        }
        // The plan key is derived from freshly read metadata bytes and credential
        // scope, never a snapshot label or TTL. Mutable sources always revalidate.
        const proof_key = if (source.immutable_objects and source.plan_lease != null and source.plan_identity != null and cache != null) key: {
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update("native-lake-verified-coverage-v1");
            hash.update(&source.plan_identity.?);
            hash.update(&published.signature.desired);
            hash.update(&published.signature.source);
            hash.update(&published.signature.credentials);
            hash.update(&published.signature.store);
            hash.update(&store.cache_identity);
            hash.update(published.inventory.artifact_id);
            hash.update(published.inventory.checksum);
            var result: [32]u8 = undefined;
            hash.final(&result);
            break :key result;
        } else null;
        const proof_lease = if (proof_key) |key| cache.?.decoded.lookup(key) else null;
        defer if (proof_lease) |lease| lease.release();
        const data = if (proof_lease) |lease|
            @as(*const coverage.DataProof, @ptrCast(@alignCast(lease.item.payload.extension))).*
        else
            try coverage.pinData(source, context, inventory, &metadata.by_id);
        const pinned = try coverage.finishReadDigest(source, context, coverage.dataDigest(data));
        if (!std.mem.eql(u8, &published.signature.source, &pinned.source)) return error.ExternalLakeIndexSourceChanged;
        if (proof_lease == null) {
            if (inventory.files.len != source.inventory.files.len) return error.InvalidExternalLakeIndexCoverage;
            for (source.inventory.files) |current| {
                const stored = metadata.by_id.get(current.file_id) orelse return error.InvalidExternalLakeIndexCoverage;
                if (!std.mem.eql(u8, stored.object_uri, current.object_uri) or
                    !std.mem.eql(u8, stored.etag, current.etag) or !std.mem.eql(u8, stored.version_id, current.version_id) or
                    stored.byte_len != current.byte_len or stored.row_count != current.row_count) return error.InvalidExternalLakeIndexCoverage;
            }
            if (proof_key) |key| {
                const lease = try cache.?.decoded.create(4096);
                defer lease.release();
                const proof = try lease.item.arena.allocator().create(coverage.DataProof);
                proof.* = data;
                lease.item.payload = .{ .extension = proof };
                cache.?.decoded.publish(key, lease);
            }
        } else if (inventory_lease) |owned| {
            // Resolve provider versions only for files that survive pruning. The
            // source retains its own lease, independent of Selected's lifetime.
            if (source.verified_inventory_lease) |lease| lease.release();
            source.verified_inventory_lease = owned.lease.retain();
            source.verified_files = &owned.value.by_id;
        }
        pinned_delete_objects = pinned.delete_objects;
    }
    try context.ensureActive();
    var directory_lease: ?@import("lake_index_decoded_metadata.zig").Owned(@import("lake_index_directory.zig").Document) = null;
    errdefer if (directory_lease) |owned| owned.release();
    if (cached) |shared| {
        if (published.directory) |directory| {
            directory_lease = try @import("lake_index_decoded_metadata.zig").acquire(@import("lake_index_directory.zig").Document, shared, artifacts, .{ .kind = .external_base_source, .artifact_id = directory.artifact_id, .checksum = directory.checksum, .byte_len = directory.byte_len }, normalized, @import("lake_index_directory.zig").loadDocument);
            const document = directory_lease.?.value;
            if (document.declarations.len != directory.count) return error.InvalidLakeIndexCatalog;
            state.value.published.?.declarations = document.declarations;
            state.value.published.?.file_contributions = document.file_contributions;
            state.value.published.?.contribution_roots = document.contribution_roots;
            state.value.published.?.contribution_ownership_version = document.contribution_ownership_version;
            try state.value.published.?.validate();
        }
    } else try @import("lake_index_directory.zig").hydrateLazy(state.arena.allocator(), artifacts, &state.value.published.?, normalized, cached);
    if (changed and !try coversPublishedDefinition(a, statement.?, state.value.published.?.declarations, published.signature.desired))
        return error.ExternalLakeIndexDefinitionChanged;
    if (published.row_identity) |ref| {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const identity = @import("lake_row_identity.zig").load(scratch.allocator(), artifacts, ref, normalized, cached) catch |err| {
            const failure = @import("lake_row_identity.zig").derivedReadFailure(err);
            if (failure == error.LakeIndexArtifactUnavailable or failure == error.InvalidLogicalRowIdentity) if (source.repair_hint) |hint| hint.report(hint.ptr, table.id, published.generation, published.token);
            return failure;
        };
        const domain = @import("lake_index_publication.zig").uploadDomainWithNamespace(table.id, store.identity, published.namespace);
        const publication_ = state.value.published.?;
        try @import("lake_row_identity_reader.zig").validate(scratch.allocator(), identity, publication_, domain, source);
        if (identity.hasRelocation()) try @import("lake_row_identity_reader.zig").install(table.id, source, store, publication_, identity, cached orelse return error.ExternalLakeIndexUnavailable, reader orelse return error.ExternalLakeIndexUnavailable);
    }
    try context.ensureActive();
    return .{ .state = state, .delete_objects = pinned_delete_objects, .inventory_lease = inventory_lease, .directory_lease = directory_lease };
}

// The prefix listing provides fresh membership and object evidence. The
// authenticated inventory supplies the exact indexed snapshot. Never infer
// ancestry from count alone. pinData and finishReadDigest still qualify the
// selected objects and check the publication signature before any scoring.
fn validatePrefixPublication(source: *local.serverless_query_lake_serving.ServingSource, prior: local.serverless_external_source_types.Inventory, context: Context) !void {
    const current = source.inventory;
    if (prior.format != .parquet or prior.files.len == 0 or prior.files.len >= current.files.len or
        prior.row_identity_version != current.row_identity_version or
        prior.deleted_row_groups.len != 0 or current.deleted_row_groups.len != 0 or
        !std.mem.eql(u8, prior.source_id, current.source_id) or !std.mem.eql(u8, prior.source_uri, current.source_uri) or
        !std.mem.eql(u8, prior.schema_fingerprint, current.schema_fingerprint)) return error.ExternalLakeIndexSourceChanged;
    const by_id = source.fileMap() orelse return error.ExternalLakeIndexSourceChanged;
    if (by_id.count() != current.files.len) return error.InvalidExternalLakeIndexCoverage;
    for (prior.files) |file| {
        try context.ensureActive();
        const listed = current.files[by_id.get(file.file_id) orelse return error.ExternalLakeIndexSourceChanged];
        if (!coverage.versionIsStrong(listed.etag, listed.version_id) or
            !std.mem.eql(u8, listed.object_uri, file.object_uri) or listed.byte_len != file.byte_len or
            (listed.etag.len != 0 and !std.mem.eql(u8, listed.etag, file.etag)) or
            (listed.version_id.len != 0 and !std.mem.eql(u8, listed.version_id, file.version_id))) return error.ExternalLakeIndexSourceChanged;
    }
    try context.ensureActive();
}

pub fn readCancellation(context: *const Context) @import("antfly_cancellation").CancellationToken {
    const Check = struct {
        fn check(raw: *const anyopaque) !void {
            const self: *const Context = @ptrCast(@alignCast(raw));
            try self.ensureActive();
        }
        fn canceled(raw: *const anyopaque) bool {
            const self: *const Context = @ptrCast(@alignCast(raw));
            return self.isCancelled();
        }
    };
    // Artifact checkpoints preserve the precise deadline error; cloud
    // transports also need the boolean adapter during an in-flight request.
    return .{ .ptr = context, .check_fn = Check.check, .is_cancelled_fn = Check.canceled };
}

const InventoryMetadata = struct {
    inventory: local.serverless_external_source_types.Inventory,
    by_id: std.StringHashMapUnmanaged(*const local.serverless_external_source_types.FileEntry) = .empty,
    fn loadInventory(a: A, store: @import("../serverless/artifacts/store.zig").ArtifactStore, ref: local.serverless_manifest_artifact_ref.ArtifactRef, cancellation: @import("antfly_cancellation").CancellationToken, cached: ?@import("lake_index_aggregate_artifact.zig").CachedRead) !local.serverless_external_source_types.Inventory {
        const bytes = try @import("lake_index_aggregate_artifact.zig").readArtifact(a, store, .{ .artifact_id = ref.artifact_id, .checksum = ref.checksum, .byte_len = ref.byte_len }, cancellation, cached);
        defer a.free(bytes);
        return @import("lake_source_navigation.zig").decodeInventory(a, store, bytes, cancellation);
    }
    fn load(a: A, store: @import("../serverless/artifacts/store.zig").ArtifactStore, ref: local.serverless_manifest_artifact_ref.ArtifactRef, cancellation: @import("antfly_cancellation").CancellationToken, cached: ?@import("lake_index_aggregate_artifact.zig").CachedRead) !InventoryMetadata {
        var inventory = try loadInventory(a, store, ref, cancellation, cached);
        errdefer inventory.deinit(a);
        var result: InventoryMetadata = .{ .inventory = inventory };
        errdefer result.by_id.deinit(a);
        try result.by_id.ensureTotalCapacity(a, @intCast(inventory.files.len));
        for (inventory.files) |*file| result.by_id.putAssumeCapacity(file.file_id, file);
        return result;
    }
};

// A valid publication may describe an older source cut while a replacement
// builds. Keep that ordinary freshness failure distinct from corrupt/cross-store
// coverage so required reads use the existing retryable catalog-change path.
fn validateNavigationIdentity(root: @import("lake_source_navigation.zig").Root, domain: catalog.Digest, inventory: local.serverless_external_source_types.Inventory, count: usize) !void {
    if (!std.mem.eql(u8, &root.domain, &domain)) return error.InvalidExternalLakeIndexCoverage;
    if (root.public_identity_version != inventory.row_identity_version) return error.ExternalLakeSnapshotMismatch;
    if (root.count != count or !std.mem.eql(u8, root.source, inventory.source_id) or
        !std.mem.eql(u8, root.schema, inventory.schema_fingerprint) or
        !std.mem.eql(u8, root.snapshot, inventory.snapshot_id)) return error.ExternalLakeIndexSourceChanged;
}

test "external lake navigation distinguishes stale source cuts from invalid publication domains" {
    const root: @import("lake_source_navigation.zig").Root = .{ .domain = @splat(3), .source = "source", .schema = "schema", .snapshot = "snapshot", .count = 2 };
    const inventory: local.serverless_external_source_types.Inventory = .{
        .format = .parquet,
        .source_id = @constCast("source"),
        .source_uri = @constCast("file:///source"),
        .snapshot_id = @constCast("snapshot"),
        .schema_fingerprint = @constCast("schema"),
        .files = &.{},
    };
    try validateNavigationIdentity(root, root.domain, inventory, 2);
    try std.testing.expectError(error.InvalidExternalLakeIndexCoverage, validateNavigationIdentity(root, @splat(4), inventory, 2));
    try std.testing.expectError(error.ExternalLakeIndexSourceChanged, validateNavigationIdentity(root, root.domain, inventory, 3));
    inline for (.{ "source_id", "snapshot_id", "schema_fingerprint" }) |field| {
        var changed = inventory;
        @field(changed, field) = @constCast("changed");
        try std.testing.expectError(error.ExternalLakeIndexSourceChanged, validateNavigationIdentity(root, root.domain, changed, 2));
    }
    var changed = inventory;
    changed.row_identity_version = 2;
    try std.testing.expectError(error.ExternalLakeSnapshotMismatch, validateNavigationIdentity(root, root.domain, changed, 2));
}

test "external lake opening inventory coverage proofs bind immutable plans publications and fresh request authority" {
    const a = std.testing.allocator;
    var directory = try local.common_test_directory.TestDirectory.init("coverage-proof-selection");
    defer directory.cleanup();
    var fs = try local.storage_object_storage.FilesystemObjectStorage.init(a, directory.path());
    defer fs.deinit();
    var client = fs.client();
    try client.makeBucket("antfly");
    var ids: [1000]i64 = undefined;
    for (&ids, 0..) |*id, ordinal| id.* = @intCast(ordinal);
    const bodies: [1000][]const u8 = @splat("needle");
    const data = try local.serverless_query_lake_parquet_rowgroup.buildTestPlainI64AndByteArrayParquetObjectAlloc(a, &.{.{ .column_id = "id", .values = &ids }}, &.{.{ .column_id = "body", .converted_type = 0, .values = &bodies }});
    defer a.free(data);
    var upload = try client.putObject("antfly", "part.parquet", data, .{});
    upload.deinit(a);
    const schema_json = try std.fmt.allocPrint(a, "{{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"base_source\":{{\"kind\":\"external\",\"table_id\":\"lake\",\"format\":\"parquet\",\"object_mutability\":\"immutable\",\"uri\":\"file://{s}\",\"schema_fingerprint\":\"schema\",\"row_identity\":{{\"key_columns\":[\"id\"]}}}},\"document_schemas\":{{\"row\":{{\"schema\":{{\"type\":\"object\",\"properties\":{{\"id\":{{\"type\":\"integer\"}},\"body\":{{\"type\":\"string\"}}}}}}}}}}}}", .{directory.path()});
    defer a.free(schema_json);
    var binding = (try local.serverless_external_source_schema_binding.externalBindingFromSchemaJsonAlloc(a, schema_json)).?;
    defer binding.deinit(a);
    var source = try local.serverless_query_lake_serving.ServingSource.open(a, .{ .storage_mode = .relational, .external_base_source = binding }, .{});
    defer source.deinit();
    var store = try Store.openNative(a, null, null, false, .standalone, directory.path());
    defer store.deinit();
    var artifact_store = store.artifactStore();
    var table: local.common_topology_records.TableRecord = .{ .table_id = 9, .name = "lake", .schema_json = schema_json, .indexes_json = "{\"body_text\":{\"type\":\"full_text\",\"field\":\"body\"}}" };
    const publication = @import("lake_index_publication.zig");
    const pending = try publication.begin(a, std.testing.io, table, &source, store.identity, .{}, 100, 20);
    defer a.free(pending);
    table.lake_index_catalog_json = pending;
    const Clock = struct {
        fn now(_: *const anyopaque) !u64 {
            return 101;
        }
    };
    var dummy: u8 = 0;
    const published = try publication.build(a, &artifact_store, table, &source, store.identity, .{ .io = std.testing.io }, .none, .{ .ptr = &dummy, .now_ms = Clock.now });
    defer a.free(published);
    var parsed = try catalog.parse(a, published);
    defer parsed.deinit();
    try std.testing.expect(parsed.value.published.?.opening_bundles.len > 0);
    var opening_cache = local.serverless_query_lake_serving_cache.Cache.init(a);
    defer opening_cache.deinit();
    var opening_trace: local.serverless_query_lake_read_context.IoTrace = .{};
    const opening_read: @import("lake_index_aggregate_artifact.zig").CachedRead = .{ .cache = &opening_cache, .scope = @splat(21), .context = .{ .io = std.testing.io, .trace = &opening_trace } };
    var expired_read = opening_read;
    expired_read.context.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, @import("lake_publication_opening.zig").warm(&store, parsed.value.published.?, expired_read, .none));
    try std.testing.expectEqual(@as(u64, 0), opening_trace.snapshot().provider_reads);
    try @import("lake_publication_opening.zig").warm(&store, parsed.value.published.?, opening_read, .none);
    const seed_reads = opening_trace.snapshot().provider_reads;
    try std.testing.expectEqual(parsed.value.published.?.opening_bundles.len, seed_reads);
    try @import("lake_publication_opening.zig").warm(&store, parsed.value.published.?, opening_read, .none);
    try std.testing.expectEqual(seed_reads, opening_trace.snapshot().provider_reads);
    {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const sa = scratch.allocator();
        var warmed_publication = parsed.value.published.?;
        try @import("lake_index_directory.zig").hydrateLazy(sa, artifact_store, &warmed_publication, .none, opening_read);
        const corpus = @import("lake_index_native_text.zig");
        const Capture = struct {
            store: @import("../serverless/artifacts/store.zig").ArtifactStore,
            read: @import("lake_index_aggregate_artifact.zig").CachedRead,
            a: A,
            count: usize = 0,
            fn record(raw: *anyopaque, value: *const @import("lake_index_text_directory.zig").SegmentRecord) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                const descriptor = value.route.descriptor orelse return error.MissingAdmissionDescriptor;
                _ = try corpus.loadCachedAdmissions(self.a, self.store, .{ .kind = .text_segment, .artifact_id = descriptor.artifact_id, .checksum = descriptor.checksum, .byte_len = descriptor.byte_len }, .none, self.read);
                for ([_]?@import("lake_index_aggregate_artifact.zig").ChunkRef{ value.manifest, value.physical }) |maybe| if (maybe) |ref| {
                    const bytes = try @import("lake_index_aggregate_artifact.zig").readArtifact(self.a, self.store, ref, .none, self.read);
                    self.a.free(bytes);
                };
                for (value.sources) |span| {
                    const bytes = try @import("lake_index_aggregate_artifact.zig").readArtifact(self.a, self.store, span.physical, .none, self.read);
                    self.a.free(bytes);
                }
                self.count += 1;
            }
        };
        var capture: Capture = .{ .store = artifact_store, .read = opening_read, .a = sa };
        for (warmed_publication.declarations) |declaration| {
            if (declaration.artifact.kind != .text_segment) continue;
            const canonical = try corpus.loadRootDirectory(sa, artifact_store, declaration.artifact, .none, opening_read);
            const serving = try corpus.servingRoot(sa, artifact_store, canonical, .none, opening_read);
            try std.testing.expect(canonical.serving != null);
            try std.testing.expect(canonical.segment_count > serving.segment_count);
            for ([_]corpus.Root{ canonical, serving }) |root| {
                const cursor = try @import("lake_index_text_directory.zig").RoutingCursor.create(sa, root, artifact_store, opening_read, .none);
                defer cursor.deinit();
                cursor.observer = .{ .ptr = &capture, .record = Capture.record };
                var identities: [64][32]u8 = undefined;
                while (try cursor.next(&identities)) |_| {}
            }
        }
        try std.testing.expect(capture.count > 0);
        try std.testing.expectEqual(seed_reads, opening_trace.snapshot().provider_reads);
    }
    var damaged = parsed.value.published.?;
    var bad_bundle = damaged.opening_bundles[0];
    bad_bundle.decoded_bytes += 1;
    damaged.opening_bundles = &.{bad_bundle};
    // Authenticated but invalid optional seed cannot make the original
    // publication unavailable. The demand paths below remain authoritative.
    try @import("lake_publication_opening.zig").warm(&store, damaged, opening_read, .none);

    // Exercise the current inventory-backed proof memo independently of
    // optional source-navigation admission.
    const legacy_inventory_bytes = try local.serverless_external_source_mod.encodeInventoryAlloc(a, source.inventory);
    defer a.free(legacy_inventory_bytes);
    var legacy_store = artifact_store;
    legacy_store.upload_scope = try @import("../serverless/artifacts/store.zig").uploadScopeFromArtifactId(parsed.value.published.?.inventory.artifact_id);
    var legacy_inventory = try legacy_store.putWithCancellation(legacy_inventory_bytes, .none);
    defer legacy_inventory.deinit(a);
    parsed.value.published.?.inventory = .{ .kind = .external_base_source, .artifact_id = legacy_inventory.artifact_id, .checksum = legacy_inventory.checksum, .byte_len = legacy_inventory.byte_len };
    parsed.value.published.?.base_source.external_parquet.file_inventory_artifact = legacy_inventory.artifact_id;
    parsed.value.published.?.source_navigation = null;
    parsed.value.published.?.row_identity = null;
    parsed.value.published.?.signature.source = (try coverage.finish(&source, .{}, try coverage.pinData(&source, .{}, null, null))).source;
    const legacy_json = try catalog.encode(a, parsed.value);
    defer a.free(legacy_json);
    const sql_table: sql.Table = .{ .id = 9, .physical_name = "lake", .schema_version = 1, .columns = &.{}, .external_base_source = binding, .external_indexes = .{ .catalog_json = legacy_json, .indexes_json = table.indexes_json, .schema_json = schema_json, .desired = parsed.value.published.?.signature.desired } };
    var cache = local.serverless_query_lake_serving_cache.Cache.init(a);
    defer cache.deinit();
    for (0..4) |phase| {
        var current = try local.serverless_query_lake_serving.ServingSource.open(a, .{ .storage_mode = .relational, .external_base_source = binding }, .{});
        defer current.deinit();
        // A small deterministic plan-owner fixture isolates proof admission
        // from manifest parsing. Production derives this key from fresh
        // Iceberg metadata bytes and the authorized credential scope.
        current.plan_identity = @splat(if (phase == 2) @as(u8, 2) else 1);
        current.plan_lease = try cache.decoded.create(64);
        current.lazy_versions = true;
        if (phase == 3) current.immutable_objects = false;
        var selected = (try selectCached(a, sql_table, &current, &store, .{}, .required, &cache)).?;
        defer selected.deinit();
        try std.testing.expectEqual(phase == 1, current.verified_files != null);
        if (phase == 1) {
            try std.testing.expect(!current.pinned_files[0]);
            selected.deinit();
            // The source holds its own inventory lease after selection closes.
            try std.testing.expect(current.verified_files.?.get(current.inventory.files[0].file_id) != null);
            selected = (try selectCached(a, sql_table, &current, &store, .{}, .required, &cache)).?;
        }
        try std.testing.expectError(error.DeadlineExceeded, selectCached(a, sql_table, &current, &store, .{ .deadline_ns = 1 }, .required, &cache));
    }
}

/// Admission only. A new catalog may append independent physical indexes
/// without changing any previously selectable recipe. Never reinterpret an
/// alias or change an existing field, materialization or index definition.
pub fn preservesDefinitions(backing: A, before: []const u8, after: []const u8) !bool {
    if (std.mem.eql(u8, before, after)) return true;
    var arena = std.heap.ArenaAllocator.init(backing);
    defer arena.deinit();
    const a = arena.allocator();
    const old = try ant_json.parseFromSliceLeaky(ant_json.Value, a, before, .{});
    const next = try ant_json.parseFromSliceLeaky(ant_json.Value, a, after, .{});
    if (old != .object or next != .object or old.object.count() >= next.object.count()) return false;
    var it = next.object.iterator();
    while (it.next()) |entry| {
        const recipe = entry.value_ptr.*;
        if (recipe != .object) return false;
        if (old.object.get(entry.key_ptr.*)) |previous| {
            const lhs = try std.json.Stringify.valueAlloc(a, previous, .{});
            const rhs = try std.json.Stringify.valueAlloc(a, recipe, .{});
            if (!std.mem.eql(u8, lhs, rhs)) return false;
        } else {
            // Only auxiliary materializations cannot affect implicit
            // selection of a ranked text or vector index.
            const kind = recipe.object.get("type") orelse return false;
            if (kind != .string or !std.mem.eql(u8, kind.string, "algebraic")) return false;
        }
    }
    for (old.object.keys()) |key| if (!next.object.contains(key)) return false;
    return true;
}

test "external lake admission preserves existing ranked recipes during materialization replacement" {
    const a = std.testing.allocator;
    const base = "{\"text\":{\"type\":\"full_text\"}}";
    try std.testing.expect(try preservesDefinitions(a, base, "{\"text\":{\"type\":\"full_text\"},\"count\":{\"type\":\"algebraic\"}}"));
    try std.testing.expect(!try preservesDefinitions(a, base, "{\"text\":{\"type\":\"dense\"},\"count\":{\"type\":\"algebraic\"}}"));
    try std.testing.expect(!try preservesDefinitions(a, base, "{\"text\":{\"type\":\"full_text\"},\"other\":{\"type\":\"full_text\"}}"));
    try std.testing.expect(!try preservesDefinitions(a, base, "{\"a\":{\"type\":\"algebraic\"},\"b\":{\"type\":\"algebraic\"}}"));
}

// A newly declared index changes the desired fingerprint of the entire
// table. Reconstruct the previously published subset from authenticated
// artifact names. Names only select candidates. The original fingerprint
// must still match the whole schema, table identity and every old recipe.
// Never use this to certify the readiness of newly requested indexes.
fn coversPublishedDefinition(backing: A, table: local.common_topology_records.TableRecord, declarations: anytype, desired: catalog.Digest) !bool {
    var arena = std.heap.ArenaAllocator.init(backing);
    defer arena.deinit();
    const a = arena.allocator();
    const definitions = try ant_json.parseFromSliceLeaky(ant_json.Value, a, table.indexes_json, .{});
    if (definitions != .object) return false;
    var names: std.StringHashMapUnmanaged(void) = .empty;
    for (declarations) |entry| try names.put(a, entry.name, {});
    var previous: std.json.Value = .{ .object = .empty };
    var iterator = definitions.object.iterator();
    while (iterator.next()) |entry| {
        const key = entry.key_ptr.*;
        const config = entry.value_ptr.*;
        if (config != .object) return false;
        var present = names.contains(key);
        if (!present) if (config.object.get("materializations")) |items| {
            if (items != .array) return false;
            for (items.array.items) |item| {
                if (item != .object) return false;
                const name = item.object.get("name") orelse return false;
                if (name != .string) return false;
                if (names.contains(try @import("lake_index_names.zig").materialization(a, key, name.string))) {
                    present = true;
                    break;
                }
            }
        };
        if (present) try previous.object.put(a, key, config);
    }
    if (previous.object.count() == 0 or previous.object.count() >= definitions.object.count()) return false;
    var candidate = table;
    candidate.indexes_json = try std.json.Stringify.valueAlloc(a, previous, .{});
    return std.mem.eql(u8, &desired, &(try catalog.desiredFingerprint(a, candidate)));
}

test "external lake execution additive declarations preserve only unchanged physical definitions" {
    const a = std.testing.allocator;
    var table: local.common_topology_records.TableRecord = .{ .name = "docs", .table_id = 9, .schema_json = "{}", .indexes_json =
        \\{"body":{"type":"full_text"},"hours":{"type":"algebraic","materializations":[{"name":"n"}]}}
    };
    const desired = try catalog.desiredFingerprint(a, table);
    const aggregate = try @import("lake_index_names.zig").materialization(a, "hours", "n");
    defer a.free(aggregate);
    const names = [_]struct { name: []const u8 }{ .{ .name = "body" }, .{ .name = aggregate } };
    table.indexes_json =
        \\{"body":{"type":"full_text"},"next":{"type":"full_text"},"hours":{"type":"algebraic","materializations":[{"name":"n"}]}}
    ;
    try std.testing.expect(try coversPublishedDefinition(a, table, &names, desired));
    try std.testing.expect(!try coversPublishedDefinition(a, table, names[0..1], desired));
    table.schema_json = "{\"version\":2}";
    try std.testing.expect(!try coversPublishedDefinition(a, table, &names, desired));
    table.schema_json = "{}";
    table.indexes_json =
        \\{"body":{"type":"full_text","field":"private"},"next":{"type":"full_text"},"hours":{"type":"algebraic","materializations":[{"name":"n"}]}}
    ;
    try std.testing.expect(!try coversPublishedDefinition(a, table, &names, desired));
}
