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

//! Object-storage backed Iceberg snapshot planning.
//!
//! This stitches the Iceberg pieces together: read table metadata, read the
//! pinned manifest list, read each data manifest, and produce an Antfly external
//! source inventory that the existing Parquet footer discovery path can enrich.

const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const Allocator = std.mem.Allocator;
const external_source = @import("../external_source/types.zig");
const iceberg_avro = @import("../external_source/iceberg_avro.zig");
const iceberg_inventory = @import("../external_source/iceberg_inventory.zig");
const iceberg_metadata = @import("../external_source/iceberg_metadata.zig");
const lake_iceberg_deletes = @import("lake_iceberg_deletes.zig");
const lake_object_reader = @import("lake_object_reader.zig");
const lake_parquet_rowgroup = @import("lake_parquet_rowgroup.zig");
const lake_range_io = @import("lake_range_io.zig");
const object_storage = @import("../../storage/object_storage.zig");
const rowsource = @import("../../storage/rowsource/types.zig");

pub const SnapshotReadRequest = struct {
    client: object_storage.ObjectStorage,
    source_id: []const u8,
    metadata_uri: []const u8,
    requested_snapshot_id: ?[]const u8 = null,
    cache: ?*lake_parquet_rowgroup.ObjectRangeCache = null,
    limits: ReadLimits = .{},
    /// Opt in only for immutable manifest/list locations under an authorized
    /// credential scope. Current metadata must still be selected authoritatively
    /// (or supplied by an admitted retained cut); this cache never selects it.
    manifests: ?*@import("lake_decoded_cache.zig").Cache = null,
    inventory_chunks: ?*@import("lake_decoded_cache.zig").Cache = null,
    catalogs: ?*@import("lake_inventory_catalog.zig").Cache = null,
    manifest_scope: [32]u8 = @splat(0),
    context: @import("lake_read_context.zig").Context = .{},

    pub fn validate(self: SnapshotReadRequest) !void {
        if (self.source_id.len == 0) return error.InvalidIcebergSnapshotRead;
        if (self.metadata_uri.len == 0) return error.InvalidIcebergSnapshotRead;
        try self.limits.validate();
        if (self.catalogs != null and self.inventory_chunks == null) return error.InvalidIcebergSnapshotRead;
        if ((self.manifests != null or self.inventory_chunks != null) and std.mem.allEqual(u8, &self.manifest_scope, 0)) return error.InvalidIcebergSnapshotRead;
    }
};

pub const ReadLimits = struct {
    metadata_object_bytes: u64 = 64 * 1024 * 1024,
    manifest_list_object_bytes: u64 = 128 * 1024 * 1024,
    manifest_object_bytes: u64 = 256 * 1024 * 1024,

    pub fn validate(self: ReadLimits) !void {
        if (self.metadata_object_bytes == 0 or
            self.manifest_list_object_bytes == 0 or
            self.manifest_object_bytes == 0)
        {
            return error.InvalidIcebergSnapshotRead;
        }
    }
};

pub const IcebergDeleteFile = struct {
    content: iceberg_avro.DataFileContent,
    file_path: []u8,
    file_format: []u8,
    snapshot_id: i64,
    data_sequence_number: i64,
    file_sequence_number: i64,
    partition_spec_id: i32 = 0,
    partition_field_count: u32 = 0,
    partition_values: []external_source.PartitionValue = &.{},
    equality_ids: []i32 = &.{},
    equality_columns: [][]u8 = &.{},
    record_count: u64,
    file_size_in_bytes: u64,

    pub fn deinit(self: *IcebergDeleteFile, alloc: Allocator) void {
        alloc.free(self.file_path);
        alloc.free(self.file_format);
        for (self.partition_values) |*partition| partition.deinit(alloc);
        if (self.partition_values.len > 0) alloc.free(self.partition_values);
        if (self.equality_ids.len > 0) alloc.free(self.equality_ids);
        for (self.equality_columns) |column| alloc.free(column);
        if (self.equality_columns.len > 0) alloc.free(self.equality_columns);
        self.* = undefined;
    }

    pub fn validate(self: IcebergDeleteFile) !void {
        switch (self.content) {
            .position_deletes, .equality_deletes => {},
            .data => return error.InvalidIcebergDeleteManifest,
        }
        if (self.file_path.len == 0) return error.InvalidIcebergDeleteManifest;
        if (self.file_format.len == 0) return error.InvalidIcebergDeleteManifest;
        if (!std.ascii.eqlIgnoreCase(self.file_format, "PARQUET")) return error.UnsupportedIcebergDataFileFormat;
        if (self.record_count == 0) return error.InvalidIcebergDeleteManifest;
        if (self.file_size_in_bytes == 0) return error.InvalidIcebergDeleteManifest;
        if (self.snapshot_id < 0 or self.data_sequence_number < 0 or self.file_sequence_number < 0) {
            return error.InvalidIcebergDeleteManifest;
        }
        if (self.partition_spec_id < 0) return error.InvalidIcebergDeleteManifest;
        if (self.partition_values.len > self.partition_field_count) return error.InvalidIcebergDeleteManifest;
        for (self.partition_values, 0..) |partition, idx| {
            try partition.validate();
            for (self.partition_values[0..idx]) |previous| {
                if (std.mem.eql(u8, previous.column_id, partition.column_id)) return error.InvalidIcebergDeleteManifest;
            }
        }
        if (self.content == .equality_deletes and self.equality_ids.len == 0) return error.InvalidIcebergDeleteManifest;
        if (self.equality_columns.len != 0 and self.equality_columns.len != self.equality_ids.len) {
            return error.InvalidIcebergDeleteManifest;
        }
        for (self.equality_ids, 0..) |field_id, idx| {
            if (field_id < 0) return error.InvalidIcebergDeleteManifest;
            for (self.equality_ids[0..idx]) |previous| {
                if (previous == field_id) return error.InvalidIcebergDeleteManifest;
            }
        }
        for (self.equality_columns, 0..) |column, idx| {
            if (column.len == 0) return error.InvalidIcebergDeleteManifest;
            for (self.equality_columns[0..idx]) |previous| {
                if (std.mem.eql(u8, previous, column)) return error.InvalidIcebergDeleteManifest;
            }
        }
    }
};

pub const IcebergDeletePlan = struct {
    files: []IcebergDeleteFile,

    pub fn deinit(self: *IcebergDeletePlan, alloc: Allocator) void {
        for (self.files) |*file| file.deinit(alloc);
        if (self.files.len > 0) alloc.free(self.files);
        self.* = undefined;
    }

    pub fn activeFileCount(self: IcebergDeletePlan) usize {
        return self.files.len;
    }

    pub fn activePositionDeleteFileCount(self: IcebergDeletePlan) usize {
        var count: usize = 0;
        for (self.files) |file| {
            if (file.content == .position_deletes) count += 1;
        }
        return count;
    }

    pub fn activeEqualityDeleteFileCount(self: IcebergDeletePlan) usize {
        var count: usize = 0;
        for (self.files) |file| {
            if (file.content == .equality_deletes) count += 1;
        }
        return count;
    }

    pub fn validate(self: IcebergDeletePlan) !void {
        for (self.files) |file| try file.validate();
    }
};

pub const SnapshotWithDeletePlan = struct {
    catalog: ?*@import("lake_inventory_catalog.zig").Index = null,
    inventory: external_source.Inventory,
    delete_plan: IcebergDeletePlan = .{ .files = &.{} },
    /// File payloads belong to immutable manifest chunks; only the flat view
    /// and snapshot-qualified version strings are owned by this snapshot.
    file_leases: []@import("lake_decoded_cache.zig").Lease = &.{},

    pub fn deinit(self: *SnapshotWithDeletePlan, alloc: Allocator) void {
        if (self.catalog) |catalog| catalog.release();
        if (self.file_leases.len != 0) {
            for (self.inventory.files) |file| alloc.free(file.version_id);
            alloc.free(self.inventory.files);
            self.inventory.files = &.{};
        }
        self.inventory.deinit(alloc);
        for (self.file_leases) |lease| lease.release();
        if (self.file_leases.len != 0) alloc.free(self.file_leases);
        self.delete_plan.deinit(alloc);
        self.* = undefined;
    }
};

pub const PositionDeleteRowRefsReadRequest = struct {
    reader: lake_parquet_rowgroup.ObjectRangeReader,
    client: ?object_storage.ObjectStorage = null,
    cache: ?*lake_parquet_rowgroup.ObjectRangeCache = null,
    data_inventory: external_source.Inventory,
    delete_plan: IcebergDeletePlan,
    coalesce_options: lake_range_io.CoalesceOptions = .{},
    footer_probe_bytes: u64 = 64 * 1024,
    materialization_limits: lake_parquet_rowgroup.MaterializationLimits = .{},
    application_limits: DeleteApplicationLimits = .{},
};

pub const DeleteApplicationLimits = struct {
    max_batches: usize = 1_000_000,
    max_scanned_rows: u64 = 100_000_000,
    max_deleted_rows: usize = 10_000_000,

    pub fn validate(self: DeleteApplicationLimits) !void {
        if (self.max_batches == 0 or self.max_scanned_rows == 0 or self.max_deleted_rows == 0) {
            return error.InvalidIcebergDeleteApplicationLimits;
        }
    }
};

const DeleteApplicationBudget = struct {
    limits: DeleteApplicationLimits,
    batches: usize = 0,
    scanned_rows: u64 = 0,
    deleted_rows: usize = 0,

    fn admitBatch(self: *DeleteApplicationBudget, row_count: usize) !void {
        self.batches = std.math.add(usize, self.batches, 1) catch return error.IcebergDeleteApplicationTooLarge;
        if (self.batches > self.limits.max_batches) return error.IcebergDeleteApplicationTooLarge;
        self.scanned_rows = std.math.add(u64, self.scanned_rows, row_count) catch return error.IcebergDeleteApplicationTooLarge;
        if (self.scanned_rows > self.limits.max_scanned_rows) return error.IcebergDeleteApplicationTooLarge;
    }

    fn admitDeletedRow(self: *DeleteApplicationBudget) !void {
        self.deleted_rows = std.math.add(usize, self.deleted_rows, 1) catch return error.IcebergDeleteApplicationTooLarge;
        if (self.deleted_rows > self.limits.max_deleted_rows) return error.IcebergDeleteApplicationTooLarge;
    }
};

pub const DeleteRowRefsReadRequest = PositionDeleteRowRefsReadRequest;

pub fn readSnapshotInventoryAlloc(
    alloc: Allocator,
    request: SnapshotReadRequest,
) !external_source.Inventory {
    try request.validate();
    var client = request.client;
    client.allocator = alloc;

    const metadata_bytes = try readFullObjectAlloc(alloc, &client, request.cache, request.metadata_uri, .iceberg_metadata, null, request.limits.metadata_object_bytes);
    defer alloc.free(metadata_bytes);
    if (try emptyInventoryAlloc(alloc, request, metadata_bytes)) |inventory| return inventory;
    var metadata_plan = try iceberg_metadata.parseMetadataPlanAlloc(
        alloc,
        request.metadata_uri,
        metadata_bytes,
        request.requested_snapshot_id,
    );
    defer metadata_plan.deinit(alloc);

    const current_snapshot = metadata_plan.currentSnapshot();
    var manifest_list_pin = try readSnapshotManifestListAlloc(alloc, request, current_snapshot.manifest_list_uri, metadata_bytes);
    defer manifest_list_pin.close(alloc);
    const manifest_list = manifest_list_pin.value;

    const decoded_manifests = try alloc.alloc(iceberg_inventory.DecodedManifest, manifest_list.entries.len);
    defer alloc.free(decoded_manifests);
    var initialized: usize = 0;
    defer {
        for (decoded_manifests[0..initialized]) |*decoded| {
            decoded.manifest.deinit(alloc);
        }
    }

    for (manifest_list.entries) |manifest_entry| {
        switch (manifest_entry.content) {
            .data => {
                const manifest_bytes = try readFullObjectAlloc(
                    alloc,
                    &client,
                    request.cache,
                    manifest_entry.manifest_path,
                    .iceberg_metadata,
                    manifest_entry.manifest_length,
                    request.limits.manifest_object_bytes,
                );
                defer alloc.free(manifest_bytes);
                decoded_manifests[initialized] = .{
                    .manifest_path = manifest_entry.manifest_path,
                    .manifest = try iceberg_avro.parseDataManifestAlloc(alloc, manifest_bytes),
                };
                initialized += 1;
            },
            .deletes => {
                const active_deletes = try readDeleteManifestHasActiveDeletesAlloc(
                    alloc,
                    &client,
                    request.cache,
                    manifest_entry,
                    request.limits.manifest_object_bytes,
                );
                if (active_deletes) return error.UnsupportedIcebergDeletes;
            },
        }
    }

    return try iceberg_inventory.planInventoryFromSnapshotManifestsAlloc(alloc, .{
        .source_id = request.source_id,
        .metadata_plan = metadata_plan,
        .manifest_list = manifest_list,
        .data_manifests = decoded_manifests[0..initialized],
    });
}

fn emptyInventoryAlloc(alloc: Allocator, request: SnapshotReadRequest, bytes: []const u8) !?external_source.Inventory {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidIcebergMetadata;
    const root = parsed.value.object;
    if (root.get("snapshots")) |snapshots| {
        if (snapshots != .array) return error.InvalidIcebergMetadata;
        if (snapshots.array.items.len != 0) return null;
    }
    if (root.get("current-snapshot-id")) |snapshot| {
        if (snapshot != .null and (snapshot != .integer or snapshot.integer != -1)) return null;
    }
    if (request.requested_snapshot_id != null) return error.IcebergSnapshotMismatch;
    const version = root.get("format-version") orelse return error.InvalidIcebergMetadata;
    if (version != .integer or (version.integer != 1 and version.integer != 2)) return error.UnsupportedIcebergMetadataVersion;
    const location = root.get("location") orelse return error.InvalidIcebergMetadata;
    const uuid = root.get("table-uuid") orelse return error.InvalidIcebergMetadata;
    if (location != .string or uuid != .string or location.string.len == 0 or uuid.string.len == 0) return error.InvalidIcebergMetadata;
    var detected = try @import("lake_schema.zig").icebergSchema(alloc, bytes, null);
    defer detected.deinit();
    const source_id = try alloc.dupe(u8, request.source_id);
    errdefer alloc.free(source_id);
    const uri = try alloc.dupe(u8, location.string);
    errdefer alloc.free(uri);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    const snapshot_id = try std.fmt.allocPrint(alloc, "empty:{s}:{s}", .{ uuid.string, std.fmt.bytesToHex(digest, .lower) });
    errdefer alloc.free(snapshot_id);
    const fingerprint = try alloc.dupe(u8, detected.fingerprint);
    errdefer alloc.free(fingerprint);
    return .{ .format = .iceberg, .source_id = source_id, .source_uri = uri, .snapshot_id = snapshot_id, .schema_fingerprint = fingerprint, .files = try alloc.alloc(external_source.FileEntry, 0) };
}

/// Read the selected snapshot identity without discovering data manifests.
/// A caller may use this only with an independently authenticated file proof.
pub fn snapshotHeaderAlloc(a: Allocator, request: SnapshotReadRequest, bytes: []const u8) !external_source.Inventory {
    try request.validate();
    if (bytes.len == 0 or bytes.len > request.limits.metadata_object_bytes) return error.IcebergMetadataObjectTooLarge;
    try request.context.ensureActive();
    if (try emptyInventoryAlloc(a, request, bytes)) |empty| return empty;
    var plan = try iceberg_metadata.parseMetadataPlanAlloc(a, request.metadata_uri, bytes, request.requested_snapshot_id);
    defer plan.deinit(a);
    const source = try a.dupe(u8, request.source_id);
    errdefer a.free(source);
    const uri = try a.dupe(u8, plan.location);
    errdefer a.free(uri);
    const snapshot = try a.dupe(u8, plan.current_snapshot_id);
    errdefer a.free(snapshot);
    return .{ .format = .iceberg, .source_id = source, .source_uri = uri, .snapshot_id = snapshot, .schema_fingerprint = try a.dupe(u8, plan.schema_fingerprint), .files = &.{} };
}
/// Delete applicability stays fresh even when data-file discovery is deferred.
/// Read the manifest list and delete manifests; data manifests remain unopened.
pub fn deletePlanFromMetadataAlloc(a: Allocator, request: SnapshotReadRequest, bytes: []const u8) !IcebergDeletePlan {
    try request.validate();
    if (bytes.len == 0 or bytes.len > request.limits.metadata_object_bytes) return error.IcebergMetadataObjectTooLarge;
    try request.context.ensureActive();
    if (try emptyInventoryAlloc(a, request, bytes)) |empty_| {
        var empty = empty_;
        empty.deinit(a);
        return .{ .files = &.{} };
    }
    var plan = try iceberg_metadata.parseMetadataPlanAlloc(a, request.metadata_uri, bytes, request.requested_snapshot_id);
    defer plan.deinit(a);
    var list_pin = try readSnapshotManifestListAlloc(a, request, plan.currentSnapshot().manifest_list_uri, bytes);
    defer list_pin.close(a);
    const list = list_pin.value;
    var files: std.ArrayList(IcebergDeleteFile) = .empty;
    errdefer {
        deinitDeleteFileItems(a, files.items);
        files.deinit(a);
    }
    for (list.entries) |entry| if (entry.content == .deletes) {
        try request.context.ensureActive();
        var manifest = try readManifest(a, request, entry);
        defer manifest.close(a);
        try appendActiveDeleteFilesFromManifestAlloc(a, &files, entry, manifest.value, plan);
    };
    const result: IcebergDeletePlan = .{ .files = try files.toOwnedSlice(a) };
    errdefer {
        var owned = result;
        owned.deinit(a);
    }
    try result.validate();
    return result;
}

pub fn readSnapshotInventoryAndDeletePlanAlloc(
    alloc: Allocator,
    request: SnapshotReadRequest,
) !SnapshotWithDeletePlan {
    try request.validate();
    var client = request.client;
    client.allocator = alloc;

    const metadata_bytes = try readFullObjectAlloc(alloc, &client, request.cache, request.metadata_uri, .iceberg_metadata, null, request.limits.metadata_object_bytes);
    defer alloc.free(metadata_bytes);
    return planSnapshotInventoryAndDeletePlanFromMetadataAlloc(alloc, request, metadata_bytes);
}

const Manifest = struct {
    value: iceberg_avro.DataManifest,
    lease: ?@import("lake_decoded_cache.zig").Lease = null,
    fn close(self: *@This(), a: Allocator) void {
        if (self.lease) |lease| lease.release() else self.value.deinit(a);
    }
};
fn readManifest(a: Allocator, request: SnapshotReadRequest, entry: iceberg_avro.ManifestListEntry) !Manifest {
    if (entry.manifest_length == 0 or entry.manifest_length > request.limits.manifest_object_bytes) return error.IcebergMetadataObjectTooLarge;
    const Loader = struct {
        request: SnapshotReadRequest,
        entry: iceberg_avro.ManifestListEntry,
        fn load(raw: *anyopaque, item: *@import("lake_decoded_cache.zig").Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const alloc = item.budget.allocator();
            var client = self.request.client;
            client.allocator = alloc;
            const bytes = try readFullObjectAlloc(alloc, &client, self.request.cache, self.entry.manifest_path, if (self.entry.content == .data) .iceberg_metadata else .iceberg_delete_metadata, self.entry.manifest_length, self.request.limits.manifest_object_bytes);
            defer alloc.free(bytes);
            const decoded = try iceberg_avro.parseDataManifestAlloc(alloc, bytes);
            item.payload = .{ .iceberg_manifest = decoded };
        }
    };
    if (request.manifests) |cache| {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("immutable-iceberg-manifest-v1");
        hash.update(&request.manifest_scope);
        @import("lake_prepared_deletes.zig").Prepared.hashObjectVersion(&hash, entry.manifest_path, "", "");
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, entry.manifest_length, .big);
        hash.update(&length);
        var loader: Loader = .{ .request = request, .entry = entry };
        const lease = cache.acquire(hash.finalResult(), 64 * 1024 * 1024, request.context, .{ .ptr = &loader, .load = Loader.load }) catch |err| switch (err) {
            error.OutOfMemory, error.SqlMemoryLimitExceeded => return readManifest(a, no_cache: {
                var fallback = request;
                fallback.manifests = null;
                break :no_cache fallback;
            }, entry),
            else => return err,
        };
        return .{ .value = lease.item.payload.iceberg_manifest, .lease = lease };
    }
    var client = request.client;
    client.allocator = a;
    const bytes = try readFullObjectAlloc(a, &client, request.cache, entry.manifest_path, if (entry.content == .data) .iceberg_metadata else .iceberg_delete_metadata, entry.manifest_length, request.limits.manifest_object_bytes);
    defer a.free(bytes);
    return .{ .value = try iceberg_avro.parseDataManifestAlloc(a, bytes) };
}

/// One pinned metadata object governs inventory, deletes and schema selection.
/// Callers that also bind fields/partitions reuse these exact bytes rather than
/// independently reopening a metadata URI during source admission.
pub fn planSnapshotInventoryAndDeletePlanFromMetadataAlloc(
    alloc: Allocator,
    request: SnapshotReadRequest,
    metadata_bytes: []const u8,
) !SnapshotWithDeletePlan {
    try request.validate();
    if (metadata_bytes.len == 0 or metadata_bytes.len > request.limits.metadata_object_bytes) return error.IcebergMetadataObjectTooLarge;
    if (try emptyInventoryAlloc(alloc, request, metadata_bytes)) |inventory| return .{ .inventory = inventory, .delete_plan = .{ .files = &.{} } };
    var metadata_plan = try iceberg_metadata.parseMetadataPlanAlloc(
        alloc,
        request.metadata_uri,
        metadata_bytes,
        request.requested_snapshot_id,
    );
    defer metadata_plan.deinit(alloc);

    const current_snapshot = metadata_plan.currentSnapshot();
    var manifest_list_pin = try readSnapshotManifestListAlloc(alloc, request, current_snapshot.manifest_list_uri, metadata_bytes);
    defer manifest_list_pin.close(alloc);
    const manifest_list = manifest_list_pin.value;

    if (request.inventory_chunks != null) return planSharedChunks(alloc, request, metadata_plan, manifest_list);

    const decoded_manifests = try alloc.alloc(iceberg_inventory.DecodedManifest, manifest_list.entries.len);
    defer alloc.free(decoded_manifests);
    const retained = try alloc.alloc(Manifest, manifest_list.entries.len);
    defer alloc.free(retained);
    var retained_count: usize = 0;
    defer for (retained[0..retained_count]) |*manifest| manifest.close(alloc);
    var initialized: usize = 0;

    var delete_files = std.ArrayListUnmanaged(IcebergDeleteFile).empty;
    defer delete_files.deinit(alloc);
    errdefer deinitDeleteFileItems(alloc, delete_files.items);

    for (manifest_list.entries) |manifest_entry| {
        try request.context.ensureActive();
        retained[retained_count] = try readManifest(alloc, request, manifest_entry);
        const manifest = retained[retained_count].value;
        retained_count += 1;
        switch (manifest_entry.content) {
            .data => {
                decoded_manifests[initialized] = .{ .manifest_path = manifest_entry.manifest_path, .manifest = manifest };
                initialized += 1;
            },
            .deletes => try appendActiveDeleteFilesFromManifestAlloc(alloc, &delete_files, manifest_entry, manifest, metadata_plan),
        }
    }

    var inventory = try planInventoryFromDecodedDataManifestsAllowingDeletesAlloc(
        alloc,
        request.source_id,
        metadata_plan,
        manifest_list,
        decoded_manifests[0..initialized],
    );
    errdefer inventory.deinit(alloc);

    const files = try delete_files.toOwnedSlice(alloc);
    var delete_plan = IcebergDeletePlan{ .files = files };
    errdefer delete_plan.deinit(alloc);
    try delete_plan.validate();

    return .{
        .inventory = inventory,
        .delete_plan = delete_plan,
    };
}

pub fn readSnapshotDeletePlanAlloc(
    alloc: Allocator,
    request: SnapshotReadRequest,
) !IcebergDeletePlan {
    try request.validate();
    var client = request.client;
    client.allocator = alloc;

    const metadata_bytes = try readFullObjectAlloc(alloc, &client, request.cache, request.metadata_uri, .iceberg_metadata, null, request.limits.metadata_object_bytes);
    defer alloc.free(metadata_bytes);
    var metadata_plan = try iceberg_metadata.parseMetadataPlanAlloc(
        alloc,
        request.metadata_uri,
        metadata_bytes,
        request.requested_snapshot_id,
    );
    defer metadata_plan.deinit(alloc);

    const current_snapshot = metadata_plan.currentSnapshot();
    var manifest_list_pin = try readSnapshotManifestListAlloc(alloc, request, current_snapshot.manifest_list_uri, metadata_bytes);
    defer manifest_list_pin.close(alloc);
    const manifest_list = manifest_list_pin.value;

    var delete_files = std.ArrayListUnmanaged(IcebergDeleteFile).empty;
    defer delete_files.deinit(alloc);
    errdefer deinitDeleteFileItems(alloc, delete_files.items);

    for (manifest_list.entries) |manifest_entry| {
        if (manifest_entry.content != .deletes) continue;
        const manifest_bytes = try readFullObjectAlloc(
            alloc,
            &client,
            request.cache,
            manifest_entry.manifest_path,
            .iceberg_delete_metadata,
            manifest_entry.manifest_length,
            request.limits.manifest_object_bytes,
        );
        defer alloc.free(manifest_bytes);

        var delete_manifest = try iceberg_avro.parseDataManifestAlloc(alloc, manifest_bytes);
        defer delete_manifest.deinit(alloc);
        try appendActiveDeleteFilesFromManifestAlloc(alloc, &delete_files, manifest_entry, delete_manifest, metadata_plan);
    }

    const files = try delete_files.toOwnedSlice(alloc);
    var plan = IcebergDeletePlan{ .files = files };
    errdefer plan.deinit(alloc);
    try plan.validate();
    return plan;
}

pub fn readPositionDeleteRowRefsAlloc(
    alloc: Allocator,
    request: PositionDeleteRowRefsReadRequest,
) ![]rowsource.RowRef {
    try request.data_inventory.validate();
    if (request.data_inventory.format != .iceberg) return error.InvalidIcebergPositionDeleteInventory;
    try request.delete_plan.validate();
    try request.application_limits.validate();
    try request.materialization_limits.validate();
    var budget = DeleteApplicationBudget{ .limits = request.application_limits };
    var out = std.ArrayListUnmanaged(rowsource.RowRef).empty;
    errdefer out.deinit(alloc);
    try appendPositionDeleteRowRefsAlloc(alloc, request, &budget, &out);
    out.shrinkRetainingCapacity(sortAndDeduplicateExternalRowRefs(out.items));
    return try out.toOwnedSlice(alloc);
}

fn appendPositionDeleteRowRefsAlloc(
    alloc: Allocator,
    request: PositionDeleteRowRefsReadRequest,
    budget: *DeleteApplicationBudget,
    out: *std.ArrayListUnmanaged(rowsource.RowRef),
) !void {
    if (request.delete_plan.activePositionDeleteFileCount() == 0) return;
    const columns = [_][]const u8{ "file_path", "pos" };

    for (request.delete_plan.files) |delete_file| {
        if (delete_file.content != .position_deletes) continue;
        var delete_inventory = try singleDeleteFileInventoryAlloc(
            alloc,
            request.data_inventory,
            delete_file,
            request.client,
            "iceberg-position-delete",
        );
        defer delete_inventory.deinit(alloc);
        var discovered = if (request.cache) |cache|
            try lake_parquet_rowgroup.discoverSupportedI64ObjectRangeRowGroupsFromCachedFootersAlloc(
                alloc,
                request.reader,
                cache,
                delete_inventory,
                &columns,
                request.footer_probe_bytes,
            )
        else
            try lake_parquet_rowgroup.discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
                alloc,
                request.reader,
                delete_inventory,
                &columns,
                request.footer_probe_bytes,
            );
        defer discovered.deinit(alloc);

        var source = if (request.cache) |cache|
            try lake_parquet_rowgroup.ObjectRangeRowGroupSource.initWithCacheAndCoalesceOptions(
                request.reader,
                cache,
                discovered.inventory,
                discovered.row_group_plan.row_groups,
                request.coalesce_options,
            )
        else
            try lake_parquet_rowgroup.ObjectRangeRowGroupSource.initWithCoalesceOptions(
                request.reader,
                discovered.inventory,
                discovered.row_group_plan.row_groups,
                request.coalesce_options,
            );
        defer source.deinit(alloc);
        source.materialization_limits = request.materialization_limits;
        const row_source = source.rowSource();
        while (try row_source.next(alloc)) |batch| {
            try budget.admitBatch(batch.rowCount());
            for (0..batch.rowCount()) |row_idx| {
                const delete_row = try positionDeleteRowFromBatch(batch, row_idx);
                const data_file = lake_iceberg_deletes.fileForDeletePath(request.data_inventory, delete_row.data_file_path) orelse continue;
                if (!try positionDeleteAppliesToFile(data_file, delete_file)) continue;
                const row_ref = try lake_iceberg_deletes.positionDeleteRowToRowRef(request.data_inventory, delete_row);
                try budget.admitDeletedRow();
                try out.append(alloc, row_ref);
            }
        }
    }
}

pub fn readDeleteRowRefsAlloc(
    alloc: Allocator,
    request: DeleteRowRefsReadRequest,
) ![]rowsource.RowRef {
    try request.data_inventory.validate();
    if (request.data_inventory.format != .iceberg) return error.InvalidIcebergPositionDeleteInventory;
    try request.delete_plan.validate();
    try request.application_limits.validate();
    try request.materialization_limits.validate();

    var budget = DeleteApplicationBudget{ .limits = request.application_limits };
    var out = std.ArrayListUnmanaged(rowsource.RowRef).empty;
    errdefer out.deinit(alloc);

    try appendPositionDeleteRowRefsAlloc(alloc, request, &budget, &out);
    try appendEqualityDeleteRowRefsAlloc(alloc, request, &budget, &out);

    out.shrinkRetainingCapacity(sortAndDeduplicateExternalRowRefs(out.items));
    return try out.toOwnedSlice(alloc);
}

/// Equality identity belongs to the Iceberg field ID, independent of the
/// physical name in each data/delete file. Normalize only the owned metadata;
/// offsets still point to the original physical chunks.
pub fn discoverEqualityColumnsAlloc(a: Allocator, request: DeleteRowRefsReadRequest, inventory: external_source.Inventory, ids: []const i32, names: []const []const u8) !lake_parquet_rowgroup.DiscoveredObjectRangeRowGroupPlan {
    const metadata = @import("lake_parquet_metadata.zig");
    const footers = try a.alloc(metadata.FileFooter, inventory.files.len);
    defer a.free(footers);
    var initialized: usize = 0;
    defer for (footers[0..initialized]) |*entry| entry.footer.deinit(a);
    for (inventory.files, footers) |file, *entry| {
        entry.* = .{ .file_id = file.file_id, .footer = try @import("lake_schema.zig").readFooter(a, request.reader, file) };
        initialized += 1;
        const physical_names = try a.alloc([]const u8, ids.len);
        defer a.free(physical_names);
        for (ids, names, physical_names) |id, name, *selected| {
            var physical: ?[]const u8 = null;
            var has_ids = false;
            for (entry.footer.schema_columns) |leaf| {
                has_ids = has_ids or leaf.field_id != null;
                if (leaf.field_id == id) {
                    if (physical != null) return error.InvalidParquetMetadata;
                    physical = leaf.column_id;
                }
            }
            selected.* = physical orelse if (has_ids) return error.UnsupportedIcebergSchemaEvolution else name;
        }
        for (entry.footer.row_groups) |*group| for (group.column_chunks) |*chunk| {
            // Resolve against the original name once, including crossed renames.
            for (physical_names, names) |physical, logical| {
                if (!std.mem.eql(u8, chunk.column_id, physical)) continue;
                const replacement = try a.dupe(u8, logical);
                a.free(chunk.column_id);
                chunk.column_id = replacement;
                break;
            }
        };
    }
    var enriched = try metadata.enrichInventoryFilesWithFootersAlloc(a, inventory, footers);
    errdefer enriched.deinit(a);
    const plan = try lake_parquet_rowgroup.planSupportedI64ObjectRangeRowGroupsAlloc(a, enriched, names);
    return .{ .inventory = enriched, .row_group_plan = plan };
}

fn appendEqualityDeleteRowRefsAlloc(
    alloc: Allocator,
    request: DeleteRowRefsReadRequest,
    budget: *DeleteApplicationBudget,
    out: *std.ArrayListUnmanaged(rowsource.RowRef),
) !void {
    if (request.delete_plan.activeEqualityDeleteFileCount() == 0) return;
    // Equality identity must remain lossless regardless of a caller's legacy
    // row-delivery representation. Fixed-scale decimal text also normalizes
    // INT32, INT64 and binary encodings without floating-point conversion.
    var materialization_limits = request.materialization_limits;
    materialization_limits.decimal_representation = .exact_string;
    const processed = try alloc.alloc(bool, request.delete_plan.files.len);
    defer alloc.free(processed);
    @memset(processed, false);

    for (request.delete_plan.files, 0..) |group_file, group_idx| {
        if (processed[group_idx] or group_file.content != .equality_deletes) continue;
        if (group_file.equality_columns.len == 0) return error.UnsupportedIcebergDeletes;
        const equality_columns: []const []const u8 = group_file.equality_columns;

        // Build one delete-key index for every file that shares an ordered
        // equality-field set. The base data is then scanned and keyed once.
        var delete_keys = std.StringHashMapUnmanaged(std.ArrayListUnmanaged(usize)).empty;
        defer {
            var iter = delete_keys.iterator();
            while (iter.next()) |entry| {
                alloc.free(entry.key_ptr.*);
                entry.value_ptr.deinit(alloc);
            }
            delete_keys.deinit(alloc);
        }
        var stored_key_bytes: usize = 0;

        for (request.delete_plan.files, 0..) |delete_file, delete_idx| {
            if (processed[delete_idx] or delete_file.content != .equality_deletes) continue;
            if (!equalityColumnSetsEqual(equality_columns, delete_file.equality_columns)) continue;
            processed[delete_idx] = true;

            var delete_inventory = try equalityDeleteFileInventoryAlloc(alloc, request.data_inventory, delete_file, request.client);
            defer delete_inventory.deinit(alloc);
            var discovered_delete = try discoverEqualityColumnsAlloc(alloc, request, delete_inventory, group_file.equality_ids, equality_columns);
            defer discovered_delete.deinit(alloc);
            var delete_source = if (request.cache) |cache|
                try lake_parquet_rowgroup.ObjectRangeRowGroupSource.initWithCacheAndCoalesceOptions(
                    request.reader,
                    cache,
                    discovered_delete.inventory,
                    discovered_delete.row_group_plan.row_groups,
                    request.coalesce_options,
                )
            else
                try lake_parquet_rowgroup.ObjectRangeRowGroupSource.initWithCoalesceOptions(
                    request.reader,
                    discovered_delete.inventory,
                    discovered_delete.row_group_plan.row_groups,
                    request.coalesce_options,
                );
            defer delete_source.deinit(alloc);
            delete_source.materialization_limits = materialization_limits;
            const delete_row_source = delete_source.rowSource();
            while (try delete_row_source.next(alloc)) |batch| {
                try budget.admitBatch(batch.rowCount());
                for (0..batch.rowCount()) |row_idx| {
                    const key = try lake_iceberg_deletes.equalityKeyFromBatchRowAlloc(alloc, batch, row_idx, equality_columns);
                    if (delete_keys.getPtr(key)) |file_indexes| {
                        alloc.free(key);
                        if (file_indexes.items.len == 0 or file_indexes.items[file_indexes.items.len - 1] != delete_idx) {
                            stored_key_bytes = try lake_iceberg_deletes.admitEqualityDeleteStorage(
                                stored_key_bytes,
                                @sizeOf(usize),
                            );
                            try file_indexes.append(alloc, delete_idx);
                        }
                        continue;
                    }

                    const next_storage = lake_iceberg_deletes.admitEqualityDeleteKeyStorage(
                        stored_key_bytes,
                        key.len,
                        1,
                    ) catch |err| {
                        alloc.free(key);
                        return err;
                    };
                    const entry = delete_keys.getOrPut(alloc, key) catch |err| {
                        alloc.free(key);
                        return err;
                    };
                    std.debug.assert(!entry.found_existing);
                    entry.value_ptr.* = .empty;
                    stored_key_bytes = next_storage;
                    try entry.value_ptr.append(alloc, delete_idx);
                }
            }
        }
        if (delete_keys.count() == 0) continue;

        var discovered_data = try discoverEqualityColumnsAlloc(alloc, request, request.data_inventory, group_file.equality_ids, equality_columns);
        defer discovered_data.deinit(alloc);
        const data_inventory = discovered_data.inventory;

        var data_row_group_plan = try lake_parquet_rowgroup.planSupportedI64ObjectRangeRowGroupsAlloc(
            alloc,
            data_inventory,
            equality_columns,
        );
        defer data_row_group_plan.deinit(alloc);
        var data_source = if (request.cache) |cache|
            try lake_parquet_rowgroup.ObjectRangeRowGroupSource.initWithCacheAndCoalesceOptions(
                request.reader,
                cache,
                data_inventory,
                data_row_group_plan.row_groups,
                request.coalesce_options,
            )
        else
            try lake_parquet_rowgroup.ObjectRangeRowGroupSource.initWithCoalesceOptions(
                request.reader,
                data_inventory,
                data_row_group_plan.row_groups,
                request.coalesce_options,
            );
        defer data_source.deinit(alloc);
        data_source.materialization_limits = materialization_limits;
        const data_row_source = data_source.rowSource();
        while (try data_row_source.next(alloc)) |batch| {
            try budget.admitBatch(batch.rowCount());
            for (0..batch.rowCount()) |row_idx| {
                const key = try lake_iceberg_deletes.equalityKeyFromBatchRowAlloc(alloc, batch, row_idx, equality_columns);
                defer alloc.free(key);
                const file_indexes = delete_keys.get(key) orelse continue;
                const stable_ref = try rebindRowRefToInventory(request.data_inventory, batch.rowRef(row_idx));
                for (file_indexes.items) |delete_idx| {
                    if (!try equalityDeleteAppliesToRowRef(
                        request.data_inventory,
                        request.delete_plan.files[delete_idx],
                        stable_ref,
                    )) continue;
                    try budget.admitDeletedRow();
                    try out.append(alloc, stable_ref);
                    break;
                }
            }
        }
    }
}

fn equalityColumnSetsEqual(left: []const []const u8, right: []const []const u8) bool {
    if (left.len != right.len) return false;
    for (left, right) |left_column, right_column| {
        if (!std.mem.eql(u8, left_column, right_column)) return false;
    }
    return true;
}

const decoded_cache = @import("lake_decoded_cache.zig");
/// The chunk key binds manifest bytes plus every inheritance input. Source
/// headers and selected-snapshot strings stay outside reusable file payloads.
fn inventoryChunkKey(request: SnapshotReadRequest, entry: iceberg_avro.ManifestListEntry, format: u8) ![32]u8 {
    const key_bytes = try std.json.Stringify.valueAlloc(std.heap.page_allocator, .{ .format = "iceberg-inventory-chunk-v1", .scope = request.manifest_scope, .table_format = format, .entry = entry }, .{});
    defer std.heap.page_allocator.free(key_bytes);
    var key: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(key_bytes, &key, .{});
    return key;
}
fn acquireInventoryChunk(request: SnapshotReadRequest, entry: iceberg_avro.ManifestListEntry, format: u8) anyerror!decoded_cache.Lease {
    const key = try inventoryChunkKey(request, entry, format);
    const Loader = struct {
        request: SnapshotReadRequest,
        entry: iceberg_avro.ManifestListEntry,
        format: u8,
        fn load(raw: *anyopaque, item: *decoded_cache.Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const a = item.budget.allocator();
            var manifest = try readManifest(a, self.request, self.entry);
            defer manifest.close(a);
            try validateDataManifestSummary(self.entry, manifest.value);
            const entries = try a.alloc(iceberg_avro.DataFileEntry, manifest.value.entries.len);
            defer a.free(entries);
            for (manifest.value.entries, entries) |input, *out| {
                out.* = try iceberg_inventory.resolveManifestEntry(input, self.entry, self.format);
                out.partition_spec_id = self.entry.partition_spec_id;
            }
            const decoded = try iceberg_inventory.planInventoryFromDataFilesAlloc(a, .{ .source_id = "chunk", .source_uri = "chunk", .snapshot_id = "manifest-chunk", .schema_fingerprint = "chunk", .data_files = entries });
            item.payload = .{ .iceberg_chunk = decoded };
        }
    };
    var loader: Loader = .{ .request = request, .entry = entry, .format = format };
    const cache = request.inventory_chunks.?;
    return cache.acquire(key, 64 * 1024 * 1024, request.context, .{ .ptr = &loader, .load = Loader.load }) catch |err| switch (err) {
        error.OutOfMemory, error.SqlMemoryLimitExceeded => private: {
            const lease = try cache.create(256 * 1024 * 1024);
            errdefer lease.release();
            try Loader.load(&loader, lease.item);
            break :private lease;
        },
        else => return err,
    };
}
fn planSharedChunks(a: Allocator, request: SnapshotReadRequest, metadata: iceberg_metadata.Plan, list: iceberg_avro.ManifestList) !SnapshotWithDeletePlan {
    const scheduler = @import("../../sql/parallel_scheduler.zig");
    const catalog_api = @import("lake_inventory_catalog.zig");
    var scope_hash = std.crypto.hash.sha2.Sha256.init(.{});
    scope_hash.update(&request.manifest_scope);
    @import("lake_prepared_deletes.zig").Prepared.hashObjectVersion(&scope_hash, request.source_id, metadata.location, "iceberg-file-catalog-v1");
    const catalog_key = scope_hash.finalResult();
    const prior = if (request.catalogs) |cache| cache.get(catalog_key) else null;
    defer if (prior) |value| value.release();
    var chunks: std.ArrayList(catalog_api.Chunk) = .empty;
    defer chunks.deinit(a);
    var leases: std.ArrayList(decoded_cache.Lease) = .empty;
    defer leases.deinit(a);
    var moved = false;
    var pinned_bytes: usize = 0;
    defer if (!moved) for (leases.items) |lease| lease.release();
    var deletes: std.ArrayList(IcebergDeleteFile) = .empty;
    defer deletes.deinit(a);
    errdefer deinitDeleteFileItems(a, deletes.items);
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    defer seen.deinit(a);
    var offset: usize = 0;
    while (offset < list.entries.len) {
        const count = @min(3, list.entries.len - offset);
        var tasks: [3]?scheduler.Task(anyerror!decoded_cache.Lease) = @splat(null);
        var ready: [3]?decoded_cache.Lease = @splat(null);
        var keys: [3][32]u8 = undefined;
        defer {
            for (&tasks) |*task| if (task.*) |pending| {
                var running = pending;
                if (running.cancel(request.context.io.?)) |lease| lease.release() else |_| {}
            };
            for (ready) |lease| if (lease) |held| held.release();
        }
        for (list.entries[offset..][0..count], 0..) |entry, i| {
            try request.context.ensureActive();
            const unique = try seen.getOrPut(a, entry.manifest_path);
            if (unique.found_existing) return error.DuplicateIcebergManifest;
            if (entry.content == .deletes) {
                var manifest = try readManifest(a, request, entry);
                defer manifest.close(a);
                try appendActiveDeleteFilesFromManifestAlloc(a, &deletes, entry, manifest.value, metadata);
            } else {
                keys[i] = try inventoryChunkKey(request, entry, metadata.format_version);
                ready[i] = if (prior) |value| value.acquireChunk(keys[i]) else null;
                if (ready[i] == null) {
                    if (request.context.io) |io| tasks[i] = scheduler.global().submitIoTransient(io, 16 * 1024 * 1024, acquireInventoryChunk, .{ request, entry, metadata.format_version });
                    if (tasks[i] == null) ready[i] = try acquireInventoryChunk(request, entry, metadata.format_version);
                }
            }
        }
        for (0..count) |i| {
            if (tasks[i]) |pending| {
                var running = pending;
                tasks[i] = null;
                ready[i] = try running.await(request.context.io.?);
            }
            try request.context.ensureActive();
            if (ready[i]) |lease| {
                pinned_bytes = try std.math.add(usize, pinned_bytes, lease.item.budget.live);
                if (pinned_bytes > 256 * 1024 * 1024) return error.SqlMemoryLimitExceeded;
                try leases.append(a, lease);
                ready[i] = null;
                try chunks.append(a, .{ .key = keys[i], .lease = lease });
            }
        }
        offset += count;
    }
    if (request.catalogs) |cache| {
        const catalog = cache.build(catalog_key, prior, chunks.items, request.context) catch |err| switch (err) {
            error.OutOfMemory => null,
            else => return err,
        };
        if (catalog) |index| {
            errdefer index.release();
            var inventory: external_source.Inventory = .{ .format = .iceberg, .source_id = &.{}, .source_uri = &.{}, .snapshot_id = &.{}, .schema_fingerprint = &.{}, .files = &.{} };
            errdefer inventory.deinit(a);
            inventory.source_id = try a.dupe(u8, request.source_id);
            inventory.source_uri = try a.dupe(u8, metadata.location);
            inventory.snapshot_id = try a.dupe(u8, metadata.current_snapshot_id);
            inventory.schema_fingerprint = try a.dupe(u8, metadata.schema_fingerprint);
            var delete_plan: IcebergDeletePlan = .{ .files = try deletes.toOwnedSlice(a) };
            errdefer delete_plan.deinit(a);
            try delete_plan.validate();
            return .{ .catalog = index, .inventory = inventory, .delete_plan = delete_plan };
        }
    }
    // Each manifest's files are already ordered. Merge immutable views rather
    // than resolving, cloning metrics/partitions, and sorting every file again.
    const Head = struct { chunk: usize, position: usize, files: []const external_source.FileEntry };
    const Order = struct {
        fn less(_: void, l: Head, r: Head) std.math.Order {
            return std.mem.order(u8, l.files[l.position].file_id, r.files[r.position].file_id);
        }
    };
    var queue: std.PriorityQueue(Head, void, Order.less) = .initContext({});
    defer queue.deinit(a);
    var total: usize = 0;
    for (leases.items, 0..) |lease, i| {
        const files = lease.item.payload.iceberg_chunk.files;
        total = try std.math.add(usize, total, files.len);
        if (files.len != 0) try queue.push(a, .{ .chunk = i, .position = 0, .files = files });
    }
    var inventory: external_source.Inventory = .{ .format = .iceberg, .source_id = &.{}, .source_uri = &.{}, .snapshot_id = &.{}, .schema_fingerprint = &.{}, .files = &.{} };
    var initialized: usize = 0;
    errdefer {
        for (inventory.files[0..initialized]) |file| a.free(file.version_id);
        a.free(inventory.files);
        inventory.files = &.{};
        inventory.deinit(a);
    }
    inventory.source_id = try a.dupe(u8, request.source_id);
    inventory.source_uri = try a.dupe(u8, metadata.location);
    inventory.snapshot_id = try a.dupe(u8, metadata.current_snapshot_id);
    inventory.schema_fingerprint = try a.dupe(u8, metadata.schema_fingerprint);
    inventory.files = try a.alloc(external_source.FileEntry, total);
    while (queue.pop()) |head| {
        var file = head.files[head.position];
        if (initialized != 0 and std.mem.eql(u8, inventory.files[initialized - 1].file_id, file.file_id)) return error.InvalidExternalSourceInventory;
        const marker = "iceberg:v1:snapshot=manifest-chunk";
        if (!std.mem.startsWith(u8, file.version_id, marker)) return error.InvalidIcebergInventory;
        file.version_id = try std.fmt.allocPrint(a, "iceberg:v1:snapshot={s}{s}", .{ metadata.current_snapshot_id, file.version_id[marker.len..] });
        inventory.files[initialized] = file;
        initialized += 1;
        if (head.position + 1 < head.files.len) {
            var next = head;
            next.position += 1;
            try queue.push(a, next);
        }
    }
    var delete_plan: IcebergDeletePlan = .{ .files = try deletes.toOwnedSlice(a) };
    errdefer delete_plan.deinit(a);
    try delete_plan.validate();
    const owned_leases = try leases.toOwnedSlice(a);
    moved = true;
    return .{ .inventory = inventory, .delete_plan = delete_plan, .file_leases = owned_leases };
}

fn planInventoryFromDecodedDataManifestsAllowingDeletesAlloc(
    alloc: Allocator,
    source_id: []const u8,
    metadata_plan: iceberg_metadata.Plan,
    manifest_list: iceberg_avro.ManifestList,
    data_manifests: []const iceberg_inventory.DecodedManifest,
) !external_source.Inventory {
    // Snapshot assembly stays linear in manifests and entries. Reused manifests
    // retain decoded buffers independently of this freshly selected snapshot.
    var by_path: std.StringHashMapUnmanaged(iceberg_inventory.DecodedManifest) = .empty;
    defer by_path.deinit(alloc);
    for (data_manifests) |decoded| {
        const entry = try by_path.getOrPut(alloc, decoded.manifest_path);
        if (entry.found_existing) return error.DuplicateIcebergManifest;
        entry.value_ptr.* = decoded;
    }
    var total_entries: usize = 0;
    for (manifest_list.entries) |manifest_entry| {
        if (manifest_entry.content != .data) continue;
        const decoded = (by_path.get(manifest_entry.manifest_path) orelse return error.MissingIcebergManifest);
        try validateDataManifestSummary(manifest_entry, decoded.manifest);
        total_entries += decoded.manifest.entries.len;
    }

    const data_files = try alloc.alloc(iceberg_avro.DataFileEntry, total_entries);
    defer alloc.free(data_files);
    var next_file: usize = 0;
    for (manifest_list.entries) |manifest_entry| {
        if (manifest_entry.content != .data) continue;
        const decoded = (by_path.get(manifest_entry.manifest_path) orelse return error.MissingIcebergManifest);
        for (decoded.manifest.entries) |entry| {
            data_files[next_file] = try iceberg_inventory.resolveManifestEntry(entry, manifest_entry, metadata_plan.format_version);
            data_files[next_file].partition_spec_id = manifest_entry.partition_spec_id;
            next_file += 1;
        }
    }

    return try iceberg_inventory.planInventoryFromDataFilesAlloc(alloc, .{
        .source_id = source_id,
        .source_uri = metadata_plan.location,
        .snapshot_id = metadata_plan.current_snapshot_id,
        .schema_fingerprint = metadata_plan.schema_fingerprint,
        .data_files = data_files,
    });
}

fn decodedManifestForPath(
    decoded_manifests: []const iceberg_inventory.DecodedManifest,
    manifest_path: []const u8,
) !iceberg_inventory.DecodedManifest {
    var found: ?iceberg_inventory.DecodedManifest = null;
    for (decoded_manifests) |decoded| {
        if (!std.mem.eql(u8, decoded.manifest_path, manifest_path)) continue;
        if (found != null) return error.DuplicateIcebergManifest;
        found = decoded;
    }
    return found orelse error.MissingIcebergManifest;
}

fn validateDataManifestSummary(
    manifest_entry: iceberg_avro.ManifestListEntry,
    manifest: iceberg_avro.DataManifest,
) !void {
    if (!hasManifestSummary(manifest_entry)) return;

    var added_files: u32 = 0;
    var existing_files: u32 = 0;
    var deleted_files: u32 = 0;
    var added_rows: u64 = 0;
    var existing_rows: u64 = 0;
    var deleted_rows: u64 = 0;
    for (manifest.entries) |entry| {
        if (entry.content != .data) return error.InvalidIcebergDataManifest;
        switch (entry.status) {
            .added => {
                added_files += 1;
                added_rows += entry.record_count;
            },
            .existing => {
                existing_files += 1;
                existing_rows += entry.record_count;
            },
            .deleted => {
                deleted_files += 1;
                deleted_rows += entry.record_count;
            },
        }
    }

    if (added_files != manifest_entry.added_files_count) return error.IcebergManifestSummaryMismatch;
    if (existing_files != manifest_entry.existing_files_count) return error.IcebergManifestSummaryMismatch;
    if (deleted_files != manifest_entry.deleted_files_count) return error.IcebergManifestSummaryMismatch;
    if (added_rows != manifest_entry.added_rows_count) return error.IcebergManifestSummaryMismatch;
    if (existing_rows != manifest_entry.existing_rows_count) return error.IcebergManifestSummaryMismatch;
    if (deleted_rows != manifest_entry.deleted_rows_count) return error.IcebergManifestSummaryMismatch;
}

fn equalityDeleteFileInventoryAlloc(
    alloc: Allocator,
    data_inventory: external_source.Inventory,
    delete_file: IcebergDeleteFile,
    maybe_client: ?object_storage.ObjectStorage,
) !external_source.Inventory {
    return try singleDeleteFileInventoryAlloc(
        alloc,
        data_inventory,
        delete_file,
        maybe_client,
        "iceberg-equality-delete",
    );
}

pub fn singleDeleteFileInventoryAlloc(
    alloc: Allocator,
    data_inventory: external_source.Inventory,
    delete_file: IcebergDeleteFile,
    maybe_client: ?object_storage.ObjectStorage,
    kind: []const u8,
) !external_source.Inventory {
    const files = try alloc.alloc(external_source.FileEntry, 1);
    errdefer alloc.free(files);
    var initialized = false;
    errdefer if (initialized) files[0].deinit(alloc);

    files[0] = try deleteFileEntryAlloc(alloc, data_inventory, delete_file, maybe_client, kind);
    initialized = true;

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, data_inventory.source_id),
        .source_uri = try alloc.dupe(u8, data_inventory.source_uri),
        .snapshot_id = try alloc.dupe(u8, data_inventory.snapshot_id),
        .schema_fingerprint = if (delete_file.content == .equality_deletes)
            try equalityDeleteSchemaFingerprintAlloc(alloc, delete_file.equality_columns)
        else
            try alloc.dupe(u8, "iceberg-position-delete:v1:file_path-pos"),
        .files = files,
    };
    errdefer inventory.deinit(alloc);
    try inventory.validate();
    return inventory;
}

fn deleteFileEntryAlloc(
    alloc: Allocator,
    data_inventory: external_source.Inventory,
    delete_file: IcebergDeleteFile,
    maybe_client: ?object_storage.ObjectStorage,
    kind: []const u8,
) !external_source.FileEntry {
    const file_id = try alloc.dupe(u8, delete_file.file_path);
    errdefer alloc.free(file_id);
    const object_uri = try alloc.dupe(u8, delete_file.file_path);
    errdefer alloc.free(object_uri);
    var etag: []u8 = &.{};
    errdefer if (etag.len > 0) alloc.free(etag);
    var version_id: []u8 = &.{};
    errdefer if (version_id.len > 0) alloc.free(version_id);

    if (maybe_client) |source_client| {
        var client = source_client;
        client.allocator = alloc;
        const location = try lake_range_io.objectLocationForUri(delete_file.file_path);
        var meta = try client.statObject(location.bucket, location.key);
        defer meta.deinit(alloc);
        if (meta.content_length != delete_file.file_size_in_bytes) return error.IcebergManifestLengthMismatch;
        if (meta.etag) |value| etag = try alloc.dupe(u8, value);
        if (meta.version_id) |value| version_id = try alloc.dupe(u8, value);
        if (etag.len == 0 and version_id.len == 0) {
            version_id = try std.fmt.allocPrint(
                alloc,
                "object-stat:v1:uri={s}:len={d}",
                .{ delete_file.file_path, meta.content_length },
            );
        }
    } else {
        version_id = try std.fmt.allocPrint(
            alloc,
            "{s}:v1:snapshot={s}:data-seq={d}:file-seq={d}:path={s}",
            .{ kind, data_inventory.snapshot_id, delete_file.data_sequence_number, delete_file.file_sequence_number, delete_file.file_path },
        );
    }

    return .{
        .file_id = file_id,
        .object_uri = object_uri,
        .etag = etag,
        .version_id = version_id,
        .byte_len = delete_file.file_size_in_bytes,
        .row_count = delete_file.record_count,
        .row_groups = &.{},
    };
}

fn equalityDeleteSchemaFingerprintAlloc(alloc: Allocator, columns: []const []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "iceberg-equality-delete:v1");
    for (columns) |column| {
        try out.append(alloc, ':');
        try out.appendSlice(alloc, column);
    }
    return try out.toOwnedSlice(alloc);
}

fn inventoryHasRowGroupMetadata(inventory: external_source.Inventory) bool {
    for (inventory.files) |file| {
        if (file.row_groups.len != 0) return true;
    }
    return false;
}

fn rebindRowRefToInventory(inventory: external_source.Inventory, row_ref: rowsource.RowRef) !rowsource.RowRef {
    const external = switch (row_ref) {
        .external => |external| external,
        else => return row_ref,
    };
    const file = inventory.fileById(external.file_id) orelse return error.ExternalSourceFileNotFound;
    return .{ .external = .{
        .source_id = inventory.source_id,
        .snapshot_id = inventory.snapshot_id,
        .identity_version = inventory.row_identity_version,
        .file_id = file.file_id,
        .row_group_ordinal = external.row_group_ordinal,
        .row_ordinal = external.row_ordinal,
    } };
}

pub fn equalityDeleteAppliesToRowRef(
    inventory: external_source.Inventory,
    delete_file: IcebergDeleteFile,
    row_ref: rowsource.RowRef,
) !bool {
    const external = switch (row_ref) {
        .external => |external| external,
        else => return false,
    };
    const file = inventory.fileById(external.file_id) orelse return error.ExternalSourceFileNotFound;
    return equalityDeleteAppliesToFile(file, delete_file);
}

pub fn equalityDeleteAppliesToFile(file: external_source.FileEntry, delete_file: IcebergDeleteFile) !bool {
    const data_sequence = file.data_sequence_number orelse try icebergDataSequenceFromFileVersion(file.version_id);
    if (data_sequence >= delete_file.data_sequence_number) return false;
    // An unpartitioned delete spec is global. Partitioned deletes must match
    // both spec identity and the complete partition tuple.
    if (delete_file.partition_field_count == 0) return true;
    const file_partition_spec_id = file.partition_spec_id orelse
        return error.UnsupportedIcebergPartitionDeleteScope;
    if (file_partition_spec_id != delete_file.partition_spec_id) return false;
    if (file.partition_field_count != delete_file.partition_field_count) {
        return error.UnsupportedIcebergPartitionDeleteScope;
    }
    if (file.partition_values.len != file.partition_field_count or
        delete_file.partition_values.len != delete_file.partition_field_count)
    {
        return error.UnsupportedIcebergPartitionDeleteScope;
    }
    return partitionValuesEqual(file.partition_values, delete_file.partition_values);
}

pub fn positionDeleteRowFromBatch(batch: rowsource.ColumnBatch, row_idx: usize) !lake_iceberg_deletes.PositionDeleteRow {
    if (row_idx >= batch.rowCount()) return error.ExternalSourceRowOutOfBounds;
    const path_column = batch.findColumn("file_path") orelse return error.IcebergPositionDeleteColumnNotFound;
    const position_column = batch.findColumn("pos") orelse return error.IcebergPositionDeleteColumnNotFound;
    if (path_column.nulls.isNull(row_idx) or position_column.nulls.isNull(row_idx)) return error.InvalidIcebergPositionDelete;
    const path = switch (path_column.values) {
        .bytes => |values| values[row_idx],
        .dictionary_bytes => |values| values.at(row_idx),
        else => return error.UnsupportedIcebergPositionDeleteColumn,
    };
    const position = switch (position_column.values) {
        .i64 => |values| values[row_idx],
        else => return error.UnsupportedIcebergPositionDeleteColumn,
    };
    if (position < 0) return error.InvalidIcebergPositionDelete;
    return .{ .data_file_path = path, .row_position = @intCast(position) };
}

pub fn positionDeleteAppliesToFile(file: external_source.FileEntry, delete_file: IcebergDeleteFile) !bool {
    const data_sequence = file.data_sequence_number orelse return error.UnsupportedIcebergDeletes;
    if (data_sequence > delete_file.data_sequence_number) return false;
    const data_spec_id = file.partition_spec_id orelse return error.UnsupportedIcebergPartitionDeleteScope;
    if (data_spec_id != delete_file.partition_spec_id) return false;
    if (file.partition_field_count != delete_file.partition_field_count) return false;
    if (file.partition_field_count == 0) return true;
    if (file.partition_values.len != file.partition_field_count or
        delete_file.partition_values.len != delete_file.partition_field_count)
    {
        return error.UnsupportedIcebergPartitionDeleteScope;
    }
    return partitionValuesEqual(file.partition_values, delete_file.partition_values);
}

fn sortAndDeduplicateExternalRowRefs(refs: []rowsource.RowRef) usize {
    stable_sort.sort(rowsource.RowRef, refs, {}, externalRowRefLessThan);
    if (refs.len == 0) return 0;
    var out: usize = 1;
    for (refs[1..]) |row_ref| {
        if (rowRefsEqual(refs[out - 1], row_ref)) continue;
        refs[out] = row_ref;
        out += 1;
    }
    return out;
}

pub fn externalRowRefLessThan(_: void, left_ref: rowsource.RowRef, right_ref: rowsource.RowRef) bool {
    const left = switch (left_ref) {
        .external => |value| value,
        else => return false,
    };
    const right = switch (right_ref) {
        .external => |value| value,
        else => return false,
    };
    const source_order = std.mem.order(u8, left.source_id, right.source_id);
    if (source_order != .eq) return source_order == .lt;
    const snapshot_order = std.mem.order(u8, left.snapshot_id, right.snapshot_id);
    if (snapshot_order != .eq) return snapshot_order == .lt;
    const file_order = std.mem.order(u8, left.file_id, right.file_id);
    if (file_order != .eq) return file_order == .lt;
    if (left.row_group_ordinal != right.row_group_ordinal) return left.row_group_ordinal < right.row_group_ordinal;
    return left.row_ordinal < right.row_ordinal;
}

fn partitionValuesEqual(
    left: []const external_source.PartitionValue,
    right: []const external_source.PartitionValue,
) bool {
    if (left.len != right.len) return false;
    for (left) |left_value| {
        var matched = false;
        for (right) |right_value| {
            if (!std.mem.eql(u8, left_value.column_id, right_value.column_id)) continue;
            if (!std.mem.eql(u8, left_value.string_value, right_value.string_value)) return false;
            matched = true;
            break;
        }
        if (!matched) return false;
    }
    return true;
}

fn icebergDataSequenceFromFileVersion(version_id: []const u8) !i64 {
    const marker = "data_seq=";
    const start = std.mem.indexOf(u8, version_id, marker) orelse return error.UnsupportedIcebergDeletes;
    const value_start = start + marker.len;
    var value_end = value_start;
    while (value_end < version_id.len and version_id[value_end] != ':') : (value_end += 1) {}
    if (value_end == value_start) return error.UnsupportedIcebergDeletes;
    return try std.fmt.parseInt(i64, version_id[value_start..value_end], 10);
}

fn rowRefsEqual(a: rowsource.RowRef, b: rowsource.RowRef) bool {
    return switch (a) {
        .external => |left| switch (b) {
            .external => |right| std.mem.eql(u8, left.source_id, right.source_id) and
                std.mem.eql(u8, left.snapshot_id, right.snapshot_id) and
                std.mem.eql(u8, left.file_id, right.file_id) and
                left.row_group_ordinal == right.row_group_ordinal and
                left.row_ordinal == right.row_ordinal,
            else => false,
        },
        .serverless => |left| switch (b) {
            .serverless => |right| std.mem.eql(u8, left.fragment_id, right.fragment_id) and left.row_ordinal == right.row_ordinal,
            else => false,
        },
        .relational_key => |left| switch (b) {
            .relational_key => |right| std.mem.eql(u8, left, right),
            else => false,
        },
    };
}

fn readDeleteManifestHasActiveDeletesAlloc(
    alloc: Allocator,
    client: *object_storage.ObjectStorage,
    cache: ?*lake_parquet_rowgroup.ObjectRangeCache,
    manifest_entry: iceberg_avro.ManifestListEntry,
    max_object_bytes: u64,
) !bool {
    const manifest_bytes = try readFullObjectAlloc(
        alloc,
        client,
        cache,
        manifest_entry.manifest_path,
        .iceberg_delete_metadata,
        manifest_entry.manifest_length,
        max_object_bytes,
    );
    defer alloc.free(manifest_bytes);

    var delete_manifest = try iceberg_avro.parseDataManifestAlloc(alloc, manifest_bytes);
    defer delete_manifest.deinit(alloc);
    return try validateDeleteManifestAndHasActiveDeletes(manifest_entry, delete_manifest);
}

fn appendActiveDeleteFilesFromManifestAlloc(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(IcebergDeleteFile),
    manifest_entry: iceberg_avro.ManifestListEntry,
    manifest: iceberg_avro.DataManifest,
    metadata_plan: iceberg_metadata.Plan,
) !void {
    var added_files: u32 = 0;
    var existing_files: u32 = 0;
    var deleted_files: u32 = 0;
    var added_rows: u64 = 0;
    var existing_rows: u64 = 0;
    var deleted_rows: u64 = 0;

    for (manifest.entries) |entry| {
        const resolved_entry = try iceberg_inventory.resolveManifestEntry(entry, manifest_entry, metadata_plan.format_version);
        switch (entry.content) {
            .data => return error.InvalidIcebergDeleteManifest,
            .position_deletes, .equality_deletes => {},
        }
        switch (entry.status) {
            .added => {
                added_files += 1;
                added_rows += entry.record_count;
                try appendDeleteFileFromEntryAlloc(alloc, out, manifest_entry.partition_spec_id, resolved_entry, metadata_plan);
            },
            .existing => {
                existing_files += 1;
                existing_rows += entry.record_count;
                try appendDeleteFileFromEntryAlloc(alloc, out, manifest_entry.partition_spec_id, resolved_entry, metadata_plan);
            },
            .deleted => {
                deleted_files += 1;
                deleted_rows += entry.record_count;
            },
        }
    }

    if (!hasManifestSummary(manifest_entry)) return;
    if (added_files != manifest_entry.added_files_count) return error.IcebergManifestSummaryMismatch;
    if (existing_files != manifest_entry.existing_files_count) return error.IcebergManifestSummaryMismatch;
    if (deleted_files != manifest_entry.deleted_files_count) return error.IcebergManifestSummaryMismatch;
    if (added_rows != manifest_entry.added_rows_count) return error.IcebergManifestSummaryMismatch;
    if (existing_rows != manifest_entry.existing_rows_count) return error.IcebergManifestSummaryMismatch;
    if (deleted_rows != manifest_entry.deleted_rows_count) return error.IcebergManifestSummaryMismatch;
}

fn appendDeleteFileFromEntryAlloc(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(IcebergDeleteFile),
    partition_spec_id: i32,
    entry: iceberg_avro.DataFileEntry,
    metadata_plan: iceberg_metadata.Plan,
) !void {
    const file_path = try alloc.dupe(u8, entry.file_path);
    errdefer alloc.free(file_path);
    const file_format = try alloc.dupe(u8, entry.file_format);
    errdefer alloc.free(file_format);
    const equality_ids = try cloneI32SliceAlloc(alloc, entry.equality_ids);
    errdefer if (equality_ids.len > 0) alloc.free(equality_ids);
    const equality_columns = try cloneEqualityColumnNamesAlloc(alloc, entry.equality_ids, metadata_plan);
    errdefer freeEqualityColumnNames(alloc, equality_columns);
    const partition_values = try cloneIcebergPartitionValuesAlloc(alloc, entry.partition_values);
    errdefer freePartitionValues(alloc, partition_values);

    const delete_file = IcebergDeleteFile{
        .content = entry.content,
        .file_path = file_path,
        .file_format = file_format,
        .snapshot_id = entry.snapshot_id.?,
        .data_sequence_number = entry.data_sequence_number.?,
        .file_sequence_number = entry.file_sequence_number.?,
        .partition_spec_id = partition_spec_id,
        .partition_field_count = entry.partition_field_count,
        .partition_values = partition_values,
        .equality_ids = equality_ids,
        .equality_columns = equality_columns,
        .record_count = entry.record_count,
        .file_size_in_bytes = entry.file_size_in_bytes,
    };
    try delete_file.validate();
    try out.append(alloc, delete_file);
}

fn cloneI32SliceAlloc(alloc: Allocator, source: []const i32) ![]i32 {
    if (source.len == 0) return &.{};
    return try alloc.dupe(i32, source);
}

fn cloneIcebergPartitionValuesAlloc(
    alloc: Allocator,
    source: []const iceberg_avro.PartitionValue,
) ![]external_source.PartitionValue {
    if (source.len == 0) return &.{};
    const out = try alloc.alloc(external_source.PartitionValue, source.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer for (out[0..initialized]) |*partition| partition.deinit(alloc);
    for (source, 0..) |partition, idx| {
        const column_id = try alloc.dupe(u8, partition.column_id);
        errdefer alloc.free(column_id);
        out[idx] = .{
            .column_id = column_id,
            .string_value = try alloc.dupe(u8, partition.string_value),
        };
        initialized += 1;
    }
    return out;
}

fn freePartitionValues(alloc: Allocator, values: []external_source.PartitionValue) void {
    for (values) |*value| value.deinit(alloc);
    if (values.len > 0) alloc.free(values);
}

fn cloneEqualityColumnNamesAlloc(
    alloc: Allocator,
    equality_ids: []const i32,
    metadata_plan: iceberg_metadata.Plan,
) ![][]u8 {
    if (equality_ids.len == 0 or metadata_plan.schema_fields.len == 0) return &.{};
    const columns = try alloc.alloc([]u8, equality_ids.len);
    errdefer alloc.free(columns);
    var initialized: usize = 0;
    errdefer {
        for (columns[0..initialized]) |column| alloc.free(column);
    }
    for (equality_ids, 0..) |field_id, idx| {
        const column_name = metadata_plan.fieldNameForId(field_id) orelse return error.UnsupportedIcebergDeletes;
        columns[idx] = try alloc.dupe(u8, column_name);
        initialized += 1;
    }
    return columns;
}

fn freeEqualityColumnNames(alloc: Allocator, columns: [][]u8) void {
    for (columns) |column| alloc.free(column);
    if (columns.len > 0) alloc.free(columns);
}

fn deinitDeleteFileItems(alloc: Allocator, files: []IcebergDeleteFile) void {
    for (files) |*file| file.deinit(alloc);
}

fn validateDeleteManifestAndHasActiveDeletes(
    manifest_entry: iceberg_avro.ManifestListEntry,
    manifest: iceberg_avro.DataManifest,
) !bool {
    var added_files: u32 = 0;
    var existing_files: u32 = 0;
    var deleted_files: u32 = 0;
    var added_rows: u64 = 0;
    var existing_rows: u64 = 0;
    var deleted_rows: u64 = 0;
    for (manifest.entries) |entry| {
        switch (entry.content) {
            .data => return error.InvalidIcebergDeleteManifest,
            .position_deletes, .equality_deletes => {},
        }
        switch (entry.status) {
            .added => {
                added_files += 1;
                added_rows += entry.record_count;
            },
            .existing => {
                existing_files += 1;
                existing_rows += entry.record_count;
            },
            .deleted => {
                deleted_files += 1;
                deleted_rows += entry.record_count;
            },
        }
    }
    const has_active_deletes = added_files != 0 or existing_files != 0 or added_rows != 0 or existing_rows != 0;
    if (!hasManifestSummary(manifest_entry)) return has_active_deletes;
    if (added_files != manifest_entry.added_files_count) return error.IcebergManifestSummaryMismatch;
    if (existing_files != manifest_entry.existing_files_count) return error.IcebergManifestSummaryMismatch;
    if (deleted_files != manifest_entry.deleted_files_count) return error.IcebergManifestSummaryMismatch;
    if (added_rows != manifest_entry.added_rows_count) return error.IcebergManifestSummaryMismatch;
    if (existing_rows != manifest_entry.existing_rows_count) return error.IcebergManifestSummaryMismatch;
    if (deleted_rows != manifest_entry.deleted_rows_count) return error.IcebergManifestSummaryMismatch;
    return has_active_deletes;
}

fn hasManifestSummary(manifest_entry: iceberg_avro.ManifestListEntry) bool {
    return manifest_entry.added_files_count != 0 or
        manifest_entry.existing_files_count != 0 or
        manifest_entry.deleted_files_count != 0 or
        manifest_entry.added_rows_count != 0 or
        manifest_entry.existing_rows_count != 0 or
        manifest_entry.deleted_rows_count != 0;
}

// Immutable manifest lists belong to an admitted metadata image. Cache their
// authenticated parsed lists before HEAD/range setup, scoped by credentials and the
// complete metadata image. Mutable sources continue to revalidate remotely.
const CachedManifestList = struct {
    allocator: Allocator,
    byte_len: usize,
    value: iceberg_avro.ManifestList,
    fn destroy(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const a = self.allocator;
        self.value.deinit(a);
        a.destroy(self);
    }
};
const ManifestListLoader = struct {
    request: SnapshotReadRequest,
    uri: []const u8,
    fn load(raw: *anyopaque, item: *@import("lake_decoded_cache.zig").Item) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const a = item.budget.allocator();
        const value = try a.create(CachedManifestList);
        errdefer a.destroy(value);
        var client = self.request.client;
        client.allocator = a;
        const bytes = try readFullObjectAlloc(a, &client, self.request.cache, self.uri, .iceberg_metadata, null, self.request.limits.manifest_list_object_bytes);
        defer a.free(bytes);
        value.* = .{ .allocator = a, .byte_len = bytes.len, .value = try iceberg_avro.parseManifestListAlloc(a, bytes) };
        item.payload = .{ .extension = value };
        item.extension_deinit = CachedManifestList.destroy;
    }
};
const ManifestListPin = struct {
    value: iceberg_avro.ManifestList,
    lease: ?decoded_cache.Lease = null,
    fn close(self: *@This(), a: Allocator) void {
        if (self.lease) |lease| lease.release() else self.value.deinit(a);
        self.* = undefined;
    }
};
fn readSnapshotManifestListAlloc(a: Allocator, request: SnapshotReadRequest, uri: []const u8, metadata: []const u8) !ManifestListPin {
    try request.context.ensureActive();
    const cache = request.manifests orelse {
        var client = request.client;
        client.allocator = a;
        const bytes = try readFullObjectAlloc(a, &client, request.cache, uri, .iceberg_metadata, null, request.limits.manifest_list_object_bytes);
        defer a.free(bytes);
        return .{ .value = try iceberg_avro.parseManifestListAlloc(a, bytes) };
    };
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("immutable-iceberg-manifest-list-v1");
    hash.update(&request.manifest_scope);
    @import("lake_prepared_deletes.zig").Prepared.hashObjectVersion(&hash, uri, metadata, request.metadata_uri);
    var loader: ManifestListLoader = .{ .request = request, .uri = uri };
    const lease = cache.acquire(hash.finalResult(), 64 * 1024 * 1024, request.context, .{ .ptr = &loader, .load = ManifestListLoader.load }) catch |err| switch (err) {
        error.OutOfMemory, error.SqlMemoryLimitExceeded => {
            var fallback = request;
            fallback.manifests = null;
            return readSnapshotManifestListAlloc(a, fallback, uri, metadata);
        },
        else => return err,
    };
    errdefer lease.release();
    const value: *const CachedManifestList = @ptrCast(@alignCast(lease.item.payload.extension));
    if (value.byte_len > request.limits.manifest_list_object_bytes) return error.IcebergMetadataObjectTooLarge;
    // Keep the parsed immutable list pinned through the caller's traversal;
    // warm queries neither revalidate remotely nor decode/copy the whole list.
    return .{ .value = value.value, .lease = lease };
}

pub fn readFullObjectAlloc(
    alloc: Allocator,
    client: *object_storage.ObjectStorage,
    cache: ?*lake_parquet_rowgroup.ObjectRangeCache,
    uri: []const u8,
    purpose: lake_range_io.RangePurpose,
    expected_byte_len: ?u64,
    max_object_bytes: u64,
) ![]u8 {
    const location = try lake_range_io.objectLocationForUri(uri);
    var meta = try client.statObject(location.bucket, location.key);
    defer meta.deinit(alloc);
    if (meta.content_length == 0 or meta.content_length > max_object_bytes) {
        return error.IcebergMetadataObjectTooLarge;
    }
    if (expected_byte_len) |expected| {
        if (meta.content_length != expected) return error.IcebergManifestLengthMismatch;
    }
    const version = try objectVersionForMetadataAlloc(alloc, meta, uri);
    defer {
        if (version.etag.len > 0) alloc.free(@constCast(version.etag));
        if (version.version_id.len > 0) alloc.free(@constCast(version.version_id));
    }
    const object = try lake_range_io.objectRefForIcebergUri(uri, meta.content_length, version);
    const read = switch (purpose) {
        .iceberg_metadata => try lake_range_io.planIcebergManifestListRead(object),
        .iceberg_delete_metadata => try lake_range_io.planIcebergManifestRead(object, .deletes),
        else => return error.InvalidIcebergSnapshotRead,
    };
    return try readMaybeCachedIcebergRangeAlloc(alloc, client.*, cache, read);
}

fn readMaybeCachedIcebergRangeAlloc(
    alloc: Allocator,
    client: object_storage.ObjectStorage,
    cache: ?*lake_parquet_rowgroup.ObjectRangeCache,
    read: lake_range_io.RangeRead,
) ![]u8 {
    var range_reader = lake_object_reader.ObjectStorageRangeReader.init(client);
    const parquet_reader = range_reader.parquetReader();
    if (cache) |range_cache| {
        return try range_cache.readAlloc(alloc, parquet_reader, read);
    }
    return try parquet_reader.readPlannedAlloc(alloc, read);
}

pub fn pinInventoryDataFileObjectVersions(
    alloc: Allocator,
    source_client: object_storage.ObjectStorage,
    inventory: *external_source.Inventory,
) !void {
    if (inventory.format != .iceberg) return error.InvalidIcebergSnapshotRead;
    var client = source_client;
    client.allocator = alloc;
    for (inventory.files) |*file| {
        const location = try lake_range_io.objectLocationForUri(file.object_uri);
        var meta = try client.statObject(location.bucket, location.key);
        defer meta.deinit(alloc);
        if (meta.content_length != file.byte_len) return error.IcebergManifestLengthMismatch;

        const etag: []u8 = if (meta.etag) |value| try alloc.dupe(u8, value) else &.{};
        errdefer if (etag.len > 0) alloc.free(etag);
        const version_id: []u8 = if (meta.version_id) |value| try alloc.dupe(u8, value) else if (etag.len == 0) blk: {
            break :blk try std.fmt.allocPrint(
                alloc,
                "object-stat:v1:uri={s}:len={d}",
                .{ file.object_uri, meta.content_length },
            );
        } else &.{};
        errdefer if (version_id.len > 0) alloc.free(version_id);

        if (file.etag.len > 0) alloc.free(file.etag);
        if (file.version_id.len > 0) alloc.free(file.version_id);
        file.etag = etag;
        file.version_id = version_id;
    }
    try inventory.validate();
}

fn objectVersionForMetadataAlloc(
    alloc: Allocator,
    meta: object_storage.ObjectMetadata,
    uri: []const u8,
) !lake_range_io.ObjectVersion {
    const etag = if (meta.etag) |etag| try alloc.dupe(u8, etag) else &.{};
    errdefer if (etag.len > 0) alloc.free(etag);
    const version_id = if (meta.version_id) |version_id| try alloc.dupe(u8, version_id) else if (etag.len == 0) blk: {
        break :blk try std.fmt.allocPrint(
            alloc,
            "object-stat:v1:uri={s}:len={d}",
            .{ uri, meta.content_length },
        );
    } else &.{};
    errdefer if (version_id.len > 0) alloc.free(version_id);
    const version = lake_range_io.ObjectVersion{
        .etag = etag,
        .version_id = version_id,
    };
    try version.validate();
    return version;
}

test "iceberg snapshot reader plans inventory from object storage metadata and manifests" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var data_manifest = try buildDataManifestFixture(alloc);
    defer data_manifest.deinit(alloc);
    var manifest_list = try buildManifestListFixture(alloc, data_manifest.items.len);
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var data_manifest_put = try client.putObject("bucket", "t/metadata/m-a.avro", data_manifest.items, .{});
    defer data_manifest_put.deinit(alloc);

    var inventory = try readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
    });
    defer inventory.deinit(alloc);

    try std.testing.expectEqual(external_source.Format.iceberg, inventory.format);
    try std.testing.expectEqualStrings("events", inventory.source_id);
    try std.testing.expectEqualStrings("s3://bucket/t", inventory.source_uri);
    try std.testing.expectEqualStrings("12", inventory.snapshot_id);
    try std.testing.expectEqualStrings("iceberg-schema:7", inventory.schema_fingerprint);
    try std.testing.expectEqual(@as(usize, 2), inventory.files.len);
    try std.testing.expectEqualStrings("s3://bucket/t/data/a.parquet", inventory.files[0].file_id);
    try std.testing.expectEqualStrings("s3://bucket/t/data/b.parquet", inventory.files[1].file_id);
}

test "iceberg snapshot reader rejects oversized metadata before fetching it" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "t/metadata/v1.metadata.json", "oversized", .{});
    defer put.deinit(alloc);

    try std.testing.expectError(error.IcebergMetadataObjectTooLarge, readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .limits = .{ .metadata_object_bytes = 4 },
    }));
}

test "iceberg snapshot reader reuses cached metadata and manifest ranges" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var data_manifest = try buildDataManifestFixture(alloc);
    defer data_manifest.deinit(alloc);
    var manifest_list = try buildManifestListFixture(alloc, data_manifest.items.len);
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var data_manifest_put = try client.putObject("bucket", "t/metadata/m-a.avro", data_manifest.items, .{});
    defer data_manifest_put.deinit(alloc);

    var cache = lake_parquet_rowgroup.ObjectRangeCache{};
    defer cache.deinit(alloc);

    var first = try readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
        .cache = &cache,
    });
    defer first.deinit(alloc);
    const first_stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 0), first_stats.hits);
    try std.testing.expectEqual(@as(usize, 3), first_stats.misses);
    try std.testing.expect(first_stats.stored_bytes > 0);
    try std.testing.expectEqual(@as(usize, 3), first_stats.lane(.metadata).misses);
    try std.testing.expect(first_stats.lane(.metadata).stored_bytes > 0);

    var second = try readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
        .cache = &cache,
    });
    defer second.deinit(alloc);
    const second_stats = cache.statsSnapshot();
    try std.testing.expectEqual(first_stats.misses, second_stats.misses);
    try std.testing.expectEqual(@as(usize, 3), second_stats.hits);
    try std.testing.expectEqual(@as(usize, 3), second_stats.lane(.metadata).hits);
    try std.testing.expectEqualStrings(first.snapshot_id, second.snapshot_id);
    try std.testing.expectEqual(first.files.len, second.files.len);
}

test "iceberg snapshot reader applies object range cache metadata lane admission" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var data_manifest = try buildDataManifestFixture(alloc);
    defer data_manifest.deinit(alloc);
    var manifest_list = try buildManifestListFixture(alloc, data_manifest.items.len);
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var data_manifest_put = try client.putObject("bucket", "t/metadata/m-a.avro", data_manifest.items, .{});
    defer data_manifest_put.deinit(alloc);

    var cache = lake_parquet_rowgroup.ObjectRangeCache{
        .policy = lake_parquet_rowgroup.ObjectRangeCachePolicy.withLaneLimit(.metadata, 1),
    };
    defer cache.deinit(alloc);

    var inventory = try readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
        .cache = &cache,
    });
    defer inventory.deinit(alloc);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 3), stats.misses);
    try std.testing.expectEqual(@as(usize, 3), stats.lane(.metadata).misses);
    try std.testing.expectEqual(@as(usize, 0), stats.stored_bytes);
    try std.testing.expect(stats.rejected_bytes >= testMetadataJson().len + manifest_list.items.len + data_manifest.items.len);
    try std.testing.expectEqual(stats.rejected_bytes, stats.lane(.metadata).rejected_bytes);
}

test "iceberg snapshot reader rejects corrupted cached metadata range lengths" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);

    var meta = try client.statObject("bucket", "t/metadata/v1.metadata.json");
    defer meta.deinit(alloc);
    const version = try objectVersionForMetadataAlloc(alloc, meta, "s3://bucket/t/metadata/v1.metadata.json");
    defer {
        if (version.etag.len > 0) alloc.free(@constCast(version.etag));
        if (version.version_id.len > 0) alloc.free(@constCast(version.version_id));
    }
    const object = try lake_range_io.objectRefForIcebergUri(
        "s3://bucket/t/metadata/v1.metadata.json",
        meta.content_length,
        version,
    );
    const read = try lake_range_io.planIcebergManifestListRead(object);

    var cache = lake_parquet_rowgroup.ObjectRangeCache{};
    defer cache.deinit(alloc);
    const cache_key = try read.cacheKeyAlloc(alloc);
    const corrupt_bytes = try alloc.dupe(u8, "{}");
    cache.entries.put(alloc, cache_key, .{
        .bytes = corrupt_bytes,
        .checksum = @as([std.crypto.hash.sha2.Sha256.digest_length]u8, @splat(0)),
    }) catch |err| {
        alloc.free(cache_key);
        alloc.free(corrupt_bytes);
        return err;
    };
    cache.stats.stored_bytes += corrupt_bytes.len;

    try std.testing.expectError(error.InvalidLakeRangeRead, readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
        .cache = &cache,
    }));
    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 0), stats.hits);
    try std.testing.expectEqual(@as(usize, 0), stats.misses);
}

test "iceberg snapshot reader rejects manifest length mismatches" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var data_manifest = try buildDataManifestFixture(alloc);
    defer data_manifest.deinit(alloc);
    var manifest_list = try buildManifestListFixture(alloc, data_manifest.items.len + 1);
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var data_manifest_put = try client.putObject("bucket", "t/metadata/m-a.avro", data_manifest.items, .{});
    defer data_manifest_put.deinit(alloc);

    try std.testing.expectError(error.IcebergManifestLengthMismatch, readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
    }));
}

test "iceberg snapshot reader reads delete manifest metadata before failing closed" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var delete_manifest = try buildDeleteManifestFixture(alloc);
    defer delete_manifest.deinit(alloc);
    var manifest_list = try buildDeleteManifestListFixture(alloc, delete_manifest.items.len);
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var delete_manifest_put = try client.putObject("bucket", "t/metadata/d-a.avro", delete_manifest.items, .{});
    defer delete_manifest_put.deinit(alloc);

    var cache = lake_parquet_rowgroup.ObjectRangeCache{};
    defer cache.deinit(alloc);

    try std.testing.expectError(error.UnsupportedIcebergDeletes, readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
        .cache = &cache,
    }));
    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 0), stats.hits);
    try std.testing.expectEqual(@as(usize, 3), stats.misses);
    try std.testing.expectEqual(@as(usize, 3), stats.lane(.metadata).misses);
    try std.testing.expect(stats.stored_bytes >= testMetadataJson().len + manifest_list.items.len + delete_manifest.items.len);
}

test "iceberg snapshot reader plans active delete files" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var delete_manifest = try buildDeleteManifestFixture(alloc);
    defer delete_manifest.deinit(alloc);
    var manifest_list = try buildDeleteManifestListFixture(alloc, delete_manifest.items.len);
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var delete_manifest_put = try client.putObject("bucket", "t/metadata/d-a.avro", delete_manifest.items, .{});
    defer delete_manifest_put.deinit(alloc);

    var plan = try readSnapshotDeletePlanAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
    });
    defer plan.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), plan.activeFileCount());
    try std.testing.expectEqual(@as(usize, 1), plan.activePositionDeleteFileCount());
    try std.testing.expectEqual(@as(usize, 0), plan.activeEqualityDeleteFileCount());
    try std.testing.expectEqual(iceberg_avro.DataFileContent.position_deletes, plan.files[0].content);
    try std.testing.expectEqualStrings("s3://bucket/t/deletes/pos-a.parquet", plan.files[0].file_path);
    try std.testing.expectEqualStrings("PARQUET", plan.files[0].file_format);
    try std.testing.expectEqual(@as(u64, 1), plan.files[0].record_count);
    try std.testing.expectEqual(@as(u64, 1024), plan.files[0].file_size_in_bytes);
}

test "iceberg snapshot reader plans equality delete files with equality ids" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJsonWithSchema(), .{});
    defer metadata_file.deinit(alloc);
    var delete_manifest = try buildEqualityDeleteManifestFixture(alloc);
    defer delete_manifest.deinit(alloc);
    var manifest_list = try buildDeleteManifestListFixture(alloc, delete_manifest.items.len);
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var delete_manifest_put = try client.putObject("bucket", "t/metadata/d-a.avro", delete_manifest.items, .{});
    defer delete_manifest_put.deinit(alloc);

    var plan = try readSnapshotDeletePlanAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
    });
    defer plan.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), plan.activeFileCount());
    try std.testing.expectEqual(@as(usize, 0), plan.activePositionDeleteFileCount());
    try std.testing.expectEqual(@as(usize, 1), plan.activeEqualityDeleteFileCount());
    try std.testing.expectEqual(iceberg_avro.DataFileContent.equality_deletes, plan.files[0].content);
    try std.testing.expectEqualStrings("s3://bucket/t/deletes/eq-a.parquet", plan.files[0].file_path);
    try std.testing.expectEqualStrings("PARQUET", plan.files[0].file_format);
    try std.testing.expectEqualSlices(i32, &[_]i32{ 1, 2 }, plan.files[0].equality_ids);
    try std.testing.expectEqual(@as(usize, 2), plan.files[0].equality_columns.len);
    try std.testing.expectEqualStrings("tenant_id", plan.files[0].equality_columns[0]);
    try std.testing.expectEqualStrings("amount", plan.files[0].equality_columns[1]);
    try std.testing.expectEqual(@as(u64, 1), plan.files[0].record_count);
    try std.testing.expectEqual(@as(u64, 1024), plan.files[0].file_size_in_bytes);
}

test "iceberg snapshot reader scans position delete parquet files into row refs" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    const data_file_path = "s3://bucket/t/data/a.parquet";
    const delete_file_path = "s3://bucket/t/deletes/pos-a.parquet";
    const pos_columns = [_]lake_parquet_rowgroup.TestPlainI64Column{.{
        .column_id = "pos",
        .values = &[_]i64{ 0, 2 },
    }};
    const file_path_columns = [_]lake_parquet_rowgroup.TestPlainByteArrayColumn{.{
        .column_id = "file_path",
        .values = &[_][]const u8{ data_file_path, data_file_path },
    }};
    const delete_object = try lake_parquet_rowgroup.buildTestPlainI64AndByteArrayParquetObjectAlloc(
        alloc,
        &pos_columns,
        &file_path_columns,
    );
    defer alloc.free(delete_object);
    var delete_put = try client.putObject("bucket", "t/deletes/pos-a.parquet", delete_object, .{});
    defer delete_put.deinit(alloc);

    var inventory = external_source.Inventory{
        .format = .iceberg,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/t"),
        .snapshot_id = try alloc.dupe(u8, "12"),
        .schema_fingerprint = try alloc.dupe(u8, "iceberg-schema:7"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, data_file_path),
        .object_uri = try alloc.dupe(u8, data_file_path),
        .version_id = try alloc.dupe(u8, "iceberg:v1:snapshot=12"),
        .byte_len = 4096,
        .row_count = 3,
        .data_sequence_number = 5,
        .partition_spec_id = 0,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{
            .{ .ordinal = 0, .row_count = 2 },
            .{ .ordinal = 1, .row_count = 1 },
        }),
    };

    var plan = IcebergDeletePlan{ .files = try alloc.alloc(IcebergDeleteFile, 1) };
    defer plan.deinit(alloc);
    plan.files[0] = .{
        .content = .position_deletes,
        .file_path = try alloc.dupe(u8, delete_file_path),
        .file_format = try alloc.dupe(u8, "PARQUET"),
        .snapshot_id = 12,
        .data_sequence_number = 42,
        .file_sequence_number = 43,
        .record_count = 2,
        .file_size_in_bytes = delete_object.len,
    };

    var range_reader = lake_object_reader.ObjectStorageRangeReader.init(client);
    try std.testing.expectError(error.IcebergDeleteApplicationTooLarge, readPositionDeleteRowRefsAlloc(alloc, .{
        .reader = range_reader.parquetReader(),
        .client = client,
        .data_inventory = inventory,
        .delete_plan = plan,
        .application_limits = .{ .max_deleted_rows = 1 },
    }));
    const refs = try readPositionDeleteRowRefsAlloc(alloc, .{
        .reader = range_reader.parquetReader(),
        .client = client,
        .data_inventory = inventory,
        .delete_plan = plan,
    });
    defer alloc.free(refs);

    try std.testing.expectEqual(@as(usize, 2), refs.len);
    try std.testing.expectEqualStrings("events", refs[0].external.source_id);
    try std.testing.expectEqualStrings("12", refs[0].external.snapshot_id);
    try std.testing.expectEqualStrings(data_file_path, refs[0].external.file_id);
    try std.testing.expectEqual(@as(u32, 0), refs[0].external.row_group_ordinal);
    try std.testing.expectEqual(@as(u64, 0), refs[0].external.row_ordinal);
    try std.testing.expectEqual(@as(u32, 1), refs[1].external.row_group_ordinal);
    try std.testing.expectEqual(@as(u64, 0), refs[1].external.row_ordinal);
}

test "iceberg position deletes enforce sequence and partition scope" {
    const partition_values = [_]external_source.PartitionValue{.{
        .column_id = @constCast("region"),
        .string_value = @constCast("west"),
    }};
    var file = external_source.FileEntry{
        .file_id = @constCast("data.parquet"),
        .object_uri = @constCast("s3://bucket/data.parquet"),
        .etag = @constCast("etag"),
        .byte_len = 1,
        .row_count = 1,
        .data_sequence_number = 7,
        .partition_spec_id = 3,
        .partition_field_count = 1,
        .partition_values = @constCast(&partition_values),
        .row_groups = @constCast(&[_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 1 }}),
    };
    var delete_file = IcebergDeleteFile{
        .content = .position_deletes,
        .file_path = @constCast("delete.parquet"),
        .file_format = @constCast("PARQUET"),
        .snapshot_id = 1,
        .data_sequence_number = 6,
        .file_sequence_number = 7,
        .partition_spec_id = 3,
        .partition_field_count = 1,
        .partition_values = @constCast(&partition_values),
        .record_count = 1,
        .file_size_in_bytes = 1,
    };
    try std.testing.expect(!try positionDeleteAppliesToFile(file, delete_file));
    delete_file.data_sequence_number = 7;
    try std.testing.expect(try positionDeleteAppliesToFile(file, delete_file));
    delete_file.partition_spec_id = 4;
    try std.testing.expect(!try positionDeleteAppliesToFile(file, delete_file));
    delete_file.partition_spec_id = 3;
    file.partition_spec_id = null;
    try std.testing.expectError(error.UnsupportedIcebergPartitionDeleteScope, positionDeleteAppliesToFile(file, delete_file));
}

test "iceberg snapshot reader applies one global position and equality delete budget" {
    const alloc = std.testing.allocator;

    const data_file_path = "s3://bucket/t/data/a.parquet";
    const data_columns = [_]lake_parquet_rowgroup.TestPlainI64Column{.{
        .column_id = "amount",
        .values = &[_]i64{ 10, 20, 10 },
        .field_id = 1,
    }};
    const data_object = try lake_parquet_rowgroup.buildTestPlainI64ParquetObjectAlloc(alloc, &data_columns);
    defer alloc.free(data_object);

    const delete_file_path = "s3://bucket/t/deletes/eq-a.parquet";
    const delete_columns = [_]lake_parquet_rowgroup.TestPlainI64Column{.{
        .column_id = "amount",
        .values = &[_]i64{20},
    }};
    const delete_object = try lake_parquet_rowgroup.buildTestPlainI64ParquetObjectAlloc(alloc, &delete_columns);
    defer alloc.free(delete_object);

    const position_file_path = "s3://bucket/t/deletes/pos-a.parquet";
    const position_columns = [_]lake_parquet_rowgroup.TestPlainI64Column{.{
        .column_id = "pos",
        .values = &[_]i64{0},
    }};
    const position_path_columns = [_]lake_parquet_rowgroup.TestPlainByteArrayColumn{.{
        .column_id = "file_path",
        .values = &[_][]const u8{data_file_path},
    }};
    const position_object = try lake_parquet_rowgroup.buildTestPlainI64AndByteArrayParquetObjectAlloc(
        alloc,
        &position_columns,
        &position_path_columns,
    );
    defer alloc.free(position_object);

    const MemoryRangeReader = struct {
        data_body: []const u8,
        delete_body: []const u8,
        position_body: []const u8,

        fn reader(self: *@This()) lake_parquet_rowgroup.ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, bucket, "bucket")) return error.ObjectNotFound;
            const body = if (std.mem.eql(u8, key, "t/data/a.parquet"))
                self.data_body
            else if (std.mem.eql(u8, key, "t/deletes/eq-a.parquet"))
                self.delete_body
            else if (std.mem.eql(u8, key, "t/deletes/pos-a.parquet"))
                self.position_body
            else
                return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > body.len or len > body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{
        .data_body = data_object,
        .delete_body = delete_object,
        .position_body = position_object,
    };

    var inventory = external_source.Inventory{
        .format = .iceberg,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/t"),
        .snapshot_id = try alloc.dupe(u8, "12"),
        .schema_fingerprint = try alloc.dupe(u8, "iceberg-schema:7"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, data_file_path),
        .object_uri = try alloc.dupe(u8, data_file_path),
        .version_id = try alloc.dupe(u8, "iceberg:v1:data_seq=5:file_seq=6"),
        .byte_len = data_object.len,
        .row_count = 3,
        .data_sequence_number = 5,
        .partition_spec_id = 0,
        .row_groups = &.{},
    };

    var plan = IcebergDeletePlan{ .files = try alloc.alloc(IcebergDeleteFile, 2) };
    defer plan.deinit(alloc);
    plan.files[0] = .{
        .content = .equality_deletes,
        .file_path = try alloc.dupe(u8, delete_file_path),
        .file_format = try alloc.dupe(u8, "PARQUET"),
        .snapshot_id = 12,
        .data_sequence_number = 7,
        .file_sequence_number = 8,
        .equality_ids = try alloc.dupe(i32, &[_]i32{1}),
        .equality_columns = try alloc.alloc([]u8, 1),
        .record_count = 1,
        .file_size_in_bytes = delete_object.len,
    };
    plan.files[0].equality_columns[0] = try alloc.dupe(u8, "amount");
    plan.files[1] = .{
        .content = .position_deletes,
        .file_path = try alloc.dupe(u8, position_file_path),
        .file_format = try alloc.dupe(u8, "PARQUET"),
        .snapshot_id = 12,
        .data_sequence_number = 7,
        .file_sequence_number = 9,
        .record_count = 1,
        .file_size_in_bytes = position_object.len,
    };

    var discovered_data = try lake_parquet_rowgroup.discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
        alloc,
        range_reader.reader(),
        inventory,
        &[_][]const u8{"amount"},
        64 * 1024,
    );
    defer discovered_data.deinit(alloc);

    try std.testing.expectError(error.IcebergDeleteApplicationTooLarge, readDeleteRowRefsAlloc(alloc, .{
        .reader = range_reader.reader(),
        .data_inventory = discovered_data.inventory,
        .delete_plan = plan,
        .application_limits = .{ .max_deleted_rows = 1 },
    }));

    const refs = try readDeleteRowRefsAlloc(alloc, .{
        .reader = range_reader.reader(),
        .data_inventory = discovered_data.inventory,
        .delete_plan = plan,
    });
    defer alloc.free(refs);

    try std.testing.expectEqual(@as(usize, 2), refs.len);
    try std.testing.expectEqualStrings(data_file_path, refs[0].external.file_id);
    try std.testing.expectEqual(@as(u64, 0), refs[0].external.row_ordinal);
    try std.testing.expectEqualStrings(data_file_path, refs[1].external.file_id);
    try std.testing.expectEqual(@as(u64, 1), refs[1].external.row_ordinal);
}

test "iceberg equality deletes enforce partition spec and tuple scope" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .iceberg,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/t"),
        .snapshot_id = try alloc.dupe(u8, "12"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 2),
    };
    defer inventory.deinit(alloc);
    for (inventory.files, 0..) |*file, idx| {
        const region = if (idx == 0) "west" else "east";
        file.* = .{
            .file_id = try std.fmt.allocPrint(alloc, "file-{d}", .{idx}),
            .object_uri = try std.fmt.allocPrint(alloc, "s3://bucket/t/file-{d}", .{idx}),
            .version_id = try alloc.dupe(u8, "iceberg:data_seq=5"),
            .byte_len = 1,
            .row_count = 1,
            .data_sequence_number = 5,
            .partition_spec_id = 7,
            .partition_field_count = 1,
            .partition_values = try alloc.dupe(external_source.PartitionValue, &.{.{
                .column_id = try alloc.dupe(u8, "region"),
                .string_value = try alloc.dupe(u8, region),
            }}),
            .row_groups = &.{},
        };
    }
    try inventory.validate();

    var delete_file = IcebergDeleteFile{
        .content = .equality_deletes,
        .file_path = try alloc.dupe(u8, "s3://bucket/t/delete.parquet"),
        .file_format = try alloc.dupe(u8, "PARQUET"),
        .snapshot_id = 12,
        .data_sequence_number = 7,
        .file_sequence_number = 8,
        .partition_spec_id = 7,
        .partition_field_count = 1,
        .partition_values = try alloc.dupe(external_source.PartitionValue, &.{.{
            .column_id = try alloc.dupe(u8, "region"),
            .string_value = try alloc.dupe(u8, "west"),
        }}),
        .equality_ids = try alloc.dupe(i32, &.{1}),
        .record_count = 1,
        .file_size_in_bytes = 1,
    };
    defer delete_file.deinit(alloc);

    const west_ref = rowsource.RowRef{ .external = .{
        .source_id = inventory.source_id,
        .snapshot_id = inventory.snapshot_id,
        .file_id = inventory.files[0].file_id,
        .row_group_ordinal = 0,
        .row_ordinal = 0,
    } };
    const east_ref = rowsource.RowRef{ .external = .{
        .source_id = inventory.source_id,
        .snapshot_id = inventory.snapshot_id,
        .file_id = inventory.files[1].file_id,
        .row_group_ordinal = 0,
        .row_ordinal = 0,
    } };
    try std.testing.expect(try equalityDeleteAppliesToRowRef(inventory, delete_file, west_ref));
    try std.testing.expect(!try equalityDeleteAppliesToRowRef(inventory, delete_file, east_ref));

    inventory.files[0].partition_spec_id = null;
    try std.testing.expectError(
        error.UnsupportedIcebergPartitionDeleteScope,
        equalityDeleteAppliesToRowRef(inventory, delete_file, west_ref),
    );
    inventory.files[0].partition_spec_id = 7;
    inventory.files[0].partition_field_count = 2;
    delete_file.partition_field_count = 2;
    try std.testing.expectError(
        error.UnsupportedIcebergPartitionDeleteScope,
        equalityDeleteAppliesToRowRef(inventory, delete_file, west_ref),
    );
}

test "iceberg snapshot reader ignores inactive delete manifests" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var data_manifest = try buildDataManifestFixture(alloc);
    defer data_manifest.deinit(alloc);
    var delete_manifest = try buildInactiveDeleteManifestFixture(alloc);
    defer delete_manifest.deinit(alloc);
    var manifest_list = try buildDataAndInactiveDeleteManifestListFixture(
        alloc,
        data_manifest.items.len,
        delete_manifest.items.len,
    );
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var data_manifest_put = try client.putObject("bucket", "t/metadata/m-a.avro", data_manifest.items, .{});
    defer data_manifest_put.deinit(alloc);
    var delete_manifest_put = try client.putObject("bucket", "t/metadata/d-a.avro", delete_manifest.items, .{});
    defer delete_manifest_put.deinit(alloc);

    var cache = lake_parquet_rowgroup.ObjectRangeCache{};
    defer cache.deinit(alloc);

    var inventory = try readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
        .cache = &cache,
    });
    defer inventory.deinit(alloc);

    try std.testing.expectEqual(external_source.Format.iceberg, inventory.format);
    try std.testing.expectEqual(@as(usize, 2), inventory.files.len);
    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 4), stats.misses);
    try std.testing.expectEqual(@as(usize, 4), stats.lane(.metadata).misses);
}

test "iceberg snapshot reader delete plan ignores inactive delete files" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");

    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);
    var data_manifest = try buildDataManifestFixture(alloc);
    defer data_manifest.deinit(alloc);
    var delete_manifest = try buildInactiveDeleteManifestFixture(alloc);
    defer delete_manifest.deinit(alloc);
    var manifest_list = try buildDataAndInactiveDeleteManifestListFixture(
        alloc,
        data_manifest.items.len,
        delete_manifest.items.len,
    );
    defer manifest_list.deinit(alloc);
    var manifest_list_put = try client.putObject("bucket", "t/metadata/snap-12.avro", manifest_list.items, .{});
    defer manifest_list_put.deinit(alloc);
    var delete_manifest_put = try client.putObject("bucket", "t/metadata/d-a.avro", delete_manifest.items, .{});
    defer delete_manifest_put.deinit(alloc);

    var plan = try readSnapshotDeletePlanAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "12",
    });
    defer plan.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 0), plan.activeFileCount());
    try std.testing.expectEqual(@as(usize, 0), plan.activePositionDeleteFileCount());
    try std.testing.expectEqual(@as(usize, 0), plan.activeEqualityDeleteFileCount());
}

test "iceberg snapshot reader rejects requested snapshot mismatch" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var metadata_file = try client.putObject("bucket", "t/metadata/v1.metadata.json", testMetadataJson(), .{});
    defer metadata_file.deinit(alloc);

    try std.testing.expectError(error.IcebergSnapshotMismatch, readSnapshotInventoryAlloc(alloc, .{
        .client = client,
        .source_id = "events",
        .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json",
        .requested_snapshot_id = "11",
    }));
}

fn testMetadataJson() []const u8 {
    return
    \\{
    \\  "format-version": 2,
    \\  "table-uuid": "uuid-events",
    \\  "location": "s3://bucket/t",
    \\  "current-schema-id": 7,
    \\  "current-snapshot-id": 12,
    \\  "snapshots": [
    \\    {
    \\      "snapshot-id": 12,
    \\      "sequence-number": 42,
    \\      "timestamp-ms": 1700000000000,
    \\      "manifest-list": "s3://bucket/t/metadata/snap-12.avro"
    \\    }
    \\  ]
    \\}
    ;
}

fn testMetadataJsonWithSchema() []const u8 {
    return
    \\{
    \\  "format-version": 2,
    \\  "table-uuid": "uuid-events",
    \\  "location": "s3://bucket/t",
    \\  "current-schema-id": 7,
    \\  "schemas": [
    \\    {
    \\      "schema-id": 7,
    \\      "fields": [
    \\        {"id": 1, "name": "tenant_id", "required": true, "type": "string"},
    \\        {"id": 2, "name": "amount", "required": false, "type": "long"}
    \\      ]
    \\    }
    \\  ],
    \\  "current-snapshot-id": 12,
    \\  "snapshots": [
    \\    {
    \\      "snapshot-id": 12,
    \\      "sequence-number": 42,
    \\      "timestamp-ms": 1700000000000,
    \\      "manifest-list": "s3://bucket/t/metadata/snap-12.avro"
    \\    }
    \\  ]
    \\}
    ;
}

fn buildManifestListFixture(alloc: Allocator, manifest_length: usize) !std.ArrayListUnmanaged(u8) {
    return try buildOneManifestListFixture(alloc, "s3://bucket/t/metadata/m-a.avro", .data, manifest_length, .{
        .added_files = 0,
        .existing_files = 0,
        .deleted_files = 0,
        .added_rows = 0,
        .existing_rows = 0,
        .deleted_rows = 0,
    });
}

/// Builds a minimal, standards-shaped Iceberg manifest list for deterministic
/// composition tests. The bytes still pass through the production Avro decoder;
/// this helper only avoids copying a binary fixture into every campaign.
pub fn buildTestManifestListAlloc(
    alloc: Allocator,
    manifest_path: []const u8,
    manifest_length: usize,
    added_files: usize,
    added_rows: u64,
) ![]u8 {
    var fixture = try buildOneManifestListFixture(alloc, manifest_path, .data, manifest_length, .{
        .added_files = @intCast(added_files),
        .existing_files = 0,
        .deleted_files = 0,
        .added_rows = @intCast(added_rows),
        .existing_rows = 0,
        .deleted_rows = 0,
    });
    return try fixture.toOwnedSlice(alloc);
}

fn buildDeleteManifestListFixture(alloc: Allocator, manifest_length: usize) !std.ArrayListUnmanaged(u8) {
    return try buildOneManifestListFixture(alloc, "s3://bucket/t/metadata/d-a.avro", .deletes, manifest_length, .{
        .added_files = 1,
        .existing_files = 0,
        .deleted_files = 0,
        .added_rows = 1,
        .existing_rows = 0,
        .deleted_rows = 0,
    });
}

fn buildDataAndInactiveDeleteManifestListFixture(
    alloc: Allocator,
    data_manifest_length: usize,
    delete_manifest_length: usize,
) !std.ArrayListUnmanaged(u8) {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendAvroHeader(alloc, &out, manifestListSchema(), "0123456789abcdef");

    var block = std.ArrayListUnmanaged(u8).empty;
    defer block.deinit(alloc);
    try appendManifestListRecord(alloc, &block, "s3://bucket/t/metadata/m-a.avro", .data, data_manifest_length, .{
        .added_files = 0,
        .existing_files = 0,
        .deleted_files = 0,
        .added_rows = 0,
        .existing_rows = 0,
        .deleted_rows = 0,
    });
    try appendManifestListRecord(alloc, &block, "s3://bucket/t/metadata/d-a.avro", .deletes, delete_manifest_length, .{
        .added_files = 0,
        .existing_files = 0,
        .deleted_files = 1,
        .added_rows = 0,
        .existing_rows = 0,
        .deleted_rows = 1,
    });

    try appendAvroBlock(alloc, &out, block.items, 2, "0123456789abcdef");
    return out;
}

const ManifestSummaryFixture = struct {
    added_files: i64,
    existing_files: i64,
    deleted_files: i64,
    added_rows: i64,
    existing_rows: i64,
    deleted_rows: i64,
};

fn buildOneManifestListFixture(
    alloc: Allocator,
    manifest_path: []const u8,
    content: iceberg_avro.ManifestContent,
    manifest_length: usize,
    summary: ManifestSummaryFixture,
) !std.ArrayListUnmanaged(u8) {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendAvroHeader(alloc, &out, manifestListSchema(), "0123456789abcdef");

    var block = std.ArrayListUnmanaged(u8).empty;
    defer block.deinit(alloc);
    try appendManifestListRecord(alloc, &block, manifest_path, content, manifest_length, summary);

    try appendAvroBlock(alloc, &out, block.items, 1, "0123456789abcdef");
    return out;
}

fn appendManifestListRecord(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    manifest_path: []const u8,
    content: iceberg_avro.ManifestContent,
    manifest_length: usize,
    summary: ManifestSummaryFixture,
) !void {
    try appendString(alloc, out, manifest_path);
    try appendLong(alloc, out, @intCast(manifest_length));
    try appendLong(alloc, out, 0);
    try appendLong(alloc, out, @backingInt(content));
    try appendLong(alloc, out, 42);
    try appendLong(alloc, out, summary.added_files);
    try appendLong(alloc, out, summary.existing_files);
    try appendLong(alloc, out, summary.deleted_files);
    try appendLong(alloc, out, summary.added_rows);
    try appendLong(alloc, out, summary.existing_rows);
    try appendLong(alloc, out, summary.deleted_rows);
}

fn buildDataManifestFixture(alloc: Allocator) !std.ArrayListUnmanaged(u8) {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendAvroHeader(alloc, &out, dataManifestSchema(), "fedcba9876543210");

    var block = std.ArrayListUnmanaged(u8).empty;
    defer block.deinit(alloc);
    try appendDataManifestRecord(alloc, &block, .added, .data, "s3://bucket/t/data/a.parquet", 3, 4096);
    try appendDataManifestRecord(alloc, &block, .existing, .data, "s3://bucket/t/data/b.parquet", 2, 2048);

    try appendAvroBlock(alloc, &out, block.items, 2, "fedcba9876543210");
    return out;
}

pub const TestDataFile = struct {
    status: iceberg_avro.ManifestEntryStatus = .added,
    path: []const u8,
    rows: u64,
    bytes: u64,
};

/// Builds a minimal data manifest for deterministic composition tests. The
/// returned bytes are decoded by `parseDataManifestAlloc` in the real snapshot
/// discovery path.
pub fn buildTestDataManifestAlloc(alloc: Allocator, files: []const TestDataFile) ![]u8 {
    if (files.len == 0) return error.InvalidIcebergDataManifest;
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendAvroHeader(alloc, &out, dataManifestSchema(), "fedcba9876543210");

    var block = std.ArrayListUnmanaged(u8).empty;
    defer block.deinit(alloc);
    for (files) |file| {
        if (file.path.len == 0 or file.rows == 0 or file.bytes == 0) return error.InvalidIcebergDataManifest;
        try appendDataManifestRecord(
            alloc,
            &block,
            file.status,
            .data,
            file.path,
            @intCast(file.rows),
            @intCast(file.bytes),
        );
    }
    try appendAvroBlock(alloc, &out, block.items, @intCast(files.len), "fedcba9876543210");
    return try out.toOwnedSlice(alloc);
}

fn buildDeleteManifestFixture(alloc: Allocator) !std.ArrayListUnmanaged(u8) {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendAvroHeader(alloc, &out, dataManifestSchema(), "fedcba9876543210");

    var block = std.ArrayListUnmanaged(u8).empty;
    defer block.deinit(alloc);
    try appendDataManifestRecord(alloc, &block, .added, .position_deletes, "s3://bucket/t/deletes/pos-a.parquet", 1, 1024);

    try appendAvroBlock(alloc, &out, block.items, 1, "fedcba9876543210");
    return out;
}

fn buildEqualityDeleteManifestFixture(alloc: Allocator) !std.ArrayListUnmanaged(u8) {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendAvroHeader(alloc, &out, equalityDeleteManifestSchema(), "fedcba9876543210");

    var block = std.ArrayListUnmanaged(u8).empty;
    defer block.deinit(alloc);
    try appendDataManifestRecordWithEqualityIds(
        alloc,
        &block,
        .added,
        "s3://bucket/t/deletes/eq-a.parquet",
        1,
        1024,
        &[_]i32{ 1, 2 },
    );

    try appendAvroBlock(alloc, &out, block.items, 1, "fedcba9876543210");
    return out;
}

fn buildInactiveDeleteManifestFixture(alloc: Allocator) !std.ArrayListUnmanaged(u8) {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendAvroHeader(alloc, &out, dataManifestSchema(), "fedcba9876543210");

    var block = std.ArrayListUnmanaged(u8).empty;
    defer block.deinit(alloc);
    try appendDataManifestRecord(alloc, &block, .deleted, .position_deletes, "s3://bucket/t/deletes/pos-a.parquet", 1, 1024);

    try appendAvroBlock(alloc, &out, block.items, 1, "fedcba9876543210");
    return out;
}

fn manifestListSchema() []const u8 {
    return
    \\{"type":"record","name":"manifest_file","fields":[
    \\{"name":"manifest_path","type":"string"},
    \\{"name":"manifest_length","type":"long"},
    \\{"name":"partition_spec_id","type":"int"},
    \\{"name":"content","type":"int"},
    \\{"name":"sequence_number","type":"long"},
    \\{"name":"added_files_count","type":"int"},
    \\{"name":"existing_files_count","type":"int"},
    \\{"name":"deleted_files_count","type":"int"},
    \\{"name":"added_rows_count","type":"long"},
    \\{"name":"existing_rows_count","type":"long"},
    \\{"name":"deleted_rows_count","type":"long"}]}
    ;
}

fn dataManifestSchema() []const u8 {
    return
    \\{"type":"record","name":"manifest_entry","fields":[
    \\{"name":"status","type":"int"},
    \\{"name":"snapshot_id","type":["null","long"]},
    \\{"name":"data_sequence_number","type":["null","long"]},
    \\{"name":"file_sequence_number","type":["null","long"]},
    \\{"name":"data_file","type":{"type":"record","name":"data_file","fields":[
    \\{"name":"content","type":"int"},
    \\{"name":"file_path","type":"string"},
    \\{"name":"file_format","type":"string"},
    \\{"name":"record_count","type":"long"},
    \\{"name":"file_size_in_bytes","type":"long"}]}}]}
    ;
}

fn equalityDeleteManifestSchema() []const u8 {
    return
    \\{"type":"record","name":"manifest_entry","fields":[
    \\{"name":"status","type":"int"},
    \\{"name":"snapshot_id","type":["null","long"]},
    \\{"name":"data_sequence_number","type":["null","long"]},
    \\{"name":"file_sequence_number","type":["null","long"]},
    \\{"name":"data_file","type":{"type":"record","name":"data_file","fields":[
    \\{"name":"content","type":"int"},
    \\{"name":"file_path","type":"string"},
    \\{"name":"file_format","type":"string"},
    \\{"name":"record_count","type":"long"},
    \\{"name":"file_size_in_bytes","type":"long"},
    \\{"name":"equality_ids","type":{"type":"array","items":"int"}}]}}]}
    ;
}

fn appendDataManifestRecord(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    status: iceberg_avro.ManifestEntryStatus,
    content: iceberg_avro.DataFileContent,
    file_path: []const u8,
    record_count: i64,
    file_size_in_bytes: i64,
) !void {
    try appendLong(alloc, out, @backingInt(status));
    try appendLong(alloc, out, 1);
    try appendLong(alloc, out, 12);
    try appendLong(alloc, out, 1);
    try appendLong(alloc, out, 42);
    try appendLong(alloc, out, 1);
    try appendLong(alloc, out, 43);
    try appendLong(alloc, out, @backingInt(content));
    try appendString(alloc, out, file_path);
    try appendString(alloc, out, "PARQUET");
    try appendLong(alloc, out, record_count);
    try appendLong(alloc, out, file_size_in_bytes);
}

fn appendDataManifestRecordWithEqualityIds(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    status: iceberg_avro.ManifestEntryStatus,
    file_path: []const u8,
    record_count: i64,
    file_size_in_bytes: i64,
    equality_ids: []const i32,
) !void {
    try appendLong(alloc, out, @backingInt(status));
    try appendLong(alloc, out, 1);
    try appendLong(alloc, out, 12);
    try appendLong(alloc, out, 1);
    try appendLong(alloc, out, 42);
    try appendLong(alloc, out, 1);
    try appendLong(alloc, out, 43);
    try appendLong(alloc, out, @backingInt(iceberg_avro.DataFileContent.equality_deletes));
    try appendString(alloc, out, file_path);
    try appendString(alloc, out, "PARQUET");
    try appendLong(alloc, out, record_count);
    try appendLong(alloc, out, file_size_in_bytes);
    try appendArrayInts(alloc, out, equality_ids);
}

fn appendArrayInts(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), values: []const i32) !void {
    if (values.len > 0) {
        try appendLong(alloc, out, @intCast(values.len));
        for (values) |value| try appendLong(alloc, out, value);
    }
    try appendLong(alloc, out, 0);
}

fn appendAvroHeader(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    schema: []const u8,
    sync: []const u8,
) !void {
    try out.appendSlice(alloc, "Obj\x01");
    try appendLong(alloc, out, 2);
    try appendString(alloc, out, "avro.schema");
    try appendBytes(alloc, out, schema);
    try appendString(alloc, out, "avro.codec");
    try appendBytes(alloc, out, "null");
    try appendLong(alloc, out, 0);
    try out.appendSlice(alloc, sync);
}

fn appendAvroBlock(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    block: []const u8,
    count: i64,
    sync: []const u8,
) !void {
    try appendLong(alloc, out, count);
    try appendLong(alloc, out, @intCast(block.len));
    try out.appendSlice(alloc, block);
    try out.appendSlice(alloc, sync);
}

fn appendBytes(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), bytes: []const u8) !void {
    try appendLong(alloc, out, @intCast(bytes.len));
    try out.appendSlice(alloc, bytes);
}

fn appendString(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), text: []const u8) !void {
    try appendBytes(alloc, out, text);
}

fn appendLong(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: i64) !void {
    const raw = encodeZigzag(value);
    var remaining = raw;
    while (remaining >= 0x80) {
        try out.append(alloc, @as(u8, @intCast(remaining & 0x7f)) | 0x80);
        remaining >>= 7;
    }
    try out.append(alloc, @intCast(remaining));
}

fn encodeZigzag(value: i64) u64 {
    if (value >= 0) return @as(u64, @intCast(value)) << 1;
    const magnitude: u64 = @intCast(-(value + 1));
    return (magnitude << 1) | 1;
}

test "iceberg equality deletes resolve renamed data and delete fields by ID" {
    const alloc = std.testing.allocator;

    const data_file_path = "s3://bucket/t/data/a.parquet";
    const data_columns = [_]lake_parquet_rowgroup.TestPlainI64Column{.{
        .column_id = "old_amount",
        .values = &[_]i64{ 10, 20, 10 },
        .field_id = 1,
    }};
    const data_object = try lake_parquet_rowgroup.buildTestPlainI64ParquetObjectAlloc(alloc, &data_columns);
    defer alloc.free(data_object);

    const delete_file_path = "s3://bucket/t/deletes/eq-a.parquet";
    const delete_columns = [_]lake_parquet_rowgroup.TestPlainI64Column{.{
        .column_id = "delete_amount",
        .values = &[_]i64{20},
        .field_id = 1,
    }};
    const delete_object = try lake_parquet_rowgroup.buildTestPlainI64ParquetObjectAlloc(alloc, &delete_columns);
    defer alloc.free(delete_object);

    const position_file_path = "s3://bucket/t/deletes/pos-a.parquet";
    const position_columns = [_]lake_parquet_rowgroup.TestPlainI64Column{.{
        .column_id = "pos",
        .values = &[_]i64{0},
    }};
    const position_path_columns = [_]lake_parquet_rowgroup.TestPlainByteArrayColumn{.{
        .column_id = "file_path",
        .values = &[_][]const u8{data_file_path},
    }};
    const position_object = try lake_parquet_rowgroup.buildTestPlainI64AndByteArrayParquetObjectAlloc(
        alloc,
        &position_columns,
        &position_path_columns,
    );
    defer alloc.free(position_object);

    const MemoryRangeReader = struct {
        data_body: []const u8,
        delete_body: []const u8,
        position_body: []const u8,

        fn reader(self: *@This()) lake_parquet_rowgroup.ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, bucket, "bucket")) return error.ObjectNotFound;
            const body = if (std.mem.eql(u8, key, "t/data/a.parquet"))
                self.data_body
            else if (std.mem.eql(u8, key, "t/deletes/eq-a.parquet"))
                self.delete_body
            else if (std.mem.eql(u8, key, "t/deletes/pos-a.parquet"))
                self.position_body
            else
                return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > body.len or len > body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{
        .data_body = data_object,
        .delete_body = delete_object,
        .position_body = position_object,
    };

    var inventory = external_source.Inventory{
        .format = .iceberg,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/t"),
        .snapshot_id = try alloc.dupe(u8, "12"),
        .schema_fingerprint = try alloc.dupe(u8, "iceberg-schema:7"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, data_file_path),
        .object_uri = try alloc.dupe(u8, data_file_path),
        .version_id = try alloc.dupe(u8, "iceberg:v1:data_seq=5:file_seq=6"),
        .byte_len = data_object.len,
        .row_count = 3,
        .data_sequence_number = 5,
        .partition_spec_id = 0,
        .row_groups = &.{},
    };

    var plan = IcebergDeletePlan{ .files = try alloc.alloc(IcebergDeleteFile, 2) };
    defer plan.deinit(alloc);
    plan.files[0] = .{
        .content = .equality_deletes,
        .file_path = try alloc.dupe(u8, delete_file_path),
        .file_format = try alloc.dupe(u8, "PARQUET"),
        .snapshot_id = 12,
        .data_sequence_number = 7,
        .file_sequence_number = 8,
        .equality_ids = try alloc.dupe(i32, &[_]i32{1}),
        .equality_columns = try alloc.alloc([]u8, 1),
        .record_count = 1,
        .file_size_in_bytes = delete_object.len,
    };
    plan.files[0].equality_columns[0] = try alloc.dupe(u8, "amount");
    plan.files[1] = .{
        .content = .position_deletes,
        .file_path = try alloc.dupe(u8, position_file_path),
        .file_format = try alloc.dupe(u8, "PARQUET"),
        .snapshot_id = 12,
        .data_sequence_number = 7,
        .file_sequence_number = 9,
        .record_count = 1,
        .file_size_in_bytes = position_object.len,
    };

    var discovered_data = try lake_parquet_rowgroup.discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
        alloc,
        range_reader.reader(),
        inventory,
        &[_][]const u8{"old_amount"},
        64 * 1024,
    );
    defer discovered_data.deinit(alloc);

    try std.testing.expectError(error.IcebergDeleteApplicationTooLarge, readDeleteRowRefsAlloc(alloc, .{
        .reader = range_reader.reader(),
        .data_inventory = discovered_data.inventory,
        .delete_plan = plan,
        .application_limits = .{ .max_deleted_rows = 1 },
    }));

    const refs = try readDeleteRowRefsAlloc(alloc, .{
        .reader = range_reader.reader(),
        .data_inventory = discovered_data.inventory,
        .delete_plan = plan,
    });
    defer alloc.free(refs);

    try std.testing.expectEqual(@as(usize, 2), refs.len);
    try std.testing.expectEqualStrings(data_file_path, refs[0].external.file_id);
    try std.testing.expectEqual(@as(u64, 0), refs[0].external.row_ordinal);
    try std.testing.expectEqualStrings(data_file_path, refs[1].external.file_id);
    try std.testing.expectEqual(@as(u64, 1), refs[1].external.row_ordinal);
}

test "external lake equality deletes preserve exact decimal keys across physical encodings" {
    const Reader = struct {
        data: []const u8,
        deleted: []const u8,
        fn read(ptr: *anyopaque, a: Allocator, _: []const u8, key: []const u8, offset: u64, len: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const body = if (std.mem.eql(u8, key, "data")) self.data else self.deleted;
            const start = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > body.len or len > body.len - start) return error.InvalidLakeRangeRead;
            return a.dupe(u8, body[start..][0..len]);
        }
    };
    for ([_]enum { integral, mixed, decimal128 }{ .integral, .mixed, .decimal128 }) |encoding| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const first: i128 = if (encoding == .decimal128) 99999999999999999999999999999999999998 else 9007199254740992;
        var binary: [2][16]u8 = undefined;
        std.mem.writeInt(i128, &binary[0], first, .big);
        std.mem.writeInt(i128, &binary[1], first + 1, .big);
        const precision: i32 = if (encoding == .decimal128) 38 else 18;
        const scale: i32 = if (encoding == .decimal128) 9 else 2;
        const data = if (encoding == .decimal128)
            try lake_parquet_rowgroup.buildTestPlainI64AndByteArrayParquetObjectAlloc(a, &.{}, &.{.{ .column_id = "amount", .values = &.{ &binary[0], &binary[1] }, .field_id = 1, .converted_type = 5, .decimal_precision = precision, .decimal_scale = scale }})
        else
            try lake_parquet_rowgroup.buildTestPlainI64ParquetObjectAlloc(a, &.{.{ .column_id = "amount", .values = &.{ @intCast(first), @intCast(first + 1) }, .field_id = 1, .converted_type = 5, .decimal_precision = precision, .decimal_scale = scale }});
        const deleted = if (encoding == .integral)
            try lake_parquet_rowgroup.buildTestPlainI64ParquetObjectAlloc(a, &.{.{ .column_id = "deleted_amount", .values = &.{@intCast(first + 1)}, .field_id = 1, .converted_type = 5, .decimal_precision = precision, .decimal_scale = scale }})
        else
            try lake_parquet_rowgroup.buildTestPlainI64AndByteArrayParquetObjectAlloc(a, &.{}, &.{.{ .column_id = "deleted_amount", .values = &.{&binary[1]}, .field_id = 1, .converted_type = 5, .decimal_precision = precision, .decimal_scale = scale }});
        var reader: Reader = .{ .data = data, .deleted = deleted };
        var files = [_]external_source.FileEntry{.{ .file_id = @constCast("s3://bucket/data"), .object_uri = @constCast("s3://bucket/data"), .version_id = @constCast("iceberg:v1:data_seq=5:file_seq=6"), .byte_len = data.len, .row_count = 2, .data_sequence_number = 5, .partition_spec_id = 0, .row_groups = &.{} }};
        const inventory: external_source.Inventory = .{ .format = .iceberg, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket/t"), .snapshot_id = @constCast("12"), .schema_fingerprint = @constCast("iceberg-schema:7"), .files = &files };
        var names = [_][]u8{@constCast("amount")};
        var ids = [_]i32{1};
        var delete_files = [_]IcebergDeleteFile{.{ .content = .equality_deletes, .file_path = @constCast("s3://bucket/deleted"), .file_format = @constCast("PARQUET"), .snapshot_id = 12, .data_sequence_number = 7, .file_sequence_number = 8, .equality_ids = &ids, .equality_columns = &names, .record_count = 1, .file_size_in_bytes = deleted.len }};
        const refs = try readDeleteRowRefsAlloc(a, .{ .reader = .{ .ctx = &reader, .read_range_alloc = Reader.read }, .data_inventory = inventory, .delete_plan = .{ .files = &delete_files } });
        try std.testing.expectEqual(@as(usize, 1), refs.len);
        try std.testing.expectEqual(@as(u64, 1), refs[0].external.row_ordinal);
    }
}

test "external lake metadata navigation reuses immutable manifests across fresh snapshot plans" {
    const a = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var manifest = try buildDataManifestFixture(a);
    defer manifest.deinit(a);
    var list = try buildManifestListFixture(a, manifest.items.len);
    defer list.deinit(a);
    var put = try client.putObject("bucket", "t/metadata/m-a.avro", manifest.items, .{});
    put.deinit(a);
    put = try client.putObject("bucket", "t/metadata/snap-12.avro", list.items, .{});
    put.deinit(a);
    var cache: @import("lake_decoded_cache.zig").Cache = .{ .a = a };
    defer cache.deinit();
    const request: SnapshotReadRequest = .{ .client = client, .source_id = "events", .metadata_uri = "s3://bucket/t/metadata/v1.metadata.json", .manifests = &cache, .manifest_scope = @splat(1), .context = .{ .io = std.testing.io } };
    var one = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, request, testMetadataJson());
    defer one.deinit(a);
    const fresh = try std.mem.replaceOwned(u8, a, testMetadataJson(), "\"snapshot-id\": 12", "\"snapshot-id\": 13");
    defer a.free(fresh);
    const next = try std.mem.replaceOwned(u8, a, fresh, "\"current-snapshot-id\": 12", "\"current-snapshot-id\": 13");
    defer a.free(next);
    var two = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, request, next);
    defer two.deinit(a);
    try std.testing.expectEqualStrings("13", two.inventory.snapshot_id);
    try std.testing.expectEqual(@as(usize, 2), two.inventory.files.len);
    try std.testing.expect(cache.hits > 0);
    var changed = request;
    changed.manifest_scope = @splat(2);
    const before = cache.hits;
    var three = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, changed, next);
    defer three.deinit(a);
    try std.testing.expectEqual(before, cache.hits);
    var chunks: decoded_cache.Cache = .{ .a = a };
    defer chunks.deinit();
    var shared_request = request;
    shared_request.inventory_chunks = &chunks;
    var four = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, shared_request, testMetadataJson());
    defer four.deinit(a);
    var five = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, shared_request, next);
    defer five.deinit(a);
    try std.testing.expect(chunks.hits > 0);
    try std.testing.expect(four.file_leases[0].item == five.file_leases[0].item);
    try std.testing.expect(four.inventory.files[0].file_id.ptr == five.inventory.files[0].file_id.ptr);
    try std.testing.expect(std.mem.startsWith(u8, four.inventory.files[0].version_id, "iceberg:v1:snapshot=12:"));
    try std.testing.expect(std.mem.startsWith(u8, five.inventory.files[0].version_id, "iceberg:v1:snapshot=13:"));
    var catalogs: @import("lake_inventory_catalog.zig").Cache = .{ .budget = .{ .backing = a, .limit = 8 * 1024 * 1024 } };
    defer catalogs.deinit();
    shared_request.catalogs = &catalogs;
    var lazy_one = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, shared_request, testMetadataJson());
    defer lazy_one.deinit(a);
    var fresh_request = shared_request;
    fresh_request.metadata_uri = "s3://bucket/t/metadata/v2.metadata.json";
    var lazy_two = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, fresh_request, next);
    defer lazy_two.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), lazy_two.inventory.files.len);
    try std.testing.expectEqual(@as(usize, 2), lazy_two.catalog.?.count());
    try std.testing.expectEqual(@as(usize, 0), lazy_two.catalog.?.new_files);
    try std.testing.expect(lazy_one.catalog.?.root == lazy_two.catalog.?.root);
    try std.testing.expect(lazy_two.catalog.?.ordering.load(.acquire) == null);
    const materialized = try lazy_two.catalog.?.materialize(a, lazy_two.inventory.snapshot_id, request.context);
    defer {
        for (materialized) |file| a.free(file.version_id);
        a.free(materialized);
    }
    try std.testing.expect(std.mem.startsWith(u8, materialized[0].version_id, "iceberg:v1:snapshot=13:"));
    try std.testing.expectEqualStrings(four.inventory.files[0].file_id, materialized[0].file_id);
    shared_request.catalogs = null;
    chunks.max_bytes = 0;
    chunks.max_entries = 0;
    shared_request.manifest_scope = @splat(3);
    var six = try planSnapshotInventoryAndDeletePlanFromMetadataAlloc(a, shared_request, next);
    defer six.deinit(a);
    try std.testing.expectEqualStrings(four.inventory.files[0].file_id, five.inventory.files[0].file_id);
}

test "external lake immutable manifest lists reuse admitted bytes without remote HEAD and fence metadata credentials limits cancellation" {
    const a = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var fixture = try buildManifestListFixture(a, 42);
    defer fixture.deinit(a);
    var put = try client.putObject("bucket", "list.avro", fixture.items, .{});
    put.deinit(a);
    var cache: decoded_cache.Cache = .{ .a = a };
    defer cache.deinit();
    const uri = "s3://bucket/list.avro";
    const metadata = "admitted immutable snapshot metadata";
    const request: SnapshotReadRequest = .{ .client = client, .source_id = "events", .metadata_uri = "s3://bucket/metadata.json", .manifests = &cache, .manifest_scope = @splat(1), .context = .{ .io = std.testing.io } };
    var first = try readSnapshotManifestListAlloc(a, request, uri, metadata);
    defer first.close(a);
    // A cache hit must not issue even HEAD. Remote absence makes accidental
    // revalidation fail deterministically rather than relying on timing.
    try client.deleteObject("bucket", "list.avro", .{});
    var second = try readSnapshotManifestListAlloc(a, request, uri, metadata);
    defer second.close(a);
    try std.testing.expectEqualStrings(first.value.entries[0].manifest_path, second.value.entries[0].manifest_path);
    try std.testing.expect(first.lease.?.item == second.lease.?.item);
    try std.testing.expectError(error.FileNotFound, readSnapshotManifestListAlloc(a, request, uri, "different admitted image"));
    var changed = request;
    changed.manifest_scope = @splat(2);
    try std.testing.expectError(error.FileNotFound, readSnapshotManifestListAlloc(a, changed, uri, metadata));
    changed = request;
    changed.manifests = null;
    try std.testing.expectError(error.FileNotFound, readSnapshotManifestListAlloc(a, changed, uri, metadata));
    changed = request;
    changed.limits.manifest_list_object_bytes = 1;
    try std.testing.expectError(error.IcebergMetadataObjectTooLarge, readSnapshotManifestListAlloc(a, changed, uri, metadata));
    changed = request;
    changed.context.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, readSnapshotManifestListAlloc(a, changed, uri, metadata));
}
