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
const objectstore = @import("objectstore");
const artifact_store = @import("store.zig");
const remote_uri = @import("antfly_local_sources").serverless_remote_uri;
const object_store_support = @import("antfly_local_sources").serverless_object_store_support;
const CancellationToken = @import("antfly_cancellation").CancellationToken;

pub const ObjectStore = struct {
    const verified_object_cache_limit: usize = 4096;
    const VerifiedObject = struct {
        byte_len: u64,
        identity: [std.crypto.hash.sha2.Sha256.digest_length]u8,
        version_id: ?[]u8 = null,
        etag: ?[]u8 = null,

        pub fn deinit(self: *VerifiedObject, alloc: std.mem.Allocator) void {
            if (self.version_id) |value| alloc.free(value);
            if (self.etag) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    const VerifiedObjectPin = struct {
        version_id: ?[]u8 = null,
        etag: ?[]u8 = null,

        pub fn deinit(self: *VerifiedObjectPin, alloc: std.mem.Allocator) void {
            if (self.version_id) |value| alloc.free(value);
            if (self.etag) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    alloc: std.mem.Allocator,
    client: objectstore.Client,
    fs_client: ?*objectstore.FilesystemClient = null,
    gcs_client: ?*objectstore.Gcs.JsonApiClient = null,
    azure_client: ?*objectstore.Azure.Client = null,
    s3_client: ?*objectstore.S3.Client = null,
    owns_client: bool = true,
    read_only: bool = false,
    shared_namespace: bool = false,
    namespace_identity: ?[32]u8 = null,
    local_inventory: ?@import("fs_store.zig").FsStore = null,
    remote_retention: @import("remote_retained_closure.zig") = .{},
    bucket: []u8,
    prefix: []u8,
    /// Borrowed, immutable operation-local publication binding. A build writer
    /// owns the separate bounded upload journal and never escapes its lease.
    cloud_retention_qualified: bool = false,
    cloud_io: ?std.Io = null,
    cloud_cache: ?@import("cloud_generations.zig").ByteCache = null,
    cloud_cache_scope: [32]u8 = @splat(0),
    cloud_reader: ?*@import("cloud_generations.zig").Reader = null,
    version_operations: std.atomic.Value(u8) = .init(0),
    cloud_writer: ?*@import("cloud_generations.zig").Writer = null,
    cloud_vacuum: ?@import("cloud_generations.zig").VacuumCut = null,
    cloud_certified_roots: []const [32]u8 = &.{},
    cloud_certificate_until_ms: u64 = 0,
    verified_mu: std.atomic.Mutex = .unlocked,
    verified_objects: std.StringHashMapUnmanaged(VerifiedObject) = .empty,

    pub fn initRemoteUri(alloc: std.mem.Allocator, uri: []const u8) !ObjectStore {
        return try initRemoteUriWithS3Options(alloc, uri, null);
    }

    pub fn initRemoteUriWithS3Options(
        alloc: std.mem.Allocator,
        uri: []const u8,
        s3_options: ?object_store_support.S3Options,
    ) !ObjectStore {
        var parsed = try remote_uri.parseAlloc(alloc, uri);
        defer switch (parsed) {
            .file => |value| alloc.free(value),
            .gcs => |*value| value.deinit(alloc),
            .s3, .azure => |*value| value.deinit(alloc),
        };

        return switch (parsed) {
            .file => |path| blk: {
                const file_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{path});
                defer alloc.free(file_uri);
                break :blk try initFileUri(alloc, file_uri);
            },
            .gcs => |value| try initGcsUri(alloc, value.bucket, value.prefix),
            .s3 => |value| try initS3UriWithOptions(alloc, value.bucket, value.prefix, s3_options),
            .azure => |value| try initAzureUri(alloc, value.bucket, value.prefix),
        };
    }

    pub fn initFileUri(alloc: std.mem.Allocator, uri: []const u8) !ObjectStore {
        const path = try remote_uri.filePathFromUriAlloc(alloc, uri);
        defer alloc.free(path);
        const fs = try alloc.create(objectstore.FilesystemClient);
        errdefer alloc.destroy(fs);
        fs.* = try objectstore.FilesystemClient.init(alloc, path);

        var owned_client = fs.client();
        errdefer owned_client.deinit();
        var store = try initWithClient(alloc, owned_client, "serverless-artifacts", "");
        store.owns_client = true;
        return store;
    }

    pub fn initGcsUri(alloc: std.mem.Allocator, bucket: []const u8, prefix: []const u8) !ObjectStore {
        const gcs = try alloc.create(objectstore.Gcs.JsonApiClient);
        errdefer alloc.destroy(gcs);
        var cfg = try objectstore.Gcs.jsonApiClientConfigFromEnvAlloc(alloc);
        var config_owned = true;
        errdefer if (config_owned) cfg.deinit(alloc);
        gcs.* = try objectstore.Gcs.JsonApiClient.init(alloc, cfg);
        config_owned = false;

        var owned_client = gcs.client();
        var client_initialized = true;
        errdefer if (client_initialized) owned_client.deinit();
        if (!(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_prefix = try alloc.dupe(u8, prefix);
        errdefer alloc.free(owned_prefix);
        client_initialized = false;
        return .{
            .alloc = alloc,
            .client = owned_client,
            .gcs_client = gcs,
            .bucket = owned_bucket,
            .prefix = owned_prefix,
        };
    }

    pub fn initAzureUri(alloc: std.mem.Allocator, bucket: []const u8, prefix: []const u8) !ObjectStore {
        const azure = try alloc.create(objectstore.Azure.Client);
        errdefer alloc.destroy(azure);
        azure.* = blk: {
            var cfg = try objectstore.Azure.configFromEnvAlloc(alloc, bucket, null, null);
            errdefer cfg.deinit(alloc);
            break :blk try objectstore.Azure.Client.init(alloc, cfg);
        };
        var owned_client = azure.client();
        errdefer azure.deinit();
        if (!(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        return .{
            .alloc = alloc,
            .client = owned_client,
            .azure_client = azure,
            .bucket = owned_bucket,
            .prefix = try alloc.dupe(u8, prefix),
        };
    }

    pub fn initS3Uri(alloc: std.mem.Allocator, bucket: []const u8, prefix: []const u8) !ObjectStore {
        return try initS3UriWithOptions(alloc, bucket, prefix, null);
    }

    pub fn initS3UriWithOptions(
        alloc: std.mem.Allocator,
        bucket: []const u8,
        prefix: []const u8,
        options: ?object_store_support.S3Options,
    ) !ObjectStore {
        const s3 = try alloc.create(objectstore.S3.Client);
        errdefer alloc.destroy(s3);
        var cfg = try object_store_support.s3ConfigAlloc(alloc, options);
        var config_owned = true;
        errdefer if (config_owned) cfg.deinit(alloc);
        s3.* = try objectstore.S3.Client.init(alloc, cfg);
        config_owned = false;

        var owned_client = s3.client();
        var client_initialized = true;
        errdefer if (client_initialized) owned_client.deinit();
        if (!(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_prefix = try alloc.dupe(u8, prefix);
        errdefer alloc.free(owned_prefix);
        client_initialized = false;
        return .{
            .alloc = alloc,
            .client = owned_client,
            .s3_client = s3,
            .bucket = owned_bucket,
            .prefix = owned_prefix,
        };
    }

    pub fn initWithClient(alloc: std.mem.Allocator, client: objectstore.Client, bucket: []const u8, prefix: []const u8) !ObjectStore {
        return initWithClientOptions(alloc, client, bucket, prefix, .{ .ensure_bucket = true });
    }

    /// Borrow a configured client without widening its provisioning authority.
    /// Readers and require-existing writers must not create missing buckets.
    pub fn initWithClientOptions(alloc: std.mem.Allocator, client: objectstore.Client, bucket: []const u8, prefix: []const u8, options: struct {
        ensure_bucket: bool = false,
        read_only: bool = false,
        /// Configured query adapters need object permissions, not permission to
        /// inspect the bucket. Provisioning still probes before creating it;
        /// otherwise the first object operation reports absence/access errors.
        skip_bucket_probe: bool = false,
    }) !ObjectStore {
        if (options.read_only and options.ensure_bucket) return error.InvalidArtifactStoreOptions;
        var owned_client = client;
        if ((options.ensure_bucket or !options.skip_bucket_probe) and !(try owned_client.bucketExists(bucket))) {
            if (!options.ensure_bucket) return error.ArtifactBucketNotFound;
            try owned_client.makeBucket(bucket);
        }
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_prefix = try alloc.dupe(u8, prefix);
        errdefer alloc.free(owned_prefix);
        const filesystem: ?*objectstore.FilesystemClient = if (comptime @import("builtin").os.tag == .freestanding) null else objectstore.FilesystemClient.fromClient(client);
        const inventory: ?@import("fs_store.zig").FsStore = if (comptime @import("builtin").os.tag == .freestanding) null else if (filesystem) |fs| value: {
            if (prefix.len != 0) {
                if (std.fs.path.isAbsolute(prefix) or std.mem.indexOfScalar(u8, prefix, 0) != null or std.mem.indexOfScalar(u8, prefix, '\\') != null) return error.InvalidObjectPrefix;
                var components = std.mem.splitScalar(u8, std.mem.trimEnd(u8, prefix, "/"), '/');
                while (components.next()) |component| if (component.len == 0 or std.mem.eql(u8, component, ".") or std.mem.eql(u8, component, "..")) return error.InvalidObjectPrefix;
            }

            const directories = try fs.artifactDirectoriesAlloc(alloc, bucket);
            defer alloc.free(directories.objects);
            defer alloc.free(directories.inventory);
            const local_root = try std.fs.path.join(alloc, &.{ directories.objects, prefix });
            defer alloc.free(local_root);
            const inventory_root = try std.fs.path.join(alloc, &.{ directories.inventory, prefix });
            defer alloc.free(inventory_root);
            break :value try @import("fs_store.zig").FsStore.openDirectory(alloc, local_root, .{ .provider_inventory = inventory_root }, .existing);
        } else null;
        return .{
            .alloc = alloc,
            .client = owned_client,
            .local_inventory = inventory,
            .fs_client = filesystem,
            .owns_client = false,
            .read_only = options.read_only,
            .bucket = owned_bucket,
            .prefix = owned_prefix,
        };
    }

    pub fn deinit(self: *ObjectStore) void {
        self.remote_retention.deinit(self.alloc);
        if (self.local_inventory) |*inventory| inventory.deinit();
        lockAtomic(&self.verified_mu);
        var verified_it = self.verified_objects.iterator();
        while (verified_it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.alloc);
        }
        self.verified_objects.deinit(self.alloc);
        self.verified_mu.unlock();
        if (self.owns_client) self.client.deinit();
        if (comptime @import("builtin").os.tag != .freestanding) if (self.owns_client) if (self.fs_client) |fs| self.alloc.destroy(fs);
        if (comptime @import("builtin").os.tag != .freestanding) if (self.gcs_client) |gcs| self.alloc.destroy(gcs);
        if (comptime @import("builtin").os.tag != .freestanding) if (self.azure_client) |azure| self.alloc.destroy(azure);
        if (comptime @import("builtin").os.tag != .freestanding) if (self.s3_client) |s3| self.alloc.destroy(s3);
        self.alloc.free(self.bucket);
        self.alloc.free(self.prefix);
        self.* = undefined;
    }

    pub fn usesObjectVersions(self: *ObjectStore, token: CancellationToken) !bool {
        try token.check();
        if (self.fs_client != null) return false;
        const held = self.version_operations.load(.acquire);
        if (held != 0) return held == 2;
        const supported = try self.client.supportsObjectVersions(self.bucket, objectstore.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn));
        self.version_operations.store(if (supported) 2 else 1, .release);
        return supported;
    }
    fn generation(self: *ObjectStore, a: std.mem.Allocator, id: []const u8, token: CancellationToken) !?[]u8 {
        if (comptime @import("builtin").os.tag == .freestanding) {
            if (self.cloud_reader != null or self.cloud_writer != null) return error.HostedObjectVersionUnsupported;
            return null;
        }
        // Range reads may borrow an arena-owned store. Reclaim selectors after
        // every request rather than retaining one parse per posting block.
        var record = if (self.cloud_writer) |writer| try writer.lookup(a, id, token) else null;
        if (record == null) if (self.cloud_reader) |reader| {
            record = try reader.lookup(a, id, token);
        };
        if (record) |*value| {
            defer value.deinit(a);
            return try a.dupe(u8, value.generation);
        }
        return null;
    }
    fn captureGeneration(self: *ObjectStore, id: []const u8, bytes: u64, version: ?[]const u8, token: CancellationToken) !void {
        if (self.cloud_writer) |writer| try writer.capture(id, bytes, version, token);
    }
    pub fn artifactStore(self: *ObjectStore) artifact_store.ArtifactStore {
        return .{
            .shared_across_owners = self.shared_namespace or self.s3_client != null or self.gcs_client != null or self.azure_client != null,
            .namespace_identity = self.namespace_identity,
            .allocator = self.alloc,
            .ptr = self,
            .vtable = if (@import("builtin").os.tag == .freestanding) &hosted_vtable else &vtable,
        };
    }

    fn requirePublication(self: *const ObjectStore) !void {
        if (self.read_only) return error.ArtifactStoreReadOnly;
        if (comptime @import("builtin").os.tag != .freestanding) if (self.fs_client) |fs| {
            if (fs.collection_bucket != null) return error.ArtifactStoreReadOnly;
        };
    }

    pub fn put(self: *ObjectStore, alloc: std.mem.Allocator, contents: []const u8) !artifact_store.ArtifactMetadata {
        return try self.putWithCancellation(alloc, contents, .none);
    }

    pub fn putWithCancellation(self: *ObjectStore, alloc: std.mem.Allocator, contents: []const u8, cancellation: CancellationToken) !artifact_store.ArtifactMetadata {
        return self.putInScope(alloc, null, contents, cancellation);
    }

    fn putInScope(self: *ObjectStore, alloc: std.mem.Allocator, scope: ?artifact_store.UploadScope, contents: []const u8, cancellation: CancellationToken) !artifact_store.ArtifactMetadata {
        const probe = @import("../../api/lake_execution_probe_hooks.zig");
        const started = probe.start();
        return self.putInScopeImpl(alloc, scope, contents, cancellation) catch |err| {
            probe.failureTimed("artifact_create_and_capture", started, err);
            return err;
        };
    }
    fn putInScopeImpl(self: *ObjectStore, alloc: std.mem.Allocator, scope: ?artifact_store.UploadScope, contents: []const u8, cancellation: CancellationToken) !artifact_store.ArtifactMetadata {
        if (comptime @import("builtin").os.tag == .freestanding) return self.putHosted(alloc, scope, contents, cancellation);
        try cancellation.check();
        try self.requirePublication();
        const checksum = try sha256StringWithCancellationAlloc(alloc, contents, cancellation);
        errdefer alloc.free(checksum);
        const artifact_id = if (scope) |value| scoped: {
            const id = try value.artifactId(checksum);
            break :scoped try alloc.dupe(u8, &id);
        } else try makeArtifactIdAlloc(alloc, checksum);
        errdefer alloc.free(artifact_id);
        const key = try keyForArtifactIdAlloc(alloc, self.prefix, artifact_id);
        defer alloc.free(key);

        // Keep local registration and physical publication on the same side
        // of retirement. Shared barriers preserve parallel upload throughput.
        var publication_io: ?std.Io.Threaded = if (scope != null and self.local_inventory != null) .init(self.alloc, .{}) else null;
        defer if (publication_io) |*threaded| threaded.deinit();
        var publication = if (scope) |upload| if (self.local_inventory) |*inventory| try inventory.publicationGuard(publication_io.?.io(), upload, .shared, cancellation) else null else null;
        defer if (publication) |*guard| guard.deinit();
        if (scope) |upload| if (self.local_inventory) |*inventory| try inventory.registerScopedUpload(upload, checksum, cancellation);
        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
        _ = std.fmt.hexToBytes(&digest, checksum) catch unreachable;
        var checksum_base64_buf: [std.base64.standard.Encoder.calcSize(digest.len)]u8 = undefined;
        const checksum_base64 = std.base64.standard.Encoder.encode(&checksum_base64_buf, &digest);
        var client = self.client;
        client.allocator = alloc;
        var result = client.putObject(self.bucket, key, contents, .{
            .content_type = "application/octet-stream",
            .checksum_sha256_base64 = if (self.s3_client != null) checksum_base64 else null,
            // GCS exposes provider-computed CRC32C/MD5 metadata. A caller-owned
            // custom SHA value is not an authenticated object checksum and must
            // not be used to bypass content verification.
            .checksum_sha256_hex = null,
            .if_none_match = true,
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| switch (normalizeCancellationError(err, cancellation)) {
            error.PreconditionFailed => {
                // Content-addressed keys are immutable. Concurrent/idempotent
                // writers may lose the create race, but the existing object is
                // accepted only after authenticating it against the digest we
                // computed from `contents`.
                try self.verifyContent(alloc, artifact_id, contents.len, checksum, cancellation);
                var pin = try self.verifiedObjectPinAlloc(alloc, artifact_id, contents.len, null);
                defer if (pin) |*value| value.deinit(alloc);
                return .{
                    .provider_version = if (pin) |value| if (value.version_id) |version| try alloc.dupe(u8, version) else null else null,
                    .artifact_id = artifact_id,
                    .byte_len = @intCast(contents.len),
                    .checksum = checksum,
                };
            },
            else => |normalized| return normalized,
        };
        defer result.deinit(alloc);
        try self.captureGeneration(artifact_id, contents.len, result.version_id, cancellation);

        return .{
            .provider_version = if (result.version_id) |version| if (!std.mem.eql(u8, version, "null")) try alloc.dupe(u8, version) else null else null,
            .artifact_id = artifact_id,
            .byte_len = @intCast(contents.len),
            .checksum = checksum,
        };
    }

    fn putHosted(self: *ObjectStore, alloc: std.mem.Allocator, scope: ?artifact_store.UploadScope, contents: []const u8, cancellation: CancellationToken) !artifact_store.ArtifactMetadata {
        try cancellation.check();
        try self.requirePublication();
        const checksum = try sha256StringWithCancellationAlloc(alloc, contents, cancellation);
        errdefer alloc.free(checksum);
        const id = if (scope) |value| try alloc.dupe(u8, &try value.artifactId(checksum)) else try makeArtifactIdAlloc(alloc, checksum);
        errdefer alloc.free(id);
        const key = try keyForArtifactIdAlloc(alloc, self.prefix, id);
        defer alloc.free(key);
        var result = self.client.putObject(self.bucket, key, contents, .{
            .if_none_match = true,
            .content_type = "application/octet-stream",
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| switch (err) {
            error.PreconditionFailed => {
                const existing = try self.getBoundedAllocWithCancellation(alloc, id, contents.len, cancellation);
                defer alloc.free(existing);
                if (!std.mem.eql(u8, existing, contents)) return error.ArtifactIntegrityMismatch;
                return .{ .artifact_id = id, .checksum = checksum, .byte_len = contents.len };
            },
            else => return err,
        };
        defer result.deinit(self.client.allocator);
        return .{ .artifact_id = id, .checksum = checksum, .byte_len = contents.len };
    }

    pub fn getAlloc(self: *ObjectStore, alloc: std.mem.Allocator, artifact_id: []const u8) ![]u8 {
        return try self.getAllocWithCancellation(alloc, artifact_id, .none);
    }

    pub fn getAllocWithCancellation(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        cancellation: CancellationToken,
    ) ![]u8 {
        try cancellation.check();
        const selector_allocator = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(alloc);
        const selected_generation = try self.generation(selector_allocator, artifact_id, cancellation);
        defer if (selected_generation) |value| selector_allocator.free(value);
        const key = try keyForArtifactIdAlloc(self.alloc, self.prefix, artifact_id);
        defer self.alloc.free(key);
        var result = self.client.getObject(self.bucket, key, .{
            .version_id = selected_generation,
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| return normalizeCancellationError(err, cancellation);
        defer result.deinit(self.client.allocator);
        try cancellation.check();
        return try dupeWithCancellationAlloc(alloc, result.body, cancellation);
    }

    fn getBoundedAllocWithCancellation(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        expected_len: usize,
        cancellation: CancellationToken,
    ) ![]u8 {
        try cancellation.check();
        const selector_allocator = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(alloc);
        const selected_generation = try self.generation(selector_allocator, artifact_id, cancellation);
        defer if (selected_generation) |value| selector_allocator.free(value);
        const key = try keyForArtifactIdAlloc(alloc, self.prefix, artifact_id);
        defer alloc.free(key);
        var client = self.client;
        client.allocator = alloc;
        // Fetch the complete body: a prefix Range GET cannot prove object length.
        // The content-addressed identity is authenticated by the caller's hash.
        var result = client.getObject(self.bucket, key, .{
            .skip_metadata_probe = true,
            .max_response_bytes = @max(expected_len, 1),
            .version_id = selected_generation,
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| {
            if (err == error.ResponseTooLarge) return error.ArtifactIntegrityMismatch;
            return normalizeCancellationError(err, cancellation);
        };
        defer result.deinit(alloc);
        try cancellation.check();
        const body = result.body;
        result.body = &.{};
        return body;
    }

    pub fn getRangeAlloc(self: *ObjectStore, alloc: std.mem.Allocator, artifact_id: []const u8, offset: u64, len: usize) ![]u8 {
        return try self.getRangeAllocWithCancellation(alloc, artifact_id, offset, len, .none);
    }

    pub fn getRangeAllocWithCancellation(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        offset: u64,
        len: usize,
        cancellation: CancellationToken,
    ) ![]u8 {
        try cancellation.check();
        const selector_allocator = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(alloc);
        const selected_generation = try self.generation(selector_allocator, artifact_id, cancellation);
        defer if (selected_generation) |value| selector_allocator.free(value);
        const key = try keyForArtifactIdAlloc(self.alloc, self.prefix, artifact_id);
        defer self.alloc.free(key);
        var result = self.client.getObject(self.bucket, key, .{
            .range = .{ .offset = offset, .length = len },
            .skip_metadata_probe = true,
            .max_response_bytes = len,
            .version_id = selected_generation,
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| return normalizeCancellationError(err, cancellation);
        defer result.deinit(self.client.allocator);
        try cancellation.check();
        return try dupeWithCancellationAlloc(alloc, result.body, cancellation);
    }

    pub fn getVerifiedRangeAllocWithCancellation(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        expected_byte_len: u64,
        expected_checksum: []const u8,
        offset: u64,
        len: usize,
        cancellation: CancellationToken,
    ) ![]u8 {
        return self.getVerifiedRangeWithBudget(alloc, artifact_id, expected_byte_len, expected_checksum, offset, len, cancellation, null);
    }

    fn getVerifiedRangeWithBudget(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        expected_byte_len: u64,
        expected_checksum: []const u8,
        offset: u64,
        len: usize,
        cancellation: CancellationToken,
        remaining: ?*u64,
    ) ![]u8 {
        try cancellation.check();
        const selector_allocator = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(alloc);
        const selected_generation = try self.generation(selector_allocator, artifact_id, cancellation);
        defer if (selected_generation) |value| selector_allocator.free(value);
        const checksum = try artifact_store.sha256ChecksumFromArtifactId(artifact_id);
        if (!std.mem.eql(u8, checksum, expected_checksum)) return error.ArtifactIntegrityMismatch;
        const end = std.math.add(u64, offset, std.math.cast(u64, len) orelse return error.InvalidRange) catch return error.InvalidRange;
        if (end > expected_byte_len) return error.InvalidRange;

        if (comptime @import("builtin").os.tag != .freestanding) if (self.fs_client) |fs| if (fs.requiresAuthenticatedPages()) {
            if (selected_generation != null) return error.ArtifactIdentityUnavailable;
            const name = try keyForArtifactIdAlloc(selector_allocator, self.prefix, artifact_id);
            defer selector_allocator.free(name);
            // The artifact API prepaid the logical length. Reconcile it with
            // actual ciphertext I/O, including header, footer and partial pages.
            var physical = if (remaining) |budget| budget.* +| len else 0;
            defer if (remaining) |budget| {
                budget.* = @min(budget.*, physical);
            };
            return fs.authenticatedRange(alloc, self.bucket, name, expected_byte_len, expected_checksum, offset, len, objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn), if (remaining != null) &physical else null) catch |err| switch (err) {
                error.FileNotFound, error.CorruptObject, error.InvalidTableFile, error.UnsupportedVersion, error.AuthenticationFailed, error.Overflow, error.UnsupportedObjectFormat => error.ArtifactIntegrityMismatch,
                else => normalizeCancellationError(err, cancellation),
            };
        };
        var pin = (try self.verifiedObjectPinAlloc(alloc, artifact_id, expected_byte_len, selected_generation)) orelse blk: {
            try self.verifyContentWithBudget(alloc, artifact_id, expected_byte_len, expected_checksum, cancellation, remaining);
            break :blk (try self.verifiedObjectPinAlloc(alloc, artifact_id, expected_byte_len, selected_generation)) orelse
                return error.ArtifactIdentityUnavailable;
        };
        defer pin.deinit(alloc);

        const key = try keyForArtifactIdAlloc(self.alloc, self.prefix, artifact_id);
        defer self.alloc.free(key);
        var result = self.client.getObject(self.bucket, key, .{
            .range = .{ .offset = offset, .length = len },
            .version_id = pin.version_id,
            .if_match_etag = pin.etag,
            .skip_metadata_probe = true,
            .max_response_bytes = len,
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| switch (normalizeCancellationError(err, cancellation)) {
            error.PreconditionFailed, error.FileNotFound => return error.ArtifactIntegrityMismatch,
            else => |normalized| return normalized,
        };
        defer result.deinit(self.client.allocator);
        if (result.body.len != len) return error.ArtifactIntegrityMismatch;
        try cancellation.check();
        return try dupeWithCancellationAlloc(alloc, result.body, cancellation);
    }

    pub fn stat(self: *ObjectStore, alloc: std.mem.Allocator, artifact_id: []const u8) !artifact_store.ArtifactMetadata {
        return try self.statWithCancellation(alloc, artifact_id, .none);
    }

    pub fn statWithCancellation(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        cancellation: CancellationToken,
    ) !artifact_store.ArtifactMetadata {
        try cancellation.check();
        const selector_allocator = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(alloc);
        const selected_generation = try self.generation(selector_allocator, artifact_id, cancellation);
        defer if (selected_generation) |value| selector_allocator.free(value);
        const checksum_value = try artifact_store.sha256ChecksumFromArtifactId(artifact_id);
        const checksum = try alloc.dupe(u8, checksum_value);
        errdefer alloc.free(checksum);
        const key = try keyForArtifactIdAlloc(alloc, self.prefix, artifact_id);
        defer alloc.free(key);
        var client = self.client;
        client.allocator = alloc;
        var meta = client.statObjectWithOptions(self.bucket, key, .{
            .version_id = selected_generation,
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| return normalizeCancellationError(err, cancellation);
        defer meta.deinit(alloc);
        try cancellation.check();
        return .{
            .artifact_id = try alloc.dupe(u8, artifact_id),
            .byte_len = meta.content_length,
            .checksum = checksum,
        };
    }

    pub fn verifyContent(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        expected_byte_len: u64,
        expected_checksum: []const u8,
        cancellation: CancellationToken,
    ) !void {
        return self.verifyContentWithBudget(alloc, artifact_id, expected_byte_len, expected_checksum, cancellation, null);
    }

    fn verifyContentWithBudget(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        expected_byte_len: u64,
        expected_checksum: []const u8,
        cancellation: CancellationToken,
        remaining: ?*u64,
    ) !void {
        const selector_allocator = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(alloc);
        const selected_generation = try self.generation(selector_allocator, artifact_id, cancellation);
        defer if (selected_generation) |selected| selector_allocator.free(selected);
        const checksum = try artifact_store.sha256ChecksumFromArtifactId(artifact_id);
        if (!std.mem.eql(u8, checksum, expected_checksum)) return error.ArtifactIntegrityMismatch;
        const key = try keyForArtifactIdAlloc(self.alloc, self.prefix, artifact_id);
        defer self.alloc.free(key);
        var meta = self.client.statObjectWithOptions(self.bucket, key, .{
            .version_id = selected_generation,
            .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
        }) catch |err| return normalizeCancellationError(err, cancellation);
        defer meta.deinit(self.client.allocator);
        if (meta.content_length != expected_byte_len) return error.ArtifactIntegrityMismatch;
        if (meta.checksum_scope == .object) {
            if (meta.checksum) |native| {
                if (native.checksum_type == .full_object) switch (native.algorithm) {
                    .sha256_hex => {
                        if (!std.ascii.eqlIgnoreCase(native.value, expected_checksum)) return error.ArtifactIntegrityMismatch;
                        const identity = metadataIdentity(meta) orelse return error.ArtifactIdentityUnavailable;
                        try self.rememberVerifiedObject(artifact_id, expected_byte_len, identity, meta.version_id, meta.etag);
                        return;
                    },
                    .sha256_base64 => {
                        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
                        _ = std.fmt.hexToBytes(&digest, expected_checksum) catch return error.ArtifactIntegrityMismatch;
                        var encoded: [std.base64.standard.Encoder.calcSize(digest.len)]u8 = undefined;
                        const value = std.base64.standard.Encoder.encode(&encoded, &digest);
                        if (!std.mem.eql(u8, native.value, value)) return error.ArtifactIntegrityMismatch;
                        const identity = metadataIdentity(meta) orelse return error.ArtifactIdentityUnavailable;
                        try self.rememberVerifiedObject(artifact_id, expected_byte_len, identity, meta.version_id, meta.etag);
                        return;
                    },
                    else => {},
                };
            }
        }

        const identity = metadataIdentity(meta);
        if (identity) |value| {
            lockAtomic(&self.verified_mu);
            if (self.verified_objects.get(artifact_id)) |cached| {
                if (cached.byte_len == expected_byte_len and std.mem.eql(u8, &cached.identity, &value)) {
                    self.verified_mu.unlock();
                    try cancellation.check();
                    try self.captureGeneration(artifact_id, expected_byte_len, meta.version_id, cancellation);
                    return;
                }
            }
            self.verified_mu.unlock();
        }

        // Providers without a comparable SHA-256 metadata checksum are read in
        // bounded ranges pinned to the provider identity when one is exposed.
        // The final digest is authoritative and memory remains O(1).
        if (remaining) |budget| try artifact_store.chargeReadBudget(budget, expected_byte_len);
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        const chunk_bytes: u64 = 8 * 1024 * 1024;
        var offset: u64 = 0;
        while (offset < expected_byte_len) {
            try cancellation.check();
            const len = @min(chunk_bytes, expected_byte_len - offset);
            var part = self.client.getObject(self.bucket, key, .{
                .range = .{ .offset = offset, .length = len },
                .version_id = meta.version_id,
                .if_match_etag = meta.etag,
                .skip_metadata_probe = true,
                .max_response_bytes = @intCast(len),
                .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
            }) catch |err| return normalizeCancellationError(err, cancellation);
            defer part.deinit(self.client.allocator);
            if (part.body.len != len) return error.ArtifactIntegrityMismatch;
            hasher.update(part.body);
            offset += len;
        }
        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
        hasher.final(&digest);
        const actual = std.fmt.bytesToHex(digest, .lower);
        if (!std.mem.eql(u8, &actual, expected_checksum)) return error.ArtifactIntegrityMismatch;
        try cancellation.check();
        const value = identity orelse return error.ArtifactIdentityUnavailable;
        try self.rememberVerifiedObject(artifact_id, expected_byte_len, value, meta.version_id, meta.etag);
    }

    pub fn delete(self: *ObjectStore, artifact_id: []const u8) !void {
        return self.deleteWithCancellation(artifact_id, .none);
    }
    pub fn deleteWithCancellation(self: *ObjectStore, artifact_id: []const u8, token: CancellationToken) !void {
        try token.check();
        if (self.read_only) return error.ArtifactStoreReadOnly;
        if (self.local_inventory) |*fs| if (try artifact_store.uploadScopeFromArtifactId(artifact_id)) |scope| try @import("retained_closure.zig").invalidate(fs, scope, token);
        const key = try keyForArtifactIdAlloc(self.alloc, self.prefix, artifact_id);
        defer self.alloc.free(key);
        if (try self.usesObjectVersions(token)) {
            try self.deleteVersions(key, token);
        } else try self.client.deleteObject(self.bucket, key, .{ .cancellation = objectstore.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) });
        if (self.local_inventory) |*fs| try @import("retained_closure.zig").forget(fs, artifact_id);
        lockAtomic(&self.verified_mu);
        defer self.verified_mu.unlock();
        if (self.verified_objects.fetchRemove(artifact_id)) |removed| {
            self.alloc.free(removed.key);
            var value = removed.value;
            value.deinit(self.alloc);
        }
    }

    /// Called only after the collector proved this artifact name is absent
    /// from every live closure. Never issue a current-name delete marker.
    fn deleteVersions(self: *ObjectStore, key: []const u8, token: CancellationToken) !void {
        var deleted: usize = 0;
        while (true) {
            try token.check();
            const remote_token = objectstore.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn);
            var page = try self.client.listObjectVersions(self.bucket, .{ .prefix = key, .max_keys = 128, .cancellation = remote_token });
            defer page.deinit(self.client.allocator);
            var found = false;
            var protected = false;
            for (page.entries) |entry| {
                try token.check();
                if (!std.mem.eql(u8, entry.key, key)) continue;
                found = true;
                if (deleted == 256) return error.ArtifactVersionDeletionPaused;
                self.client.deleteObject(self.bucket, key, .{ .version_id = entry.version_id, .cancellation = remote_token }) catch |err| switch (err) {
                    error.FileNotFound => {},
                    error.AccessDenied, error.PreconditionFailed => {
                        const proof = try self.client.versionRetention(self.bucket, key, entry.version_id, remote_token);
                        if (proof == null) return err;
                        protected = true;
                    },
                    else => return err,
                };
                deleted += 1;
            }
            if (protected) return error.ArtifactRetentionActive;
            if (!found) return;
        }
    }

    fn rememberVerifiedObject(
        self: *ObjectStore,
        artifact_id: []const u8,
        byte_len: u64,
        identity: [32]u8,
        version_id: ?[]const u8,
        etag: ?[]const u8,
    ) !void {
        if (version_id == null and etag == null) return error.ArtifactIdentityUnavailable;
        try self.captureGeneration(artifact_id, byte_len, version_id, .none);
        const owned_id = try self.alloc.dupe(u8, artifact_id);
        errdefer self.alloc.free(owned_id);
        const owned_version_id = if (version_id) |value| try self.alloc.dupe(u8, value) else null;
        errdefer if (owned_version_id) |value| self.alloc.free(value);
        const owned_etag = if (etag) |value| try self.alloc.dupe(u8, value) else null;
        errdefer if (owned_etag) |value| self.alloc.free(value);
        lockAtomic(&self.verified_mu);
        defer self.verified_mu.unlock();
        if (!self.verified_objects.contains(artifact_id) and self.verified_objects.count() >= verified_object_cache_limit) {
            var iterator = self.verified_objects.keyIterator();
            if (iterator.next()) |victim| {
                const removed = self.verified_objects.fetchRemove(victim.*).?;
                self.alloc.free(removed.key);
                var value = removed.value;
                value.deinit(self.alloc);
            }
        }
        const gop = try self.verified_objects.getOrPut(self.alloc, owned_id);
        if (gop.found_existing) {
            self.alloc.free(owned_id);
            gop.value_ptr.deinit(self.alloc);
        } else gop.key_ptr.* = owned_id;
        gop.value_ptr.* = .{
            .byte_len = byte_len,
            .identity = identity,
            .version_id = owned_version_id,
            .etag = owned_etag,
        };
    }

    fn verifiedObjectPinAlloc(
        self: *ObjectStore,
        alloc: std.mem.Allocator,
        artifact_id: []const u8,
        expected_byte_len: u64,
        generation_id: ?[]const u8,
    ) !?VerifiedObjectPin {
        lockAtomic(&self.verified_mu);
        defer self.verified_mu.unlock();
        const verified = self.verified_objects.get(artifact_id) orelse return null;
        if (verified.byte_len != expected_byte_len) return null;
        if (generation_id) |expected| if (verified.version_id == null or !std.mem.eql(u8, expected, verified.version_id.?)) return null;
        const version_id = if (verified.version_id) |value| try alloc.dupe(u8, value) else null;
        errdefer if (version_id) |value| alloc.free(value);
        const etag = if (verified.etag) |value| try alloc.dupe(u8, value) else null;
        return .{ .version_id = version_id, .etag = etag };
    }

    fn visitScopedUploads(self: *ObjectStore, domain: [32]u8, visitor: artifact_store.ScopedUploadVisitor, cancellation: CancellationToken) !void {
        if (!self.read_only and visitor.checkpoint != null) if (self.local_inventory) |*inventory| {
            var local_store = inventory.artifactStore();
            return local_store.visitScopedUploads(domain, visitor, cancellation);
        };
        const prefix = if (self.prefix.len == 0)
            try std.fmt.allocPrint(self.alloc, "graph/{s}/", .{std.fmt.bytesToHex(&domain, .lower)})
        else
            try std.fmt.allocPrint(self.alloc, "{s}/graph/{s}/", .{ self.prefix, std.fmt.bytesToHex(&domain, .lower) });
        defer self.alloc.free(prefix);
        if (try self.usesObjectVersions(cancellation)) return self.visitVersionedScopes(domain, prefix, visitor, cancellation);
        const start = if (visitor.after_suffix) |after| try std.mem.concat(self.alloc, u8, &.{ prefix, after }) else null;
        defer if (start) |key| self.alloc.free(key);
        var visited: usize = 0;
        var token: ?[]u8 = null;
        defer if (token) |value| self.alloc.free(value);
        while (true) {
            try cancellation.check();
            var page = try self.client.listObjects(self.bucket, .{
                .prefix = prefix,
                .recursive = true,
                .max_keys = 256,
                .continuation_token = token,
                .start_after = if (token == null) start else null,
                .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn),
            });
            defer page.deinit(self.client.allocator);
            var next = if (page.next_continuation_token) |value| try self.alloc.dupe(u8, value) else null;
            errdefer if (next) |value| self.alloc.free(value);
            if (token != null and next != null and std.mem.eql(u8, token.?, next.?)) return error.InvalidContinuationToken;
            for (page.entries) |entry| {
                try cancellation.check();
                if (!std.mem.startsWith(u8, entry.key, prefix)) return error.InvalidArtifactId;
                const suffix = entry.key[prefix.len..];
                if (suffix.len != 97 or suffix[32] != '/') continue;
                var encoded_attempt: [16]u8 = undefined;
                _ = std.fmt.hexToBytes(&encoded_attempt, suffix[0..32]) catch return error.InvalidArtifactId;
                const fence = std.mem.readInt(u64, encoded_attempt[0..8], .big);
                if (visitor.exclude_attempt) |excluded| if (std.mem.eql(u8, &excluded, &encoded_attempt)) continue;
                if (visitor.only_attempt) |only| if (!std.mem.eql(u8, &only, &encoded_attempt)) continue;
                if (fence < visitor.fencing_floor) continue;
                if (visitor.fencing_cutoff) |cutoff| if (fence >= cutoff) return;
                if (visitor.max_entries) |maximum| if (visited == maximum) return error.ArtifactEnumerationPaused;
                try artifact_store.visitScopedSuffix(domain, suffix, visitor);
                visited += 1;
            }
            if (token) |value| self.alloc.free(value);
            token = next;
            next = null;
            if (token == null) return;
        }
    }

    fn visitVersionedScopes(self: *ObjectStore, domain: [32]u8, prefix: []const u8, visitor: artifact_store.ScopedUploadVisitor, cancellation: CancellationToken) !void {
        const Position = struct { key: ?[]const u8 = null, version: ?[]const u8 = null, page_token: ?[]const u8 = null };
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        var position: Position = if (visitor.continuation) |bytes| record_reader.parseFromSliceLeaky(Position, arena.allocator(), bytes, .{ .allocate = .alloc_always }) catch .{} else .{};
        const start = if (visitor.after_suffix) |after| try std.mem.concat(self.alloc, u8, &.{ prefix, after }) else null;
        defer if (start) |value| self.alloc.free(value);
        var visited: usize = 0;
        while (true) {
            try cancellation.check();
            var page = try self.client.listObjectVersions(self.bucket, .{ .prefix = prefix, .max_keys = 256, .key_marker = position.key, .version_id_marker = position.version, .continuation_token = position.page_token, .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn) });
            defer page.deinit(self.client.allocator);
            for (page.entries) |entry| {
                try cancellation.check();
                if (!std.mem.startsWith(u8, entry.key, prefix)) return error.InvalidArtifactId;
                if (start) |after| if (std.mem.order(u8, entry.key, after) != .gt) continue;
                const suffix = entry.key[prefix.len..];
                if (suffix.len != 97 or suffix[32] != '/') continue;
                var attempt: [16]u8 = undefined;
                _ = std.fmt.hexToBytes(&attempt, suffix[0..32]) catch return error.InvalidArtifactId;
                const fence = std.mem.readInt(u64, attempt[0..8], .big);
                if (visitor.exclude_attempt) |excluded| if (std.mem.eql(u8, &excluded, &attempt)) continue;
                if (visitor.only_attempt) |only| if (!std.mem.eql(u8, &only, &attempt)) continue;
                if (fence < visitor.fencing_floor) continue;
                if (visitor.fencing_cutoff) |cutoff| if (fence >= cutoff) return;
                if (visitor.max_entries) |maximum| if (visited == maximum) return error.ArtifactEnumerationPaused;
                try artifact_store.visitScopedSuffix(domain, suffix, visitor);
                visited += 1;
            }
            if (!page.is_truncated) return;
            const next: Position = .{ .key = page.next_key_marker, .version = page.next_version_id_marker, .page_token = page.next_continuation_token };
            if (next.key == null and next.page_token == null) return error.InvalidListVersionsResponse;
            const encoded = try std.json.Stringify.valueAlloc(self.alloc, next, .{});
            defer self.alloc.free(encoded);
            const previous = try std.json.Stringify.valueAlloc(self.alloc, position, .{});
            defer self.alloc.free(previous);
            if (std.mem.eql(u8, encoded, previous)) return error.InvalidContinuationToken;
            // No page-sized strings accumulate in the parent's operation arena.
            _ = arena.reset(.free_all);
            position = try record_reader.parseFromSliceLeaky(Position, arena.allocator(), encoded, .{ .allocate = .alloc_always });
            if (visitor.checkpoint) |checkpoint| try checkpoint(visitor.ptr, encoded);
        }
    }

    fn retentionWitness(raw: *anyopaque, scope: artifact_store.UploadScope, token: CancellationToken) !?artifact_store.RetentionWitness {
        const self: *ObjectStore = @ptrCast(@alignCast(raw));
        if (self.local_inventory) |*fs| return @import("retained_closure.zig").witness(fs, scope, token);
        return @import("remote_retained_closure.zig").witness(self, scope, token);
    }
    fn retainedClosure(raw: *anyopaque, id: []const u8, token: CancellationToken) !bool {
        const self: *ObjectStore = @ptrCast(@alignCast(raw));
        if (self.cloud_certificate_until_ms != 0) {
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(id, &digest, .{});
            for (self.cloud_certified_roots) |root| if (std.mem.eql(u8, &root, &digest)) {
                const now = (try self.client.providerTime(self.bucket, objectstore.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn))) orelse return false;
                return now +| 60_000 < self.cloud_certificate_until_ms;
            };
        }
        if (self.local_inventory) |*fs| return @import("retained_closure.zig").retained(fs, id, token);
        return @import("remote_retained_closure.zig").retained(self, id, token);
    }
    fn rememberClosure(raw: *anyopaque, id: []const u8, witnesses: []const artifact_store.RetentionWitness, token: CancellationToken) !void {
        const self: *ObjectStore = @ptrCast(@alignCast(raw));
        if (self.read_only) return;
        if (self.local_inventory) |*fs| return @import("retained_closure.zig").remember(fs, id, witnesses, token);
        try @import("remote_retained_closure.zig").remember(self, id, witnesses, token);
    }
    fn inheritClosure(raw: *anyopaque, id: []const u8, previous: ?[]const u8, scope: artifact_store.UploadScope, token: CancellationToken) !void {
        const self: *ObjectStore = @ptrCast(@alignCast(raw));
        if (self.read_only) return;
        if (self.local_inventory) |*fs| return fs.retention.inherit(fs, id, previous, scope, token);
        try self.remote_retention.inherit(self, id, previous, scope, token);
    }
    fn sealClosures(raw: *anyopaque, token: CancellationToken) !void {
        const self: *ObjectStore = @ptrCast(@alignCast(raw));
        if (self.read_only) return;
        if (self.local_inventory) |*fs| return fs.retention.seal(fs, token);
        try self.remote_retention.seal(self, token);
    }

    fn objectStore(raw: *anyopaque) *ObjectStore {
        return @ptrCast(@alignCast(raw));
    }
    // Hosted stores retain object-backed immutable writes and reads. Native
    // filesystem retention and versioned-generation capabilities are absent;
    // deletion requires a separately implemented hosted collection protocol.
    const hosted_vtable: artifact_store.ArtifactStore.VTable = .{
        .deinit = erasedDeinit,
        .put = erasedPut,
        .put_with_cancellation = erasedPutWithCancellation,
        .put_scoped = erasedPutScoped,
        .put_scoped_many = if (@import("builtin").os.tag == .freestanding) erasedPutScopedMany else null,
        .delete = hostedDeleteUnsupported,
        .get_alloc = erasedGetAlloc,
        .get_alloc_with_cancellation = erasedGetAllocWithCancellation,
        .get_bounded_alloc_with_cancellation = erasedGetBoundedAllocWithCancellation,
        .get_range_alloc = erasedGetRangeAlloc,
        .get_range_alloc_with_cancellation = erasedGetRangeAllocWithCancellation,
        .stat = erasedStat,
        .stat_with_cancellation = erasedStatWithCancellation,
    };
    fn hostedDeleteUnsupported(_: *anyopaque, _: []const u8) !void {
        return error.HostedMaintenanceUnsupported;
    }

    const vtable: artifact_store.ArtifactStore.VTable = .{
        .object_store = objectStore,
        .retention_witness = retentionWitness,
        .retained_closure = retainedClosure,
        .remember_closure = rememberClosure,
        .inherit_closure = inheritClosure,
        .seal_closures = sealClosures,
        .deinit = erasedDeinit,
        .put = erasedPut,
        .put_with_cancellation = erasedPutWithCancellation,
        .put_scoped = erasedPutScoped,
        .put_scoped_many = if (@import("builtin").os.tag == .freestanding) erasedPutScopedMany else null,
        .visit_scoped_uploads = erasedVisitScopedUploads,
        .reclaim_retired_scoped_inventory = erasedReclaimRetiredScopedInventory,
        .get_alloc = erasedGetAlloc,
        .get_alloc_with_cancellation = erasedGetAllocWithCancellation,
        .get_bounded_alloc_with_cancellation = erasedGetBoundedAllocWithCancellation,
        .get_range_alloc = erasedGetRangeAlloc,
        .get_range_alloc_with_cancellation = erasedGetRangeAllocWithCancellation,
        .get_verified_range_alloc_with_cancellation = erasedGetVerifiedRangeAllocWithCancellation,
        .get_verified_range_alloc_with_budget = erasedGetVerifiedRangeWithBudget,
        .stat = erasedStat,
        .stat_with_cancellation = erasedStatWithCancellation,
        .verify_content = erasedVerifyContent,
        .delete = erasedDelete,
        .delete_with_cancellation = erasedDeleteWithCancellation,
    };

    fn erasedDeinit(_: std.mem.Allocator, ptr: *anyopaque) void {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        self.deinit();
    }

    fn erasedPut(ptr: *anyopaque, alloc: std.mem.Allocator, contents: []const u8) !artifact_store.ArtifactMetadata {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.put(alloc, contents);
    }

    fn erasedPutWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, contents: []const u8, cancellation: CancellationToken) !artifact_store.ArtifactMetadata {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.putWithCancellation(alloc, contents, cancellation);
    }

    fn erasedPutScopedMany(raw: *anyopaque, alloc: std.mem.Allocator, scope: artifact_store.UploadScope, contents: []const []const u8, cancellation: CancellationToken) ![]artifact_store.ArtifactMetadata {
        const self: *ObjectStore = @ptrCast(@alignCast(raw));
        try self.requirePublication();
        try cancellation.check();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const metadata = try alloc.alloc(artifact_store.ArtifactMetadata, contents.len);
        var initialized: usize = 0;
        errdefer {
            for (metadata[0..initialized]) |*item| item.deinit(alloc);
            alloc.free(metadata);
        }
        var requests: [8]objectstore.PutObjectRequest = undefined;
        var count: usize = 0;
        for (contents, metadata) |bytes, *item| {
            try cancellation.check();
            item.* = meta: {
                const checksum = try sha256StringWithCancellationAlloc(alloc, bytes, cancellation);
                errdefer alloc.free(checksum);
                break :meta .{ .checksum = checksum, .artifact_id = try alloc.dupe(u8, &try scope.artifactId(checksum)), .byte_len = bytes.len };
            };
            initialized += 1;
            const key = try keyForArtifactIdAlloc(arena.allocator(), self.prefix, item.artifact_id);
            const duplicate = for (requests[0..count]) |request| {
                if (std.mem.eql(u8, request.key, key)) break true;
            } else false;
            if (duplicate) continue;
            requests[count] = .{ .key = key, .body = bytes, .options = .{ .if_none_match = true, .content_type = "application/octet-stream", .cancellation = objectstore.CancellationToken.fromCallback(cancellation.ptr, cancellation.is_cancelled_fn) } };
            count += 1;
        }
        const uploaded = try self.client.putObjects(self.bucket, requests[0..count]);
        defer {
            for (uploaded) |*item| item.deinit(self.client.allocator);
            self.client.allocator.free(uploaded);
        }
        try cancellation.check();
        return metadata;
    }

    fn erasedPutScoped(ptr: *anyopaque, alloc: std.mem.Allocator, scope: artifact_store.UploadScope, contents: []const u8, cancellation: CancellationToken) !artifact_store.ArtifactMetadata {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return self.putInScope(alloc, scope, contents, cancellation);
    }

    fn erasedReclaimRetiredScopedInventory(raw: *anyopaque, domain: [32]u8, floor: u64, cutoff: u64, cancellation: CancellationToken) !void {
        const self: *ObjectStore = @ptrCast(@alignCast(raw));
        if (self.read_only) return error.ArtifactStoreReadOnly;
        if (self.local_inventory) |*inventory| {
            var store = inventory.artifactStore();
            try store.reclaimRetiredScopedInventory(domain, floor, cutoff, cancellation);
        }
    }

    fn erasedVisitScopedUploads(ptr: *anyopaque, domain: [32]u8, visitor: artifact_store.ScopedUploadVisitor, cancellation: CancellationToken) !void {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return self.visitScopedUploads(domain, visitor, cancellation);
    }

    fn erasedGetAlloc(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8) ![]u8 {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.getAlloc(alloc, artifact_id);
    }

    fn erasedGetAllocWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, cancellation: CancellationToken) ![]u8 {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.getAllocWithCancellation(alloc, artifact_id, cancellation);
    }

    fn erasedGetBoundedAllocWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, expected_len: usize, cancellation: CancellationToken) ![]u8 {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return self.getBoundedAllocWithCancellation(alloc, artifact_id, expected_len, cancellation);
    }

    fn erasedGetRangeAlloc(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, offset: u64, len: usize) ![]u8 {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.getRangeAlloc(alloc, artifact_id, offset, len);
    }

    fn erasedGetRangeAllocWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, offset: u64, len: usize, cancellation: CancellationToken) ![]u8 {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.getRangeAllocWithCancellation(alloc, artifact_id, offset, len, cancellation);
    }

    fn erasedGetVerifiedRangeAllocWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, expected_byte_len: u64, expected_checksum: []const u8, offset: u64, len: usize, cancellation: CancellationToken) ![]u8 {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.getVerifiedRangeAllocWithCancellation(alloc, artifact_id, expected_byte_len, expected_checksum, offset, len, cancellation);
    }

    fn erasedDeleteWithCancellation(ptr: *anyopaque, id: []const u8, token: CancellationToken) !void {
        return @as(*ObjectStore, @ptrCast(@alignCast(ptr))).deleteWithCancellation(id, token);
    }
    fn erasedStat(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8) !artifact_store.ArtifactMetadata {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.stat(alloc, artifact_id);
    }

    fn erasedStatWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, cancellation: CancellationToken) !artifact_store.ArtifactMetadata {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return try self.statWithCancellation(alloc, artifact_id, cancellation);
    }

    fn erasedVerifyContent(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, expected_byte_len: u64, expected_checksum: []const u8, cancellation: CancellationToken) !void {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        try self.verifyContent(alloc, artifact_id, expected_byte_len, expected_checksum, cancellation);
    }

    fn erasedGetVerifiedRangeWithBudget(ptr: *anyopaque, alloc: std.mem.Allocator, artifact_id: []const u8, byte_len: u64, checksum: []const u8, offset: u64, len: usize, cancellation: CancellationToken, remaining: *u64) ![]u8 {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        return self.getVerifiedRangeWithBudget(alloc, artifact_id, byte_len, checksum, offset, len, cancellation, remaining);
    }

    fn erasedDelete(ptr: *anyopaque, artifact_id: []const u8) !void {
        const self: *ObjectStore = @ptrCast(@alignCast(ptr));
        try self.delete(artifact_id);
    }
};

fn normalizeCancellationError(err: anyerror, cancellation: CancellationToken) anyerror {
    // Recover typed lease loss from the transport's boolean-only callback.
    if (err == error.Cancelled or err == error.Canceled) {
        cancellation.check() catch |reason| return reason;
    }
    return if (err == error.Cancelled) error.Canceled else err;
}

test "serverless objectstore cancellation preserves scoped lease failures" {
    var state: u8 = 0;
    const token = CancellationToken{ .ptr = &state, .check_fn = struct {
        fn check(_: *const anyopaque) !void {
            return error.WorkLeaseLost;
        }
    }.check };
    try std.testing.expectEqual(error.WorkLeaseLost, normalizeCancellationError(error.Cancelled, token));
    try std.testing.expectEqual(error.WorkLeaseLost, normalizeCancellationError(error.Canceled, token));
    try std.testing.expectEqual(error.Canceled, normalizeCancellationError(error.Cancelled, .none));
    try std.testing.expectEqual(error.Timeout, normalizeCancellationError(error.Timeout, token));
}

fn dupeWithCancellationAlloc(
    alloc: std.mem.Allocator,
    source: []const u8,
    cancellation: CancellationToken,
) ![]u8 {
    const out = try alloc.alloc(u8, source.len);
    errdefer alloc.free(out);
    const cancellation_chunk_bytes = 1024 * 1024;
    var copied: usize = 0;
    while (copied < source.len) {
        try cancellation.check();
        const chunk_len = @min(cancellation_chunk_bytes, source.len - copied);
        @memcpy(out[copied..][0..chunk_len], source[copied..][0..chunk_len]);
        copied += chunk_len;
    }
    try cancellation.check();
    return out;
}

fn sha256StringAlloc(alloc: std.mem.Allocator, contents: []const u8) ![]u8 {
    return sha256StringWithCancellationAlloc(alloc, contents, .none);
}

fn sha256StringWithCancellationAlloc(alloc: std.mem.Allocator, contents: []const u8, cancellation: CancellationToken) ![]u8 {
    var digest: [32]u8 = undefined;
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    const chunk_bytes = 1024 * 1024;
    var offset: usize = 0;
    while (offset < contents.len) {
        try cancellation.check();
        const len = @min(chunk_bytes, contents.len - offset);
        hasher.update(contents[offset..][0..len]);
        offset += len;
    }
    hasher.final(&digest);

    const out = try alloc.alloc(u8, 64);
    for (digest, 0..) |byte, idx| {
        out[idx * 2] = hexNibble(byte >> 4);
        out[idx * 2 + 1] = hexNibble(byte & 0x0f);
    }
    return out;
}

fn makeArtifactIdAlloc(alloc: std.mem.Allocator, checksum: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "sha256:{s}", .{checksum});
}

fn metadataIdentity(meta: objectstore.ObjectMetadata) ?[std.crypto.hash.sha2.Sha256.digest_length]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var has_identity = false;
    if (meta.version_id) |value| {
        hashIdentityField(&hasher, 1, value);
        has_identity = true;
    }
    if (meta.etag) |value| {
        hashIdentityField(&hasher, 2, value);
        has_identity = true;
    }
    if (meta.checksum) |checksum| {
        var algorithm: u64 = @backingInt(checksum.algorithm);
        var checksum_type: u64 = @backingInt(checksum.checksum_type);
        hashIdentityField(&hasher, 3, std.mem.asBytes(&algorithm));
        hashIdentityField(&hasher, 4, std.mem.asBytes(&checksum_type));
        hashIdentityField(&hasher, 5, checksum.value);
        has_identity = true;
    }
    if (!has_identity) return null;
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return digest;
}

fn hashIdentityField(hasher: *std.crypto.hash.sha2.Sha256, tag: u8, value: []const u8) void {
    hasher.update(&.{tag});
    var len: u64 = value.len;
    hasher.update(std.mem.asBytes(&len));
    hasher.update(value);
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    while (!mutex.tryLock()) std.atomic.spinLoopHint();
}

fn keyForChecksumAlloc(alloc: std.mem.Allocator, prefix: []const u8, checksum: []const u8) ![]u8 {
    try artifact_store.validateSha256Checksum(checksum);
    if (prefix.len == 0) return try std.fmt.allocPrint(alloc, "sha256/{s}/{s}", .{ checksum[0..2], checksum[2..] });
    return try std.fmt.allocPrint(alloc, "{s}/sha256/{s}/{s}", .{ prefix, checksum[0..2], checksum[2..] });
}

fn keyForArtifactIdAlloc(alloc: std.mem.Allocator, prefix: []const u8, id: []const u8) ![]u8 {
    const checksum = try artifact_store.sha256ChecksumFromArtifactId(id);
    if (id.len == 71) return keyForChecksumAlloc(alloc, prefix, checksum);
    if (prefix.len == 0) return std.fmt.allocPrint(alloc, "graph/{s}/{s}/{s}", .{ id[78..142], id[143..175], checksum });
    return std.fmt.allocPrint(alloc, "{s}/graph/{s}/{s}/{s}", .{ prefix, id[78..142], id[143..175], checksum });
}

fn hexNibble(v: u8) u8 {
    return if (v < 10) '0' + v else 'a' + (v - 10);
}

test "serverless object artifacts inventory abandoned and late scoped uploads" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "scoped-uploads");
    defer cleanupTmp(path);
    const uri = try std.fmt.allocPrint(std.testing.allocator, "file://{s}", .{std.mem.span(path)});
    defer std.testing.allocator.free(uri);
    var store = try ObjectStore.initFileUri(std.testing.allocator, uri);
    defer store.deinit();
    var capability = store.artifactStore();
    try @import("scoped_upload_test.zig").exercise(&capability);
}

test "objectstore-backed artifacts store round-trips over file uri" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "artifacts");
    defer cleanupTmp(path);

    const uri = try std.fmt.allocPrint(std.testing.allocator, "file://{s}", .{std.mem.span(path)});
    defer std.testing.allocator.free(uri);

    var store_impl = try ObjectStore.initFileUri(std.testing.allocator, uri);
    var store = store_impl.artifactStore();
    defer store.deinit();

    var meta = try store.put("payload");
    defer meta.deinit(std.testing.allocator);
    var duplicate = try store.put("payload");
    defer duplicate.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings(meta.artifact_id, duplicate.artifact_id);
    const got = try store.getAlloc(meta.artifact_id);
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualStrings("payload", got);
}

test "objectstore-backed artifact readers preserve bucket provisioning authority" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    try std.testing.expectError(error.ArtifactBucketNotFound, ObjectStore.initWithClientOptions(alloc, memory.client(), "missing-bucket", "tenant/a", .{}));
    var memory_client = memory.client();
    try std.testing.expect(!(try memory_client.bucketExists("missing-bucket")));
    var impl = try ObjectStore.initWithClientOptions(alloc, memory.client(), "artifact-bucket", "tenant/a", .{ .ensure_bucket = true });
    defer impl.deinit();
    var reader = try ObjectStore.initWithClientOptions(alloc, memory.client(), "artifact-bucket", "tenant/a", .{ .read_only = true });
    defer reader.deinit();
    try std.testing.expectError(error.ArtifactStoreReadOnly, reader.put(alloc, "denied"));
    try std.testing.expectError(error.ArtifactStoreReadOnly, reader.delete("sha256:abcd"));
}

test "objectstore-backed configured adapters need object access without bucket metadata probes" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("objects-only");
    const Probe = struct {
        fn denied(_: *anyopaque, _: []const u8, _: objectstore.BucketOptions) anyerror!bool {
            return error.AccessDenied;
        }
    };
    var vtable = client.vtable.*;
    vtable.bucket_exists = Probe.denied;
    client.vtable = &vtable;
    try std.testing.expectError(error.AccessDenied, ObjectStore.initWithClientOptions(a, client, "objects-only", "tenant", .{}));
    // A provisioning request must still run its explicit existence check.
    try std.testing.expectError(error.AccessDenied, ObjectStore.initWithClientOptions(a, client, "missing", "tenant", .{ .ensure_bucket = true, .skip_bucket_probe = true }));
    var writer = try ObjectStore.initWithClientOptions(a, client, "objects-only", "tenant", .{ .skip_bucket_probe = true });
    defer writer.deinit();
    var write_store = writer.artifactStore();
    var ref = try write_store.put("object-scoped access");
    defer ref.deinit(a);
    var reader = try ObjectStore.initWithClientOptions(a, client, "objects-only", "tenant", .{ .skip_bucket_probe = true, .read_only = true });
    defer reader.deinit();
    var read_store = reader.artifactStore();
    const bytes = try read_store.getVerifiedAllocWithCancellation(ref.artifact_id, @intCast(ref.byte_len), ref.checksum, .none);
    defer a.free(bytes);
    try std.testing.expectEqualStrings("object-scoped access", bytes);
    try std.testing.expectError(error.ArtifactStoreReadOnly, read_store.put("denied"));
}

test "objectstore-backed artifacts reject malformed content addresses before I/O" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var impl = try ObjectStore.initWithClient(alloc, memory.client(), "bucket", "tenant/a");
    var store = impl.artifactStore();
    defer store.deinit();

    try std.testing.expectError(error.InvalidArtifactId, store.getAlloc("sha256:abcd"));
}

test "objectstore-backed artifacts store opens gs uri through parser with injected client" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var impl = try ObjectStore.initWithClient(alloc, memory.client(), "gcs-bucket", "tenant/a");
    var store = impl.artifactStore();
    defer store.deinit();

    var meta = try store.put("payload");
    defer meta.deinit(alloc);
    const got = try store.getAlloc(meta.artifact_id);
    defer alloc.free(got);
    try std.testing.expectEqualStrings("payload", got);
}

test "serverless objectstore-backed artifacts preserve distinct client and result allocators" {
    const result_alloc = std.testing.allocator;
    var client_buffer: [256 * 1024]u8 = undefined;
    var client_fba = std.heap.FixedBufferAllocator.init(&client_buffer);
    const client_alloc = client_fba.allocator();
    var memory = objectstore.MemoryClient.init(client_alloc);
    defer memory.deinit();
    var impl = try ObjectStore.initWithClient(result_alloc, memory.client(), "bucket", "tenant/a");
    var store = impl.artifactStore();
    defer store.deinit();

    var meta = try store.put("allocator-safe");
    defer meta.deinit(result_alloc);
    const got = try store.getAlloc(meta.artifact_id);
    defer result_alloc.free(got);
    try std.testing.expectEqualStrings("allocator-safe", got);
    const range = try store.getRangeAlloc(meta.artifact_id, 10, 4);
    defer result_alloc.free(range);
    try std.testing.expectEqualStrings("safe", range);
    var stat = try store.stat(meta.artifact_id);
    defer stat.deinit(result_alloc);
    try std.testing.expectEqual(@as(u64, "allocator-safe".len), stat.byte_len);
    try store.verifyContentWithCancellationUsingAllocator(result_alloc, meta.artifact_id, meta.byte_len, meta.checksum, .none);

    // A fixed buffer only reclaims its tail, so its cursor cannot prove that
    // metadata freed before a retained body was released is leak-free.
    var query_budget = @import("antfly_local_sources").storage_test_allocator.BoundedAllocator.init(result_alloc, 1024);
    defer std.debug.assert(query_budget.deinit() == 0);
    const query_alloc = query_budget.allocator();
    const verified = try store.getVerifiedAllocWithCancellationUsingAllocator(
        query_alloc,
        meta.artifact_id,
        meta.byte_len,
        meta.checksum,
        .none,
    );
    try std.testing.expectEqual(verified.len, query_budget.live);
    query_alloc.free(verified);
    try std.testing.expectEqual(@as(usize, 0), query_budget.live);

    const key = try keyForChecksumAlloc(result_alloc, "tenant/a", meta.checksum);
    defer result_alloc.free(key);
    var corrupt = try result_alloc.dupe(u8, "allocator-safe");
    defer result_alloc.free(corrupt);
    corrupt[0] ^= 1;
    var client = memory.client();
    var replaced = try client.putObject("bucket", key, corrupt, .{});
    defer replaced.deinit(client_alloc);
    try std.testing.expectError(
        error.ArtifactIntegrityMismatch,
        store.getVerifiedRangeAllocWithCancellationUsingAllocator(
            result_alloc,
            meta.artifact_id,
            meta.byte_len,
            meta.checksum,
            0,
            4,
            .none,
        ),
    );
    try std.testing.expectError(
        error.ArtifactIntegrityMismatch,
        store.verifyContentWithCancellationUsingAllocator(result_alloc, meta.artifact_id, meta.byte_len, meta.checksum, .none),
    );
}

test "serverless objectstore verification caches immutable provider identities" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();

    const EtagOnlyClient = struct {
        inner: objectstore.Client,

        fn client(self: *@This()) objectstore.Client {
            return .{ .allocator = self.inner.allocator, .ptr = self, .vtable = &vtable };
        }

        const vtable: objectstore.Client.VTable = .{
            .deinit = deinit,
            .bucket_exists = bucketExists,
            .make_bucket = makeBucket,
            .put_object = putObject,
            .get_object = getObject,
            .get_object_attributes = getObjectAttributes,
            .stat_object = statObject,
            .stat_object_with_options = statObjectWithOptions,
            .delete_object = deleteObject,
            .list_objects = listObjects,
        };

        pub fn deinit(_: std.mem.Allocator, _: *anyopaque) void {}

        fn from(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }

        fn bucketExists(ptr: *anyopaque, bucket: []const u8, options: objectstore.BucketOptions) !bool {
            return try from(ptr).inner.bucketExistsWithOptions(bucket, options);
        }

        fn makeBucket(ptr: *anyopaque, bucket: []const u8, options: objectstore.BucketOptions) !void {
            try from(ptr).inner.makeBucketWithOptions(bucket, options);
        }

        fn putObject(ptr: *anyopaque, _: std.mem.Allocator, bucket: []const u8, key: []const u8, body: []const u8, options: objectstore.PutOptions) !objectstore.PutResult {
            return try from(ptr).inner.putObject(bucket, key, body, options);
        }

        fn getObject(ptr: *anyopaque, _: std.mem.Allocator, bucket: []const u8, key: []const u8, options: objectstore.GetOptions) !objectstore.GetResult {
            return try from(ptr).inner.getObject(bucket, key, options);
        }

        fn getObjectAttributes(ptr: *anyopaque, _: std.mem.Allocator, bucket: []const u8, key: []const u8) !objectstore.ObjectAttributes {
            return try from(ptr).inner.getObjectAttributes(bucket, key);
        }

        fn etagOnly(metadata: *objectstore.ObjectMetadata, metadata_alloc: std.mem.Allocator) void {
            if (metadata.checksum) |*checksum| checksum.deinit(metadata_alloc);
            metadata.checksum = null;
        }

        fn statObject(ptr: *anyopaque, _: std.mem.Allocator, bucket: []const u8, key: []const u8) !objectstore.ObjectMetadata {
            const self = from(ptr);
            var metadata = try self.inner.statObject(bucket, key);
            etagOnly(&metadata, self.inner.allocator);
            return metadata;
        }

        fn statObjectWithOptions(ptr: *anyopaque, _: std.mem.Allocator, bucket: []const u8, key: []const u8, options: objectstore.StatOptions) !objectstore.ObjectMetadata {
            const self = from(ptr);
            var metadata = try self.inner.statObjectWithOptions(bucket, key, options);
            etagOnly(&metadata, self.inner.allocator);
            return metadata;
        }

        fn deleteObject(ptr: *anyopaque, bucket: []const u8, key: []const u8, options: objectstore.DeleteOptions) !void {
            try from(ptr).inner.deleteObject(bucket, key, options);
        }

        fn listObjects(ptr: *anyopaque, _: std.mem.Allocator, bucket: []const u8, options: objectstore.ListOptions) !objectstore.ListResult {
            return try from(ptr).inner.listObjects(bucket, options);
        }
    };

    var etag_only = EtagOnlyClient{ .inner = memory.client() };
    var impl = try ObjectStore.initWithClient(alloc, etag_only.client(), "bucket", "tenant/cache");
    var store = impl.artifactStore();
    defer store.deinit();

    var metadata = try store.put("verify-once");
    defer metadata.deinit(alloc);
    memory.resetOperationCount();
    var cold_allowance: u64 = 1;
    try std.testing.expectError(error.ArtifactReadBudgetExceeded, store.getVerifiedRangeAllocWithBudget(alloc, metadata.artifact_id, metadata.byte_len, metadata.checksum, 0, 1, .none, &cold_allowance));
    // HEAD is permitted, but no unaffordable full-object GET may start.
    try std.testing.expectEqual(@as(u64, 1), memory.operationCount());
    try std.testing.expectEqual(@as(u64, 0), cold_allowance);
    memory.resetOperationCount();
    try store.verifyContentWithCancellationUsingAllocator(alloc, metadata.artifact_id, metadata.byte_len, metadata.checksum, .none);
    try std.testing.expectEqual(@as(u64, 2), memory.operationCount());
    try store.verifyContentWithCancellationUsingAllocator(alloc, metadata.artifact_id, metadata.byte_len, metadata.checksum, .none);
    try std.testing.expectEqual(@as(u64, 3), memory.operationCount());
    var warm_allowance: u64 = 1;
    const warm = try store.getVerifiedRangeAllocWithBudget(alloc, metadata.artifact_id, metadata.byte_len, metadata.checksum, 0, 1, .none, &warm_allowance);
    defer alloc.free(warm);
    try std.testing.expectEqualStrings("v", warm);
    // The authenticated provider pin makes reuse one GET, without another HEAD.
    try std.testing.expectEqual(@as(u64, 4), memory.operationCount());
    try std.testing.expectEqual(@as(u64, 0), warm_allowance);
}

test "serverless objectstore-backed artifact initialization cleans up every allocation failure" {
    var file_root_buf: [256]u8 = undefined;
    const file_root = tmpPath(&file_root_buf, "owned-init-oom");
    defer cleanupTmp(file_root);
    var uri_buf: [320]u8 = undefined;
    const file_uri = try std.fmt.bufPrint(&uri_buf, "file://{s}", .{std.mem.span(file_root)});
    var seeded_store = try ObjectStore.initFileUri(std.testing.allocator, file_uri);
    seeded_store.deinit();

    const Runner = struct {
        fn borrowed(alloc: std.mem.Allocator) !void {
            var memory = objectstore.MemoryClient.init(alloc);
            defer memory.deinit();
            var impl = try ObjectStore.initWithClient(alloc, memory.client(), "bucket", "tenant/a");
            defer impl.deinit();
        }

        fn owned(alloc: std.mem.Allocator, uri: []const u8) !void {
            var impl = try ObjectStore.initFileUri(alloc, uri);
            defer impl.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.borrowed, .{});
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.owned, .{file_uri});
}

var test_nonce: std.atomic.Value(u64) = .init(0);

fn threadedIo() std.Io.Threaded {
    return std.Io.Threaded.init(std.heap.page_allocator, .{});
}

fn nowNs() u64 {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    const now = std.Io.Timestamp.now(io_impl.io(), .awake);
    return @intCast(now.toNanoseconds());
}

fn tmpPath(buf: []u8, label: []const u8) [*:0]const u8 {
    const nonce = test_nonce.fetchAdd(1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "/tmp/antfly-serverless-object-artifacts-{s}-{d}-{d}\x00", .{ label, nowNs(), nonce }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn cleanupTmp(path: [*:0]const u8) void {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "external lake complete artifact reads avoid metadata probes and reject tampering" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var impl = try ObjectStore.initWithClient(alloc, memory.client(), "bucket", "cold");
    var store = impl.artifactStore();
    defer store.deinit();
    var metadata = try store.put("verified");
    defer metadata.deinit(alloc);
    memory.resetOperationCount();
    const body = try store.getVerifiedAllocWithCancellation(metadata.artifact_id, metadata.byte_len, metadata.checksum, .none);
    defer alloc.free(body);
    try std.testing.expectEqualStrings("verified", body);
    try std.testing.expectEqual(@as(u64, 1), memory.operationCount());
    const key = try keyForArtifactIdAlloc(alloc, impl.prefix, metadata.artifact_id);
    defer alloc.free(key);
    var client = memory.client();
    for ([_][]const u8{ "verified-extra", "short", "modified" }) |corrupt| {
        var put = try client.putObject("bucket", key, corrupt, .{});
        put.deinit(alloc);
        try std.testing.expectError(error.ArtifactIntegrityMismatch, store.getVerifiedAllocWithCancellation(metadata.artifact_id, metadata.byte_len, metadata.checksum, .none));
    }
    var empty = try store.put("");
    defer empty.deinit(alloc);
    const empty_body = try store.getVerifiedAllocWithCancellation(empty.artifact_id, 0, empty.checksum, .none);
    defer alloc.free(empty_body);
    try std.testing.expectEqual(@as(usize, 0), empty_body.len);
    try store.delete(empty.artifact_id);
    try std.testing.expectError(error.FileNotFound, store.getVerifiedAllocWithCancellation(empty.artifact_id, 0, empty.checksum, .none));
}

test "external lake remote retained closure certificates survive reopen inherit and expire closed" {
    const a = std.testing.allocator;
    const Provider = struct {
        var expired = false;
        var probes: usize = 0;
        fn witness(_: *anyopaque, _: []const u8, _: []const u8, token: ?objectstore.CancellationToken) !?u64 {
            if (token) |value| try value.check();
            probes += 1;
            return if (expired) null else 2000;
        }
        fn valid(_: *anyopaque, _: []const u8, until: u64, token: ?objectstore.CancellationToken) !bool {
            if (token) |value| try value.check();
            return !expired and until == 2000;
        }
    };
    Provider.expired = false;
    Provider.probes = 0;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    var vtable = client.vtable.*;
    vtable.immutable_prefix_until = Provider.witness;
    vtable.validate_immutable_until = Provider.valid;
    client.vtable = &vtable;
    var backend = try ObjectStore.initWithClient(a, client, "retained", "tenant");
    defer backend.deinit();
    var store = backend.artifactStore();
    store.upload_scope = .{ .domain = @splat(8), .attempt = @splat(2) };
    var root = try store.put("initial root");
    defer root.deinit(a);
    try store.inheritClosure(root.artifact_id, null, .none);
    try store.sealClosures(.none);
    try std.testing.expect(try store.retainedClosure(root.artifact_id, .none));
    const captured = Provider.probes;
    var reopened = try ObjectStore.initWithClient(a, client, "retained", "tenant");
    defer reopened.deinit();
    var fresh = reopened.artifactStore();
    try std.testing.expect(try fresh.retainedClosure(root.artifact_id, .none));
    try std.testing.expectEqual(captured, Provider.probes); // No prefix re-enumeration.
    fresh.upload_scope = .{ .domain = @splat(8), .attempt = @splat(3) };
    var next = try fresh.put("next root");
    defer next.deinit(a);
    try fresh.inheritClosure(next.artifact_id, root.artifact_id, .none);
    try fresh.sealClosures(.none);
    try std.testing.expect(try fresh.retainedClosure(next.artifact_id, .none));
    // Certificate identity cannot migrate into another backend prefix.
    var other = try ObjectStore.initWithClient(a, client, "retained", "other");
    defer other.deinit();
    var other_store = other.artifactStore();
    try std.testing.expect(!try other_store.retainedClosure(next.artifact_id, .none));
    Provider.expired = true;
    try std.testing.expect(!try fresh.retainedClosure(root.artifact_id, .none));
    try std.testing.expect(!try fresh.retainedClosure(next.artifact_id, .none));
    // Ordinary object stores expose no retention proof regardless of caches.
    var mutable = try ObjectStore.initWithClient(a, memory.client(), "retained", "tenant");
    defer mutable.deinit();
    var mutable_store = mutable.artifactStore();
    try std.testing.expect(!try mutable_store.retainedClosure(root.artifact_id, .none));
}

test "external lake global frontier unversioned S3-compatible GC uses names throughout enumeration and deletion" {
    const a = std.testing.allocator;
    const State = struct {
        lists: usize = 0,
        deletes: usize = 0,
        fn request(raw: ?*anyopaque, alloc: std.mem.Allocator, method: objectstore.S3.HttpMethod, url: []const u8, _: []const objectstore.S3.HeaderPair, _: ?[]const u8, _: ?[]const u8, _: ?usize, _: ?objectstore.CancellationToken) !objectstore.S3.TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try std.testing.expect(std.mem.indexOf(u8, url, "versions=") == null);
            try std.testing.expect(std.mem.indexOf(u8, url, "versionId=") == null);
            if (method == .HEAD) return .{ .status = 200, .body = try alloc.alloc(u8, 0) };
            if (method == .GET) {
                self.lists += 1;
                return .{ .status = 200, .body = try alloc.dupe(u8, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>") };
            }
            try std.testing.expectEqual(objectstore.S3.HttpMethod.DELETE, method);
            self.deletes += 1;
            return .{ .status = 204, .body = try alloc.alloc(u8, 0) };
        }
        fn visit(_: *anyopaque, _: artifact_store.UploadScope, _: []const u8) !void {
            return error.TestUnexpectedResult;
        }
    };
    const cfg: objectstore.S3.Config = .{ .credentials = .{ .endpoint = try a.dupe(u8, "account.r2.cloudflarestorage.com"), .use_ssl = true, .access_key_id = try a.dupe(u8, "key"), .secret_access_key = try a.dupe(u8, "secret"), .region = try a.dupe(u8, "auto") }, .addressing_style = .path };
    var state: State = .{};
    var provider = objectstore.S3.Client.initWithRequestFn(a, cfg, &state, State.request);
    var client = provider.client();
    defer client.deinit();
    var object = try ObjectStore.initWithClientOptions(a, client, "bucket", "native", .{});
    defer object.deinit();
    var store = object.artifactStore();
    const scope: artifact_store.UploadScope = .{ .domain = @splat(1), .attempt = @splat(2) };
    try store.visitScopedUploads(scope.domain, .{ .ptr = &state, .visit = State.visit }, .none);
    const id = try scope.artifactId(&(@as([64]u8, @splat('a'))));
    try store.delete(&id);
    try std.testing.expectEqual(@as(usize, 1), state.lists);
    try std.testing.expectEqual(@as(usize, 1), state.deletes);
}

test "external lake execution long provider error pages are not corrupt artifacts" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const httpx = @import("httpx");
    const checksum = try sha256StringWithCancellationAlloc(a, "payload", .none);
    defer a.free(checksum);
    const id = try makeArtifactIdAlloc(a, checksum);
    defer a.free(id);
    const key = try keyForArtifactIdAlloc(a, "", id);
    defer a.free(key);
    const encoded = try httpx.uri.encode(a, key);
    defer a.free(encoded);
    const path = try std.fmt.allocPrint(a, "/storage/v1/b/bucket/o/{s}", .{encoded});
    defer a.free(path);
    const page = @as([8192]u8, @splat('e'));
    var server = try httpx.testing_mod.TestServer.start(a, io, &.{.{ .path = path, .respond = .{ .status = 503, .body = &page } }});
    defer server.deinit();
    var serving = try io.concurrent(httpx.testing_mod.TestServer.handleOne, .{&server});
    defer _ = serving.cancel(io) catch {};
    var json = try objectstore.Gcs.JsonApiClient.init(a, .{
        .endpoint = try std.fmt.allocPrint(a, "{s}/storage/v1", .{server.baseUrl()}),
        .upload_endpoint = try std.fmt.allocPrint(a, "{s}/upload/storage/v1", .{server.baseUrl()}),
        .io = io,
        .http_client_config = .{ .keep_alive = false, .retry_policy = .{ .max_retries = 0 } },
    });
    var client = json.client();
    defer client.deinit();
    var backend = try ObjectStore.initWithClientOptions(a, client, "bucket", "", .{ .skip_bucket_probe = true });
    defer backend.deinit();
    try std.testing.expectError(error.RemoteUnavailable, backend.getBoundedAllocWithCancellation(a, id, 7, .none));
}

test "external lake execution GCS ambiguous creates authenticate existing content after retry" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const httpx = @import("httpx");
    const payload = "payload";
    const checksum = try sha256StringWithCancellationAlloc(a, payload, .none);
    defer a.free(checksum);
    const id = try makeArtifactIdAlloc(a, checksum);
    defer a.free(id);
    const key = try keyForArtifactIdAlloc(a, "", id);
    defer a.free(key);
    // This fixture uses an unscoped digest key, whose slash is URL encoded.
    const encoded = try httpx.uri.encode(a, key);
    defer a.free(encoded);
    const metadata_path = try std.fmt.allocPrint(a, "/storage/v1/b/bucket/o/{s}", .{encoded});
    defer a.free(metadata_path);
    const metadata = try std.fmt.allocPrint(a, "{{\"name\":\"{s}\",\"generation\":\"42\",\"size\":\"7\"}}", .{key});
    defer a.free(metadata);
    for ([_]bool{ false, true }) |idle_timeout| {
        for ([_]bool{ false, true }) |corrupt| {
            const Check = struct {
                fn create(info: httpx.testing_mod.RequestInfo) !void {
                    try std.testing.expectEqualStrings("payload", info.body);
                    try std.testing.expect(std.mem.indexOf(u8, info.query, "ifGenerationMatch=0") != null);
                }
                fn read(info: httpx.testing_mod.RequestInfo) !void {
                    try std.testing.expect(std.mem.indexOf(u8, info.query, "generation=42") != null);
                    try std.testing.expectEqualStrings("bytes=0-6", info.header("Range").?);
                }
            };
            var server = try httpx.testing_mod.TestServer.start(a, io, &.{
                // The server accepted the bytes but the success reply was lost.
                .{ .method = .POST, .path = "/upload/storage/v1/b/bucket/o", .max_uses = 1, .assert_request = Check.create, .respond = .{ .delay_ns = if (idle_timeout) 400 * std.time.ns_per_ms else 0, .disconnect_before_response = true } },
                .{ .method = .POST, .path = "/upload/storage/v1/b/bucket/o", .max_uses = 1, .assert_request = Check.create, .respond = .{ .status = 412 } },
                .{ .path = metadata_path, .max_uses = 1, .respond = .{ .body = metadata } },
                .{ .path = metadata_path, .assert_request = Check.read, .respond = .{ .status = 206, .headers = &.{ .{ .name = "Content-Range", .value = "bytes 0-6/7" }, .{ .name = "x-goog-generation", .value = "42" } }, .body = if (corrupt) "corrupt" else payload } },
            });
            defer server.deinit();
            const Task = struct {
                fn serve(ts: *httpx.testing_mod.TestServer) std.Io.Cancelable!void {
                    for (0..4) |_| ts.handleOne() catch return;
                }
            };
            var group: std.Io.Group = .init;
            try group.concurrent(io, Task.serve, .{&server});
            defer group.cancel(io);
            var transport_memory: @import("antfly_local_sources").sql_memory_budget = .{ .backing = a, .limit = 8 * 1024 * 1024 };
            const transport_allocator = transport_memory.allocator();
            var private_memory: @import("antfly_local_sources").sql_memory_budget = .{ .backing = a, .limit = 1024 * 1024 };
            const private_allocator = private_memory.allocator();
            var json = try objectstore.Gcs.JsonApiClient.init(transport_allocator, .{
                .endpoint = try std.fmt.allocPrint(transport_allocator, "{s}/storage/v1", .{server.baseUrl()}),
                .upload_endpoint = try std.fmt.allocPrint(transport_allocator, "{s}/upload/storage/v1", .{server.baseUrl()}),
                .io = io,
                .request_timeout_ms = if (idle_timeout) null else 3000,
                // The idle replay waits behind the stalled first request on this
                // serial server: keep its timeout well above that remaining stall.
                .http_client_config = .{ .keep_alive = false, .timeouts = .{ .read_ms = 300 }, .retry_policy = .{ .initial_delay_ms = 1 } },
            });
            var client = json.client();
            defer client.deinit();
            var backend = try ObjectStore.initWithClientOptions(transport_allocator, client, "bucket", "", .{ .skip_bucket_probe = true });
            defer backend.deinit();
            var store = backend.artifactStore();
            store.allocator = private_allocator;
            if (corrupt) {
                try std.testing.expectError(error.ArtifactIntegrityMismatch, store.put(payload));
            } else {
                var value = try store.put(payload);
                defer value.deinit(private_allocator);
                try std.testing.expectEqualStrings(id, value.artifact_id);
                try std.testing.expectEqualStrings(checksum, value.checksum);
                try std.testing.expectEqualStrings("42", value.provider_version.?);
            }
            try group.await(io);
            try std.testing.expectEqualSlices(usize, &.{ 1, 1, 1, 1 }, server.route_hits);
            try std.testing.expect(private_memory.peak > 0 and transport_memory.peak > 0);
            // The request-local allocator remains healthy, but the actual
            // shared HTTP/TLS owner must refuse unadmitted transient growth.
            transport_memory.limit = transport_memory.live;
            try std.testing.expectError(error.OutOfMemory, store.put("another payload"));
            try std.testing.expect(transport_memory.isLocallyExhausted());
            try std.testing.expect(store.allocator.ptr == private_allocator.ptr);
        }
    }
}

test "external lake execution generation selectors obey caller quota and reclaim scratch" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    const scope = try artifact_store.UploadScope.forPublication(@splat(57), 1, std.testing.io);
    var writer: @import("cloud_generations.zig").Writer = .{ .a = a, .reader = .{ .client = memory.client(), .bucket = "absent", .prefix = "maps" }, .scope = scope };
    defer writer.deinit();
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash("selector", &digest, .{});
    const id = try scope.artifactId(&std.fmt.bytesToHex(digest, .lower));
    try writer.capture(&id, 1, "generation", .none);
    var store = try ObjectStore.initWithClientOptions(a, memory.client(), "absent", "maps", .{ .skip_bucket_probe = true });
    defer store.deinit();
    store.cloud_writer = &writer;
    var quota: @import("antfly_local_sources").sql_memory_budget = .{ .backing = a, .limit = 0 };
    try std.testing.expectError(error.OutOfMemory, store.getRangeAllocWithCancellation(quota.allocator(), &id, 0, 1, .none));
    quota.limit = 4096;
    var arena = std.heap.ArenaAllocator.init(quota.allocator());
    defer arena.deinit();
    const scratch = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(arena.allocator());
    const selected = (try store.generation(scratch, &id, .none)).?;
    try std.testing.expectEqualStrings("generation", selected);
    scratch.free(selected);
    try std.testing.expect(quota.peak > 0);
    try std.testing.expectEqual(@as(usize, 0), quota.live);
}
