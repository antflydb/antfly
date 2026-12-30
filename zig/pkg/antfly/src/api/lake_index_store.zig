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

//! Durable native index storage, separate from the evictable lake read cache.
const std = @import("std");
const local = @import("antfly_local_sources");
const configured = @import("../serverless/configured_object_store_support.zig");
const artifacts = @import("../serverless/artifacts/object_store.zig");
const stores = @import("../serverless/artifacts/store.zig");
const A = std.mem.Allocator;

pub const Store = struct {
    const Reopen = struct { config: ?*const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8, transport: ?local.serverless_object_store_support.Transport = null };
    opened: local.serverless_object_store_support.OpenedObjectStore,
    implementation: artifacts.ObjectStore,
    // Legacy collection reads and deletes from the original root. Durable
    // sweep continuations belong to the active authenticated provider.
    collection_checkpoints: ?local.serverless_object_store_support.OpenedObjectStore = null,

    identity: local.metadata_lake_index_catalog.Digest,
    cache_identity: local.metadata_lake_index_catalog.Digest,
    locator: local.metadata_lake_index_catalog.StoreLocator,
    cloud_binding: ?@import("lake_cloud_publication.zig").Binding = null,
    reopen_options: ?Reopen = null,
    binding_mutex: std.atomic.Mutex = .unlocked,

    pub fn checkpointStore(self: *Store) *local.serverless_object_store_support.OpenedObjectStore {
        if (self.collection_checkpoints) |*target| return target;
        return &self.opened;
    }

    pub fn open(a: A, config: *const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, read_only: bool) !Store {
        return openNative(a, config, secrets, read_only, config.deployment_mode, null);
    }
    pub fn openNative(a: A, config: ?*const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, read_only: bool, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8) !Store {
        return openNativeWithTransport(a, config, secrets, read_only, deployment, local_base_dir, null);
    }
    pub fn openNativeWithTransport(a: A, config: ?*const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, read_only: bool, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8, transport: ?local.serverless_object_store_support.Transport) !Store {
        return openProvider(a, config, secrets, read_only, deployment, local_base_dir, transport, null);
    }

    fn openProvider(a: A, config: ?*const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, read_only: bool, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8, transport: ?local.serverless_object_store_support.Transport, collection_root: ?[]const u8) !Store {
        const storage = if (config) |value| value.storage else local.common_config.Config.StorageConfig{};
        if (storage.artifact_protection != null and storage.artifacts.connection == null) return error.NativeArtifactStorageRequired;
        var opened = if (storage.artifacts.connection != null)
            try configured.openNativeArtifactObjectStoreWithTransportAlloc(a, config.?, secrets, read_only, transport)
        else fallback: {
            if (deployment != .standalone and deployment != .embedded) return error.NativeArtifactStorageRequired;
            const base = local_base_dir orelse storage.local_base_dir orelse
                (if (storage.lite_path) |path| std.fs.path.dirname(path) orelse "." else return error.NativeArtifactStorageRequired);
            const root = try std.fs.path.join(a, &.{ base, "artifacts" });
            defer a.free(root);
            if (collection_root) |expected| {
                if (!std.mem.eql(u8, expected, root)) return error.NativeArtifactStoreLocationChanged;
                break :fallback try local.serverless_object_store_support.OpenedObjectStore.initFileRoot(a, root, "native-lake-indexes", "", .{ .ensure_bucket = false, .collect_plaintext = true }, null);
            }
            const uri = try std.fmt.allocPrint(a, "file://{s}", .{root});
            defer a.free(uri);
            break :fallback try local.serverless_object_store_support.OpenedObjectStore.initFileUriWithOptions(a, uri, "native-lake-indexes", .{ .ensure_bucket = !read_only });
        };
        errdefer opened.deinit();
        // The configured opener already enforces create-if-missing policy.
        // This wrapper must never add bucket provisioning authority.
        var implementation = try artifacts.ObjectStore.initWithClientOptions(a, opened.client, opened.bucket, opened.prefix, .{ .read_only = read_only, .skip_bucket_probe = true });
        errdefer implementation.deinit();
        implementation.cloud_retention_qualified = if (config) |value| value.lake_indexes.cloud_generations.qualified_retention else false;
        const encoded = try std.json.Stringify.valueAlloc(a, .{
            .domain = "native-lake-artifact-store-v1",
            .connection = storage.artifacts.connection,
            .bucket = opened.bucket,
            .prefix = opened.prefix,
            .filesystem_root = if (opened.fs_client) |fs| @as(?[]const u8, fs.root_dir) else null,
            .s3_credentials = if (opened.s3_client) |s3| s3.cfg.credentials else null,
            .gcs_endpoint = if (opened.gcs_client) |gcs| @as(?[]const u8, gcs.cfg.endpoint) else null,
            .gcs_bearer = if (opened.gcs_client) |gcs| switch (gcs.cfg.auth) {
                .bearer_token => |token| @as(?[]const u8, token),
                else => null,
            } else null,
            .gcs_credentials = if (opened.gcs_client) |gcs| switch (gcs.cfg.auth) {
                .google_token_source => |source| @as(?@TypeOf(source.cfg), source.cfg),
                else => null,
            } else null,
        }, .{});
        defer a.free(encoded);
        var cache_identity: local.metadata_lake_index_catalog.Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(encoded, &cache_identity, .{});
        if (storage.artifact_protection) |policy| {
            const namespace = try policy.identity();
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update(&cache_identity);
            hash.update(&namespace);
            hash.final(&cache_identity);
        }
        opened.bindAzureScope(&cache_identity, .credentials);
        implementation.cloud_cache_scope = cache_identity;
        const locator: local.metadata_lake_index_catalog.StoreLocator = .{
            .version = if (storage.artifact_protection != null) 2 else 1,
            .filesystem_namespace = if (storage.artifact_protection) |policy| try policy.identity() else null,
            .protocol = if (opened.fs_client != null) .filesystem else if (opened.s3_client != null) .s3 else if (opened.azure_client != null) .azure_blob else .gcs,
            .connection = storage.artifacts.connection,
            .bucket = opened.bucket,
            .prefix = if (storage.artifact_protection != null) storage.artifacts.prefix orelse "native-lake-indexes" else opened.prefix,
            .root = if (opened.fs_client) |fs| fs.root_dir else if (opened.s3_client) |s3| s3.cfg.credentials.endpoint else if (opened.gcs_client) |gcs| gcs.cfg.endpoint else if (opened.azure_client) |azure| azure.cfg.endpoint else return error.NativeArtifactStorageRequired,
            .tls = if (opened.s3_client) |s3| s3.cfg.credentials.use_ssl else true,
        };
        try locator.validate();
        // Preserve the serialized identity of released plaintext and cloud locators.
        const physical = if (locator.version == 1) try std.json.Stringify.valueAlloc(a, .{ .domain = "native-lake-artifact-location-v2", .locator = .{ .version = locator.version, .protocol = locator.protocol, .connection = locator.connection, .bucket = locator.bucket, .prefix = locator.prefix, .root = locator.root, .tls = locator.tls } }, .{}) else try std.json.Stringify.valueAlloc(a, .{ .domain = "native-lake-artifact-location-v2", .locator = locator }, .{});
        defer a.free(physical);
        var identity: local.metadata_lake_index_catalog.Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(physical, &identity, .{});
        return .{ .opened = opened, .implementation = implementation, .identity = identity, .cache_identity = cache_identity, .locator = locator, .reopen_options = .{ .config = config, .secrets = secrets, .deployment = deployment, .local_base_dir = local_base_dir, .transport = transport } };
    }
    /// Reopen a retained namespace with currently authorized credentials. A
    /// connection can rotate keys, but cannot silently redirect old collection
    /// work into a different physical endpoint/root. Missing old connections
    /// leave their publications retained until operators restore the mapping.
    pub fn openRetained(a: A, config: *const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, locator: local.metadata_lake_index_catalog.StoreLocator, read_only: bool) !Store {
        return openRetainedNative(a, config, secrets, locator, read_only, config.deployment_mode, null);
    }
    pub fn openRetainedNative(a: A, config: *const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, locator: local.metadata_lake_index_catalog.StoreLocator, read_only: bool, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8) !Store {
        return openRetainedNativeWithTransport(a, config, secrets, locator, read_only, deployment, local_base_dir, null);
    }
    pub fn openRetainedNativeWithTransport(a: A, config: *const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, locator: local.metadata_lake_index_catalog.StoreLocator, read_only: bool, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8, transport: ?local.serverless_object_store_support.Transport) !Store {
        return openPinned(a, config, secrets, locator, if (read_only) .read else .build, deployment, local_base_dir, transport);
    }

    const Access = union(enum) {
        read,
        build,
        collect: local.metadata_lake_index_catalog.Digest,
    };

    /// Only the lifecycle authority can select a predecessor for collection.
    /// Bind the exact catalog identity before admitting a destructive operation.
    pub fn openForCollection(a: A, config: *const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, locator: local.metadata_lake_index_catalog.StoreLocator, identity: local.metadata_lake_index_catalog.Digest, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8) !Store {
        return openPinned(a, config, secrets, locator, .{ .collect = identity }, deployment, local_base_dir, null);
    }

    fn openPinned(a: A, config: *const local.common_config.Config, secrets: ?*local.common_secrets.FileStore, locator: local.metadata_lake_index_catalog.StoreLocator, access: Access, deployment: local.common_config.DeploymentMode, local_base_dir: ?[]const u8, transport: ?local.serverless_object_store_support.Transport) !Store {
        try locator.validate();
        var retained = config.*;
        var collection_root: ?[]const u8 = null;
        if (config.storage.artifact_protection != null and locator.version == 1) {
            const prior = config.storage.artifact_protection.?.collect_plaintext_root orelse return error.NativeArtifactStoreLocationChanged;
            if (access != .collect or locator.protocol != .filesystem or locator.prefix.len != 0 or
                !std.mem.eql(u8, locator.bucket, "native-lake-indexes") or !std.mem.eql(u8, locator.root, prior))
                return error.NativeArtifactStoreLocationChanged;
            collection_root = prior;
            retained.storage.artifacts = .{};
            retained.storage.artifact_protection = null;
        } else if (config.storage.artifact_protection) |active| {
            const namespace = locator.filesystem_namespace orelse return error.NativeArtifactStoreLocationChanged;
            if (!std.meta.eql(namespace, try active.identity())) {
                if (access == .build) return error.NativeArtifactStoreLocationChanged;
                for (active.retained) |entry| {
                    if (!std.meta.eql(namespace, try entry.policy().identity())) continue;
                    retained.storage.artifact_protection = entry.policy();
                    retained.storage.artifacts = entry.location();
                    break;
                } else return error.NativeArtifactStoreLocationChanged;
            }
            const location = retained.storage.artifacts;
            if (!std.mem.eql(u8, location.connection orelse return error.NativeArtifactStoreLocationChanged, locator.connection.?) or
                !std.mem.eql(u8, location.bucket orelse return error.NativeArtifactStoreLocationChanged, locator.bucket) or
                !std.mem.eql(u8, location.prefix orelse "native-lake-indexes", locator.prefix)) return error.NativeArtifactStoreLocationChanged;
        } else {
            if (locator.filesystem_namespace != null) return error.NativeArtifactStoreLocationChanged;
            retained.storage.artifacts = .{ .connection = if (locator.connection) |connection| @constCast(connection) else null, .bucket = @constCast(locator.bucket), .prefix = @constCast(locator.prefix) };
        }
        // Collection cannot provision a missing protected bucket. Open it
        // without write authority until both location and identity match.
        const existing = access == .collect and config.storage.artifact_protection != null;
        var opened = try openProvider(a, &retained, secrets, access == .read or existing, deployment, local_base_dir, transport, collection_root);
        errdefer opened.deinit();
        // The temporary configuration override must not escape.
        opened.reopen_options = .{ .config = config, .secrets = secrets, .deployment = deployment, .local_base_dir = local_base_dir, .transport = transport };
        if (opened.locator.protocol != locator.protocol or opened.locator.tls != locator.tls or !std.mem.eql(u8, opened.locator.root, locator.root) or !std.mem.eql(u8, opened.locator.bucket, locator.bucket) or !std.mem.eql(u8, opened.locator.prefix, locator.prefix)) return error.NativeArtifactStoreLocationChanged;
        if (access == .collect) {
            if (!std.meta.eql(opened.identity, access.collect)) return error.LakeIndexCollectionStoreMismatch;
            if (existing) {
                if (!try opened.opened.client.bucketExists(opened.opened.bucket)) return error.ArtifactBucketNotFound;
                if (collection_root != null) {
                    opened.collection_checkpoints = try configured.openNativeArtifactObjectStoreWithTransportAlloc(a, config, secrets, true, transport);
                    const checkpoints = &opened.collection_checkpoints.?;
                    if (checkpoints.fs_client == null or !checkpoints.fs_client.?.requiresAuthenticatedPages() or
                        !try checkpoints.client.bucketExists(checkpoints.bucket)) return error.ArtifactBucketNotFound;
                    const prefix = try std.fmt.allocPrint(a, "retired-plaintext/{s}", .{std.fmt.bytesToHex(opened.identity, .lower)});
                    a.free(checkpoints.prefix);
                    checkpoints.prefix = prefix;
                }
                opened.implementation.read_only = false;
            }
        }
        return opened;
    }
    /// A synchronous execution lease borrows only configuration and immutable
    /// identity values. The receiving owner reconstructs its own clients.
    pub fn executionDescriptor(self: *const Store) !@import("lake_execution_values.zig").StoreDescriptor {
        const options = self.reopen_options orelse return error.NativeArtifactStorageRequired;
        return .{ .config = options.config, .secrets = options.secrets, .deployment = options.deployment, .local_base_dir = options.local_base_dir, .locator = self.locator, .identity = self.identity, .cloud_vacuum = self.implementation.cloud_vacuum };
    }
    /// Reopen independent client ownership for a query-local lazy selector.
    /// Both physical location and current credential scope must still match.
    pub fn reopenReadOnly(self: *const Store, a: A) !Store {
        return self.reopenReadOnlyWithPriority(a, false);
    }
    pub fn reopenReadOnlyWithPriority(self: *const Store, a: A, speculative: bool) !Store {
        return self.reopenReadOnlyWithAdmission(a, .{ .speculative = speculative });
    }
    pub fn reopenReadOnlyWithAdmission(self: *const Store, a: A, admission: struct { speculative: bool = false, wait_for_speculative_io: bool = false, control_requests: ?*@import("httpx").RequestLimit = null, control_io: ?std.Io = null }) !Store {
        var options = self.reopen_options orelse return error.NativeArtifactStorageRequired;
        if (admission.control_requests != null and options.transport == null) options.transport = .{};
        if (options.transport) |*transport| {
            transport.speculative = admission.speculative;
            transport.wait_for_speculative_io = admission.wait_for_speculative_io;
            if (admission.control_requests) |requests| {
                // Reserved node control lane: it cannot queue behind the data
                // requests whose ownership it is responsible for renewing.
                transport.requests = requests;
                transport.query_requests = null;
                if (admission.control_io) |io| transport.io = io;
                transport.speculative = false;
                transport.wait_for_speculative_io = false;
            }
        }
        var result = if (options.config) |config|
            try openRetainedNativeWithTransport(a, config, options.secrets, self.locator, true, options.deployment, options.local_base_dir, options.transport)
        else
            try openNativeWithTransport(a, null, options.secrets, true, options.deployment, options.local_base_dir, options.transport);
        errdefer result.deinit();
        if (admission.control_requests != null) {
            // Claims are small control records. A data-sized response ceiling
            // would reserve the entire byte gate and serialize heartbeats.
            if (result.opened.gcs_client) |gcs| if (gcs.owned_httpx) |http| {
                http.client.config.max_response_size = 64 * 1024;
                http.client.config.max_error_response_size = 4096;
            };
            if (result.opened.azure_client) |azure| if (azure.owned_httpx) |http| {
                http.client.config.max_response_size = 64 * 1024;
                http.client.config.max_error_response_size = 4096;
            };
            if (result.opened.s3_client) |s3| if (s3.owned_httpx) |http| {
                http.client.config.max_response_size = 64 * 1024;
                http.client.config.max_error_response_size = 4096;
            };
        }
        result.implementation.cloud_cache = self.implementation.cloud_cache;
        if (!std.mem.eql(u8, &result.identity, &self.identity)) return error.ExternalLakeIndexStoreChanged;
        if (!std.mem.eql(u8, &result.cache_identity, &self.cache_identity)) return error.ExternalLakeIndexCredentialsChanged;
        return result;
    }
    fn lockBinding(self: *Store, token: @import("antfly_cancellation").CancellationToken) !void {
        // A concurrent binding may be waiting for provider time. Its
        // transport budget must not extend another reader's admission.
        while (true) {
            try token.check();
            if (self.binding_mutex.tryLock()) return;
            @import("antfly_platform").time.yieldBriefly();
        }
    }
    pub fn bindPublication(self: *Store, publication: local.metadata_lake_index_catalog.Publication, token: @import("antfly_cancellation").CancellationToken) !void {
        try self.lockBinding(token);
        defer self.binding_mutex.unlock();
        if (self.cloud_binding) |*held| {
            return held.bindPublication(publication, token);
        }
        self.cloud_binding = try @import("lake_cloud_publication.zig").Binding.init(self.implementation.alloc, &self.implementation, publication, token);
    }
    pub fn bindGenerationMap(self: *Store, cloud: ?local.metadata_lake_index_catalog.CloudGenerations, token: @import("antfly_cancellation").CancellationToken) !void {
        try self.lockBinding(token);
        defer self.binding_mutex.unlock();
        const selected = cloud orelse return;
        if (self.cloud_binding != null) return error.CatalogGenerationChanged;
        self.cloud_binding = try @import("lake_cloud_publication.zig").Binding.initMap(self.implementation.alloc, &self.implementation, selected, token);
    }
    /// The Store's address must remain stable while this handle is borrowed.
    pub fn artifactStore(self: *Store) stores.ArtifactStore {
        return self.implementation.artifactStore();
    }
    pub fn deinit(self: *Store) void {
        if (self.cloud_binding) |*binding| binding.deinit();
        if (self.collection_checkpoints) |*checkpoints| checkpoints.deinit();
        self.implementation.deinit();
        self.opened.deinit();
        self.* = undefined;
    }
};

test "external lake native artifact storage survives reopen and excludes read cache" {
    const a = std.testing.allocator;
    var directory = try local.common_test_directory.TestDirectory.init("lake-native-store");
    defer directory.cleanup();
    const json = try std.json.Stringify.valueAlloc(a, .{ .deployment_mode = "standalone", .storage = .{ .engine = "local", .local = .{ .base_dir = directory.path() } } }, .{});
    defer a.free(json);
    var config = try local.common_config.Config.parseFromSlice(a, json);
    defer config.deinit();
    var writer = try Store.open(a, &config, null, false);
    const expired: local.serverless_query_lake_read_context.Context = .{ .deadline_ns = 0 };
    try std.testing.expectError(error.DeadlineExceeded, writer.bindGenerationMap(null, @import("lake_index_selection.zig").readCancellation(&expired)));
    try std.testing.expect(writer.binding_mutex.tryLock());
    writer.binding_mutex.unlock();
    const identity = writer.identity;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const encoded_locator = try std.json.Stringify.valueAlloc(arena.allocator(), writer.locator, .{});
    const retained_locator = try std.json.parseFromSliceLeaky(local.metadata_lake_index_catalog.StoreLocator, arena.allocator(), encoded_locator, .{ .allocate = .alloc_always });
    var handle = writer.artifactStore();
    var artifact = try handle.put("persistent native artifact");
    defer artifact.deinit(a);
    writer.deinit();
    var reader = try Store.open(a, &config, null, true);
    defer reader.deinit();
    try std.testing.expectEqual(identity, reader.identity);
    var reads = reader.artifactStore();
    const bytes = try reads.getVerifiedAllocWithCancellation(artifact.artifact_id, artifact.byte_len, artifact.checksum, .none);
    defer a.free(bytes);
    try std.testing.expectEqualStrings("persistent native artifact", bytes);
    var retained = try Store.openRetained(a, &config, null, retained_locator, true);
    defer retained.deinit();
    try std.testing.expectEqual(identity, retained.identity);
    var wrong = retained_locator;
    wrong.root = "a different physical root";
    try std.testing.expectError(error.NativeArtifactStoreLocationChanged, Store.openRetained(a, &config, null, wrong, true));
    config.deployment_mode = .distributed;
    try std.testing.expectError(error.NativeArtifactStorageRequired, Store.open(a, &config, null, false));
}

test "external lake native artifact identity survives credential rotation while caches remain scoped" {
    const a = std.testing.allocator;
    const Config = local.common_config.Config;
    const Fixture = struct {
        fn config(alloc: A, token: []const u8, prefix_: []const u8) !Config {
            const bytes = try std.json.Stringify.valueAlloc(alloc, .{
                .deployment_mode = "standalone",
                .storage = .{ .engine = "local", .local = .{ .base_dir = "." }, .artifacts = .{ .connection = "artifacts", .bucket = "bucket", .prefix = prefix_ } },
                .connections = .{ .artifacts = .{ .kind = "external_io", .capabilities = .{"storage.primary"}, .external_io = .{ .protocol = "gcs", .buckets = .{"bucket"}, .prefix = "tenant", .bucket_provisioning = "require_existing", .credentials = .{ .source = "bearer_token", .bearer_token = token } } } },
            }, .{});
            defer alloc.free(bytes);
            return Config.parseFromSlice(alloc, bytes);
        }
    };
    var first_config = try Fixture.config(a, "test-token-before", "tenant/indexes");
    defer first_config.deinit();
    var next_config = try Fixture.config(a, "test-token-after", "tenant/indexes");
    defer next_config.deinit();
    var moved_config = try Fixture.config(a, "test-token-after", "tenant/other");
    defer moved_config.deinit();
    // Opening configured adapters must perform no provider I/O. These are
    // deliberately fake tokens: only the identity calculation is exercised.
    var first = try Store.open(a, &first_config, null, true);
    defer first.deinit();
    var next = try Store.open(a, &next_config, null, true);
    defer next.deinit();
    var moved = try Store.open(a, &moved_config, null, true);
    defer moved.deinit();
    try std.testing.expectEqual(first.identity, next.identity);
    try std.testing.expect(!std.mem.eql(u8, &first.cache_identity, &next.cache_identity));
    try std.testing.expect(!std.mem.eql(u8, &first.identity, &moved.identity));
    try std.testing.expectEqual(first.cache_identity, first.implementation.cloud_cache_scope);
}

test "external lake native protected filesystem objects stream, rewrap and authenticate retained ranges" {
    const a = std.testing.allocator;
    const Fs = @import("../serverless/artifacts/fs_store.zig").FsStore;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(base);
    const root = try std.fs.path.join(a, &.{ base, "protected" });
    defer a.free(root);
    const current = try std.fs.path.join(a, &.{ base, "key-a" });
    defer a.free(current);
    const successor = try std.fs.path.join(a, &.{ base, "key-b" });
    defer a.free(successor);
    try tmp.dir.writeFile(io, .{ .sub_path = "key-a", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "key-b", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const namespace = try Fs.provisionArtifacts(a, root, current);
    const hex = std.fmt.bytesToHex(&namespace, .lower);
    const json = try std.json.Stringify.valueAlloc(a, .{
        .deployment_mode = "distributed",
        .storage = .{ .engine = "local", .local = .{ .base_dir = base }, .artifacts = .{ .connection = "objects", .bucket = "test-bucket", .prefix = "protected" }, .artifact_protection = .{ .namespace = @as([]const u8, &hex), .keyring_path = current } },
        .connections = .{ .objects = .{ .kind = "external_io", .capabilities = .{"storage.primary"}, .external_io = .{ .protocol = "filesystem", .root = base } } },
    }, .{});
    defer a.free(json);
    var config = try local.common_config.Config.parseFromSlice(a, json);
    defer config.deinit();
    var writer = try Store.open(a, &config, null, false);
    defer writer.deinit();
    const data = try a.alloc(u8, 600001);
    defer a.free(data);
    for (data, 0..) |*byte, i| byte.* = @truncate(i);
    const mime = "application/private-test";
    var first = try writer.opened.client.putObject("test-bucket", "first", data, .{ .content_type = mime });
    defer first.deinit(a);
    try tmp.dir.writeFile(io, .{ .sub_path = "source", .data = data });
    const source = try std.fs.path.join(a, &.{ base, "source" });
    defer a.free(source);
    var second = try writer.opened.client.putFileWithIo(io, "test-bucket", "second", source, .{ .content_type = mime });
    defer second.deinit(a);
    try std.testing.expectEqualStrings(first.etag.?, second.etag.?);
    const physical = try tmp.dir.readFileAlloc(io, "protected/buckets/test-bucket/objects/second", a, .limited(700000));
    defer a.free(physical);
    try std.testing.expect(physical.len > data.len);
    try std.testing.expect(std.mem.indexOf(u8, physical, data[0..64]) == null);
    try std.testing.expect(std.mem.indexOf(u8, physical, mime) == null);
    try std.testing.expect(std.mem.indexOf(u8, physical, first.etag.?) == null);
    var handle = writer.artifactStore();
    var large = try handle.put(data);
    defer large.deinit(a);
    var artifact = try handle.put("secret native index");
    defer artifact.deinit(a);
    {
        var obsolete = try handle.put("old generation only");
        defer obsolete.deinit(a);
        const target = try std.fs.path.join(a, &.{ base, "replacement" });
        defer a.free(target);
        const report = try @import("../serverless/artifacts/root_copy.zig").run(a, io, root, .{ .protected = .{ .namespace = namespace, .keyring = current } }, .objects, target, successor, 1 << 24);
        defer a.free(report);
        const copied = try std.json.parseFromSlice(struct { namespace: []const u8 }, a, report, .{ .ignore_unknown_fields = true });
        defer copied.deinit();
        const cutover = try std.json.Stringify.valueAlloc(a, .{
            .deployment_mode = "distributed",
            .storage = .{
                .engine = "local",
                .local = .{ .base_dir = base },
                .artifacts = .{ .connection = "objects", .bucket = "test-bucket", .prefix = "replacement" },
                .artifact_protection = .{ .namespace = copied.value.namespace, .keyring_path = successor, .retained = .{.{
                    .connection = "objects",
                    .bucket = "test-bucket",
                    .prefix = "protected",
                    .namespace = @as([]const u8, &hex),
                    .keyring_path = current,
                }} },
            },
            .connections = .{ .objects = .{ .kind = "external_io", .capabilities = .{"storage.primary"}, .external_io = .{ .protocol = "filesystem", .root = base } } },
        }, .{});
        defer a.free(cutover);
        var next = try local.common_config.Config.parseFromSlice(a, cutover);
        defer next.deinit();
        var active = try Store.open(a, &next, null, false);
        defer active.deinit();
        try std.testing.expect(!std.meta.eql(active.identity, writer.identity));
        try std.testing.expect(!std.meta.eql(active.cache_identity, writer.cache_identity));
        try std.testing.expectError(error.NativeArtifactStoreLocationChanged, Store.openRetained(a, &next, null, writer.locator, false));
        var historical = try Store.openRetained(a, &next, null, writer.locator, true);
        defer historical.deinit();
        var lazy = try historical.reopenReadOnly(a);
        defer lazy.deinit();
        try std.testing.expectEqual(writer.identity, lazy.identity);
        var reader = lazy.artifactStore();
        try std.testing.expectError(error.ArtifactStoreReadOnly, reader.delete(obsolete.artifact_id));
        const old = try reader.getAlloc(obsolete.artifact_id);
        defer a.free(old);
        try std.testing.expectEqualStrings("old generation only", old);
        var redirected = writer.locator;
        redirected.bucket = "other-bucket";
        try std.testing.expectError(error.NativeArtifactStoreLocationChanged, Store.openForCollection(a, &next, null, redirected, writer.identity, .distributed, null));
        try std.testing.expect(!try writer.opened.client.bucketExists("other-bucket"));
        try std.testing.expectError(error.LakeIndexCollectionStoreMismatch, Store.openForCollection(a, &next, null, writer.locator, active.identity, .distributed, null));
        var collector = try Store.openForCollection(a, &next, null, writer.locator, writer.identity, .distributed, null);
        defer collector.deinit();
        var retired = collector.artifactStore();
        try retired.delete(obsolete.artifact_id);
        var live = active.artifactStore();
        const kept = try live.getAlloc(obsolete.artifact_id);
        defer a.free(kept);
        try std.testing.expectEqualStrings("old generation only", kept);
        try std.testing.expectError(error.FileNotFound, retired.getAlloc(obsolete.artifact_id));
    }
    try std.testing.expectError(error.InvalidArtifactKey, Fs.rewrapArtifacts(a, root, @splat(0), current, successor));
    try Fs.rewrapArtifacts(a, root, namespace, current, successor);
    try std.testing.expectError(error.Unavailable, Store.open(a, &config, null, true));
    try tmp.dir.deleteFile(io, "key-a");
    try std.testing.expectEqual(current.len, successor.len);
    @memcpy(config.storage.artifact_protection.?.keyring_path, successor);
    var retained = try writer.reopenReadOnly(a);
    defer retained.deinit();
    try tmp.dir.deleteFile(io, "key-b");
    var wrong = writer.locator;
    wrong.filesystem_namespace.?[0] ^= 1;
    try std.testing.expectError(error.NativeArtifactStoreLocationChanged, Store.openRetained(a, &config, null, wrong, true));
    var reads = retained.artifactStore();
    // A fresh adapter borrowing just the generic client must inherit the
    // inventory and cold authenticated range path even without a keyring.
    var borrowed = try artifacts.ObjectStore.initWithClientOptions(a, retained.opened.client, retained.opened.bucket, retained.opened.prefix, .{ .read_only = true });
    defer borrowed.deinit();
    try std.testing.expect(borrowed.local_inventory != null);
    try std.testing.expect(borrowed.fs_client == retained.opened.fs_client);
    try std.testing.expect(@import("objectstore").FilesystemClient.linkableMount(borrowed.fs_client) == null);
    var cold = borrowed.artifactStore();
    var cold_budget: u64 = 24000;
    const cold_range = try cold.getVerifiedRangeAllocWithBudget(a, large.artifact_id, large.byte_len, large.checksum, 4090, 100, .none, &cold_budget);
    defer a.free(cold_range);
    try std.testing.expectEqualSlices(u8, data[4090..4190], cold_range);
    try std.testing.expect(cold_budget < 24000 - 100);
    var tiny: u64 = 100;
    try std.testing.expectError(error.ArtifactReadBudgetExceeded, reads.getVerifiedRangeAllocWithBudget(a, large.artifact_id, large.byte_len, large.checksum, 4090, 100, .none, &tiny));
    var budget: u64 = 24000;
    const range = try reads.getVerifiedRangeAllocWithBudget(a, large.artifact_id, large.byte_len, large.checksum, 4090, 100, .none, &budget);
    defer a.free(range);
    try std.testing.expectEqualSlices(u8, data[4090..4190], range);
    try std.testing.expect(budget < 24000 - 100);
    const bytes = try reads.getVerifiedAllocWithCancellation(artifact.artifact_id, artifact.byte_len, artifact.checksum, .none);
    defer a.free(bytes);
    try std.testing.expectEqualStrings("secret native index", bytes);
    var part = try retained.opened.client.getObject("test-bucket", "second", .{ .range = .{ .offset = 4090, .length = 6000 }, .if_match_etag = first.etag });
    defer part.deinit(a);
    try std.testing.expectEqualSlices(u8, data[4090..10090], part.body);
    try std.testing.expectEqualStrings(mime, part.metadata.content_type.?);
    try tmp.dir.writeFile(io, .{ .sub_path = "protected/buckets/test-bucket/objects/first", .data = physical });
    try std.testing.expectError(error.AuthenticationFailed, retained.opened.client.getObject("test-bucket", "first", .{}));
    physical[100] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = "protected/buckets/test-bucket/objects/second", .data = physical });
    try std.testing.expectError(error.AuthenticationFailed, retained.opened.client.getObject("test-bucket", "second", .{ .range = .{ .offset = 100, .length = 1 } }));
    try std.testing.expectError(error.ArtifactKeyRequired, local.serverless_object_store_support.OpenedObjectStore.initFileRoot(a, root, "test-bucket", "", .{}, null));
}

test "external lake native released filesystem objects migrate and replace data keys without losing logical metadata" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Fs = @import("../serverless/artifacts/fs_store.zig").FsStore;
    const copy = @import("../serverless/artifacts/root_copy.zig");
    const Client = @import("objectstore").FilesystemClient;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const paths = arena.allocator();
    const base = try tmp.dir.realPathFileAlloc(io, ".", paths);
    const source = try std.fs.path.join(paths, &.{ base, "plain" });
    const first = try std.fs.path.join(paths, &.{ base, "first" });
    const second = try std.fs.path.join(paths, &.{ base, "second" });
    const ring = try std.fs.path.join(paths, &.{ base, "ring" });
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const bytes = try a.alloc(u8, 2 * 1024 * 1024 + 17);
    defer a.free(bytes);
    io.random(bytes);
    const mime = "application/private-index";
    var expected: [64]u8 = undefined;
    {
        var plain = try Client.initWithIo(a, source, io);
        defer plain.deinit();
        var client = plain.client();
        try client.makeBucket("indexes");
        var result = try client.putObject("indexes", "nested/full", bytes, .{ .content_type = mime });
        defer result.deinit(a);
        @memcpy(&expected, result.etag.?);
        var empty = try client.putObject("indexes", "empty", "", .{});
        defer empty.deinit(a);
    }
    var previous: [32]u8 = @splat(0);
    for ([_][]const u8{ first, second }, 0..) |root, i| {
        const report = try copy.run(a, io, if (i == 0) source else first, if (i == 0) .plaintext else .{ .protected = .{ .namespace = previous, .keyring = ring } }, .objects, root, ring, 1 << 24);
        defer a.free(report);
        const result = try std.json.parseFromSlice(struct { namespace: []const u8, verified_object_count: u64, logical_bytes: u64 }, a, report, .{ .ignore_unknown_fields = true });
        defer result.deinit();
        try std.testing.expectEqual(@as(u64, 2), result.value.verified_object_count);
        try std.testing.expectEqual(@as(u64, bytes.len), result.value.logical_bytes);
        var namespace: [32]u8 = undefined;
        _ = try std.fmt.hexToBytes(&namespace, result.value.namespace);
        try std.testing.expect(!std.meta.eql(previous, namespace));
        previous = namespace;
        var mounted = try Fs.openArtifacts(a, root, ring, namespace);
        defer mounted.deinit();
        var protected = try Client.initProtected(a, root, local.common_authenticated_pages, &mounted.mount.?.key);
        defer protected.deinit();
        var client = protected.client();
        var full = try client.getObject("indexes", "nested/full", .{ .if_match_etag = &expected });
        defer full.deinit(a);
        try std.testing.expectEqualSlices(u8, bytes, full.body);
        try std.testing.expectEqualStrings(mime, full.metadata.content_type.?);
        var empty = try client.getObject("indexes", "empty", .{});
        defer empty.deinit(a);
        try std.testing.expectEqual(@as(usize, 0), empty.body.len);
    }
}

test "external lake native local plaintext cutover confines collection and protects progress across reopen" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Fs = @import("../serverless/artifacts/fs_store.zig").FsStore;
    const gc = @import("lake_query_gc.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const paths = arena.allocator();
    const base = try tmp.dir.realPathFileAlloc(io, ".", paths);
    const old_root = try std.fs.path.join(paths, &.{ base, "artifacts" });
    const target = try std.fs.path.join(paths, &.{ base, "private" });
    const ring = try std.fs.path.join(paths, &.{ base, "ring" });
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"key","keys":[{"id":"key","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    var original = try Store.openNative(a, null, null, false, .standalone, base);
    defer original.deinit();
    var prior = original.artifactStore();
    var stale = try prior.put("unreferenced artifact");
    defer stale.deinit(a);
    var expired = try original.opened.client.putObject(original.opened.bucket, "recent-search/7/old", "{\"expires_ms\":1}", .{});
    expired.deinit(a);
    const ns = try Fs.provisionArtifacts(a, target, ring);
    const hex = std.fmt.bytesToHex(ns, .lower);
    const settings = try std.json.Stringify.valueAlloc(paths, .{
        .storage = .{ .engine = "local", .local = .{ .base_dir = base }, .artifacts = .{ .connection = "objects", .bucket = "indexes", .prefix = "private" }, .artifact_protection = .{ .namespace = @as([]const u8, &hex), .keyring_path = ring, .collect_plaintext_root = old_root } },
        .connections = .{ .objects = .{ .kind = "external_io", .capabilities = .{"storage.primary"}, .external_io = .{ .protocol = "filesystem", .root = base } } },
    }, .{});
    var config = try local.common_config.Config.parseFromSlice(a, settings);
    defer config.deinit();
    var active = try Store.openNative(a, &config, null, false, .standalone, base);
    defer active.deinit();
    const locator = original.locator;
    for ([_]bool{ true, false }) |read_only| try std.testing.expectError(error.NativeArtifactStoreLocationChanged, Store.openRetainedNative(a, &config, null, locator, read_only, .standalone, base));
    try std.testing.expectError(error.LakeIndexCollectionStoreMismatch, Store.openForCollection(a, &config, null, locator, active.identity, .standalone, base));
    try std.testing.expectError(error.NativeArtifactStorageRequired, Store.openForCollection(a, &config, null, locator, original.identity, .distributed, base));
    try std.testing.expectError(error.NativeArtifactStoreLocationChanged, Store.openForCollection(a, &config, null, locator, original.identity, .standalone, target));
    var unapproved = config;
    unapproved.storage.artifact_protection.?.collect_plaintext_root = null;
    try std.testing.expectError(error.NativeArtifactStoreLocationChanged, Store.openForCollection(a, &unapproved, null, locator, original.identity, .standalone, base));
    const checkpoint = try std.fmt.allocPrint(paths, "retired-plaintext/{s}/expiring-gc/7/recent-search.json", .{std.fmt.bytesToHex(original.identity, .lower)});
    {
        var old = try Store.openForCollection(a, &config, null, locator, original.identity, .standalone, base);
        defer old.deinit();
        var artifacts_ = old.artifactStore();
        try std.testing.expectError(error.ArtifactStoreReadOnly, artifacts_.put("new plaintext"));
        try std.testing.expectError(error.ArtifactStoreReadOnly, old.opened.client.putObject(old.opened.bucket, "rogue", "bytes", .{}));
        try std.testing.expectError(error.ArtifactStoreReadOnly, old.opened.client.makeBucket("other"));
        try std.testing.expectError(error.ArtifactStoreReadOnly, old.opened.client.deleteObject("other", "rogue", .{}));
        try artifacts_.delete(stale.artifact_id);
        try std.testing.expectError(error.FileNotFound, prior.getAlloc(stale.artifact_id));
        var budget: gc.Budget = .{ .deletes = 32, .work = 100, .reads = 1024 * 1024, .deadline_ns = std.math.maxInt(u64) };
        const sweep = gc.collect(a, &old, 7, 0, 100_000, &budget);
        try std.testing.expect(!sweep.failed and sweep.progressed);
        try std.testing.expectError(error.FileNotFound, old.opened.client.getObject(old.opened.bucket, "recent-search/7/old", .{}));
        try std.testing.expectError(error.FileNotFound, old.opened.client.getObject(old.opened.bucket, "expiring-gc/7/recent-search.json", .{}));
    }
    const physical = try tmp.dir.readFileAlloc(io, try std.fmt.allocPrint(paths, "private/buckets/indexes/objects/{s}", .{checkpoint}), paths, .limited(64000));
    try std.testing.expect(std.mem.indexOf(u8, physical, "sweep_started_ms") == null);
    var reopened = try Store.openForCollection(a, &config, null, locator, original.identity, .standalone, base);
    defer reopened.deinit();
    var proof = try reopened.checkpointStore().client.getObject("indexes", checkpoint, .{});
    defer proof.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, proof.body, "sweep_started_ms") != null);
    var proofs = gc.CompletionProofs.init(a);
    defer proofs.deinit();
    var budget: gc.Budget = .{ .deletes = 32, .work = 100, .reads = 1024 * 1024, .deadline_ns = std.math.maxInt(u64), .proofs = &proofs, .retire_after_ms = 500 };
    const final = gc.collect(a, &reopened, 7, 0, 101_000, &budget);
    try std.testing.expect(!final.failed and !final.retained);
    var progressed = false;
    try std.testing.expect(try gc.retireCompleted(a, &reopened, 7, &proofs, &progressed, &budget));
    try std.testing.expect(progressed);
    try std.testing.expectError(error.FileNotFound, active.opened.client.getObject("indexes", checkpoint, .{}));
}
