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
const Allocator = std.mem.Allocator;
const objectstore = @import("objectstore");
const common_secrets = @import("antfly_local_sources").common_secrets;
const artifacts_object_store = @import("../artifacts/object_store.zig");
const manifest_object_store = @import("../manifest/object_store.zig");
const wal_object_store = @import("../wal/object_store.zig");
const catalog_object_store = @import("../catalog/object_store.zig");
const progress_object_store = @import("../catalog/object_progress_store.zig");
const configured_object_store_support = @import("../configured_object_store_support.zig");
const external_binding = @import("antfly_local_sources").serverless_external_source_catalog_binding;
const remote_uri = @import("antfly_local_sources").serverless_remote_uri;
const artifacts_mod = @import("../artifacts/mod.zig");
const manifest_mod = @import("../manifest/mod.zig");
const wal_mod = @import("../wal/mod.zig");
const catalog_mod = @import("../catalog/mod.zig");
const build_mod = @import("../build/mod.zig");
const query_mod = @import("../query/mod.zig");
const api_mod = @import("../api/mod.zig");
const enrichment_mod = @import("../enrichment/mod.zig");
const search_sources = @import("../search_sources.zig");
const runtime_manager = @import("manager.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const asset_producer_runtime = @import("antfly_local_sources").asset_producer_runtime;
const aws = @import("antfly_credentials").aws;
const foreign_mod = @import("../../foreign/mod.zig");
const scraping = @import("antfly_scraping");
const object_store_support = @import("antfly_local_sources").serverless_object_store_support;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const common_config = @import("antfly_local_sources").common_config;

const internal_queries = @import("../../api/internal_query_operations.zig");
const query_embedding_cache = @import("antfly_inference_query_embedding_cache");
const cache_budget = @import("antfly_cache_budget");

pub const BootstrapConfig = struct {
    pub const S3Options = object_store_support.S3Options;
    pub const GcsOptions = object_store_support.GcsOptions;
    pub const AzureOptions = object_store_support.AzureOptions;

    sql_execution_gc: ?@import("../sql/collector.zig").Collector = null,

    /// Borrowed capability-authorized client for tables hosted by a native process.
    native_location: ?struct { client: objectstore.Client, bucket: []const u8, prefix: []const u8 } = null,
    artifacts_uri: []const u8,
    manifests_uri: []const u8,
    wal_uri: []const u8,
    /// Explicit namespace format selection; legacy prefixes require migration.
    indexed_wal: bool = false,
    native_read_state: bool = false,
    resident_points: bool = false,
    wal_document_index: bool = false,
    wal_packed_pages: bool = false,
    wal_deferred_indexes: bool = false,
    /// Explicit layout-v3 activation on a new/migrated prefix. All readers and
    /// metadata writers must support catalog intents before this is selected.
    wal_catalog_fences: bool = false,
    point_read_blocks: bool = false,
    /// Managed reader contract and physical collection, new WAL prefixes only.
    wal_gc: bool = false,
    progress_uri: []const u8,
    catalog_uri: []const u8,
    s3_options: [5]?S3Options = .{ null, null, null, null, null },
    gcs_options: [5]?GcsOptions = .{ null, null, null, null, null },
    azure_options: [5]?AzureOptions = .{ null, null, null, null, null },
    query_cache_dir: ?[]const u8 = null,
    query_cache_max_bytes: u64 = 4 * 1024 * 1024 * 1024,
    query_cache_payload_max_bytes: u64 = 64 * 1024 * 1024,
    embedding_indexes_json: ?[]const u8 = null,
    embedding_cache: ?internal_queries.QueryEmbeddingCache = null,
    query_embedding_runtime: ?*managed_embedder.ProviderRuntime = null,
    inference_api_url: ?[]const u8 = null,
    inference_api_key: ?[]const u8 = null,
    /// Borrowed asset producer for named enrichments (generator, extractor,
    /// document_extraction, ...); the host owns it. Null builds the
    /// standalone producer runtime over the stack's embedding providers.
    asset_producer: ?@import("antfly_local_sources").storage_db_enrichment_asset_producer.Producer = null,
    sparse_embedding_index_name: []const u8 = search_sources.default_sparse_embedding_index_name,
    chunk_embedding_index_name: []const u8 = search_sources.default_chunk_embedding_index_name,
    chunk_embedding_dimensions: u32 = 8,
    tick_interval_ms: u64 = 25,
    role: api_mod.RuntimeRole = .combined,
    combined_mode: bool = false,
    publish_enabled: bool = true,
    compaction_enabled: bool = true,
    prune_enabled: bool = true,
    enrichment_enabled: bool = true,
    work_lease_ttl_ms: u64 = 30_000,
    work_lease_owner_id: ?[]const u8 = null,
    foreign_registry: ?*const foreign_mod.Registry = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    node_config: ?*const common_config.Config = null,
    secret_store: ?*common_secrets.FileStore = null,
    query_max_concurrent_requests: u32 = common_config.default_query_max_concurrent_requests,
    graph_execution_limits: @import("antfly_local_sources").graph_work_budget.Limits = .{},
    write_max_concurrent_requests: u32 = common_config.default_write_max_concurrent_requests,
    /// CPU fanout available to one graph-metric kernel. Work is scheduled on
    /// the shared std.Io backend, so deployments can align this with their
    /// runtime capacity instead of materializers creating private threads.
    graph_metric_max_parallelism: u8 = @intCast(build_mod.default_graph_metric_compute_parallelism),

    fn openQueryCache(cfg: *const BootstrapConfig, alloc: Allocator) !?query_mod.QueryCache {
        const root = cfg.query_cache_dir orelse return null;
        // The serverless cache verifies digests but stores the fetched
        // bytes as-is. Decide before opening even an existing cache. A
        // borrowed native mount needs an explicit node policy. Legacy URI
        // deployments opt in with a cache directory and no node config.
        const allowed = if (cfg.node_config) |node| node.allowsPlaintextQueryCache() else cfg.native_location == null;
        if (!allowed) {
            std.log.warn("skipping plaintext serverless query cache under storage protection policy", .{});
            return null;
        }
        return try query_mod.QueryCache.initWithConfig(alloc, root, .{
            .max_bytes = cfg.query_cache_max_bytes,
            .max_payload_bytes = cfg.query_cache_payload_max_bytes,
        });
    }
};

pub const RuntimeStatus = api_mod.RuntimeStatusResult;

const ConfiguredExternalSourceObjectStoreResolver = struct {
    node_config: ?*const common_config.Config = null,
    secret_store: ?*common_secrets.FileStore = null,

    fn configure(
        self: *@This(),
        node_config: ?*const common_config.Config,
        secret_store: ?*common_secrets.FileStore,
    ) void {
        self.node_config = node_config;
        self.secret_store = secret_store;
    }

    fn resolver(self: *@This()) build_mod.ExternalSourceOpenedObjectStoreResolver {
        return .{
            .ptr = self,
            .vtable = &.{ .open = open, .load_catalog = loadCatalog },
        };
    }

    fn open(
        ptr: *anyopaque,
        alloc: Allocator,
        binding: external_binding.Binding,
        options: build_mod.ExternalSourceOpenedObjectStoreResolver.OpenOptions,
    ) !object_store_support.OpenedObjectStore {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try configured_object_store_support.openBindingObjectStoreAlloc(alloc, binding, .{
            .file_bucket = options.file_bucket,
            .node_config = self.node_config,
            .secret_store = self.secret_store,
        });
    }

    fn loadCatalog(raw: *const anyopaque, alloc: Allocator, binding: external_binding.Binding, context: @import("antfly_local_sources").serverless_external_source_mod.lake_catalog.types.Context) anyerror!@import("antfly_local_sources").serverless_external_source_mod.lake_catalog.types.Table {
        const self: *const @This() = @ptrCast(@alignCast(raw));
        const result = try configured_object_store_support.executeLakeCatalogAlloc(alloc, binding, .{ .node_config = self.node_config, .secret_store = self.secret_store }, context, .load);
        return result.table;
    }
};

const S3ClientPool = struct {
    const AwsCredentialContext = @import("antfly_local_sources").serverless_aws_credential_context.AwsCredentialContext;

    const Entry = struct {
        options: object_store_support.S3Options,
        impl: *objectstore.S3.Client,
        client: objectstore.Client,
        credential_context: ?*AwsCredentialContext = null,
    };

    alloc: Allocator,
    io_impl: *std.Io.Threaded,
    entries: std.ArrayListUnmanaged(Entry) = .empty,

    fn init(alloc: Allocator) !S3ClientPool {
        const io_impl = try alloc.create(std.Io.Threaded);
        errdefer alloc.destroy(io_impl);
        // This pool lives for the complete serverless process and is shared by
        // every object-store lane. Threaded retains concurrent workers, so
        // give it finite headroom over the listener's default admitted fan-out.
        io_impl.* = threaded_io_limits.initServerlessObjectStore(alloc);
        return .{ .alloc = alloc, .io_impl = io_impl };
    }

    pub fn deinit(self: *S3ClientPool) void {
        for (self.entries.items) |*entry| {
            entry.client.deinit();
            if (entry.credential_context) |context| {
                context.deinit();
                self.alloc.destroy(context);
            }
            self.alloc.destroy(entry.impl);
        }
        self.entries.deinit(self.alloc);
        self.io_impl.deinit();
        self.alloc.destroy(self.io_impl);
        self.* = undefined;
    }

    fn getOrCreate(self: *S3ClientPool, maybe_options: ?object_store_support.S3Options) !objectstore.Client {
        const options = maybe_options orelse object_store_support.S3Options{};
        for (self.entries.items) |entry| {
            if (s3OptionsEql(entry.options, options)) return entry.client;
        }
        const dynamic_credentials = options.access_key_id == null and options.secret_access_key == null;
        if ((options.access_key_id == null) != (options.secret_access_key == null)) return error.IncompleteStaticCredentials;
        var config_options = options;
        if (dynamic_credentials) {
            config_options.access_key_id = "dynamic-provider";
            config_options.secret_access_key = "dynamic-provider";
        }
        var config = try object_store_support.s3ConfigAlloc(self.alloc, config_options);
        config.io = self.io_impl.io();
        var config_owned = true;
        errdefer if (config_owned) config.deinit(self.alloc);
        var credential_context: ?*AwsCredentialContext = null;
        errdefer if (credential_context) |context| {
            context.deinit();
            self.alloc.destroy(context);
        };
        if (dynamic_credentials) {
            const context = try self.alloc.create(AwsCredentialContext);
            errdefer self.alloc.destroy(context);
            context.* = try AwsCredentialContext.init(self.alloc, config.credentials.region, options.credential_source, self.io_impl.io());
            credential_context = context;
            config.credential_provider = context.provider();
        }
        const impl = try self.alloc.create(objectstore.S3.Client);
        errdefer self.alloc.destroy(impl);
        impl.* = try objectstore.S3.Client.init(self.alloc, config);
        config_owned = false;
        errdefer {
            var client = impl.client();
            client.deinit();
        }
        const client = impl.client();
        try self.entries.append(self.alloc, .{ .options = options, .impl = impl, .client = client, .credential_context = credential_context });
        credential_context = null;
        return client;
    }
};

const GcsClientPool = struct {
    const Entry = struct {
        options: object_store_support.GcsOptions,
        impl: *objectstore.Gcs.JsonApiClient,
        client: objectstore.Client,
    };

    alloc: Allocator,
    io: std.Io,
    entries: std.ArrayListUnmanaged(Entry) = .empty,

    fn init(alloc: Allocator, io: std.Io) GcsClientPool {
        return .{ .alloc = alloc, .io = io };
    }

    pub fn deinit(self: *GcsClientPool) void {
        for (self.entries.items) |*entry| {
            entry.client.deinit();
            self.alloc.destroy(entry.impl);
        }
        self.entries.deinit(self.alloc);
        self.* = undefined;
    }

    fn getOrCreate(self: *GcsClientPool, maybe_options: ?object_store_support.GcsOptions) !objectstore.Client {
        const options = maybe_options orelse object_store_support.GcsOptions{};
        for (self.entries.items) |entry| {
            if (gcsOptionsEql(entry.options, options)) return entry.client;
        }
        var cfg = try object_store_support.gcsConfigAlloc(self.alloc, options);
        cfg.io = self.io;
        var cfg_owned = true;
        errdefer if (cfg_owned) cfg.deinit(self.alloc);
        const impl = try self.alloc.create(objectstore.Gcs.JsonApiClient);
        errdefer self.alloc.destroy(impl);
        impl.* = try objectstore.Gcs.JsonApiClient.init(self.alloc, cfg);
        cfg_owned = false;
        errdefer {
            var client = impl.client();
            client.deinit();
        }
        const client = impl.client();
        try self.entries.append(self.alloc, .{ .options = options, .impl = impl, .client = client });
        return client;
    }
};

const AzureClientPool = struct {
    const Entry = struct {
        options: object_store_support.AzureOptions,
        /// Account authority from the URI, empty for a bare container.
        authority: []u8,
        impl: *objectstore.Azure.Client,
    };

    alloc: Allocator,
    io: std.Io,
    entries: std.ArrayListUnmanaged(Entry) = .empty,

    pub fn deinit(self: *AzureClientPool) void {
        for (self.entries.items) |entry| {
            entry.impl.deinit();
            self.alloc.destroy(entry.impl);
            self.alloc.free(entry.authority);
        }
        self.entries.deinit(self.alloc);
        self.* = undefined;
    }

    fn getOrCreate(self: *AzureClientPool, maybe_options: ?object_store_support.AzureOptions, bucket: []const u8) !objectstore.Client {
        const options = maybe_options orelse object_store_support.AzureOptions{};
        const authority = bucket[objectstore.Azure.containerName(bucket).len..];
        for (self.entries.items) |entry| {
            if (azureOptionsEql(entry.options, options) and std.mem.eql(u8, entry.authority, authority)) return entry.impl.client();
        }
        try self.entries.ensureUnusedCapacity(self.alloc, 1);
        const owned_authority = try self.alloc.dupe(u8, authority);
        errdefer self.alloc.free(owned_authority);
        const impl = try self.alloc.create(objectstore.Azure.Client);
        errdefer self.alloc.destroy(impl);
        impl.* = blk: {
            var cfg = try object_store_support.azureConfigAlloc(self.alloc, bucket, options, self.io);
            errdefer cfg.deinit(self.alloc);
            break :blk try objectstore.Azure.Client.init(self.alloc, cfg);
        };
        self.entries.appendAssumeCapacity(.{ .options = options, .authority = owned_authority, .impl = impl });
        return impl.client();
    }
};

fn azureOptionsEql(a: object_store_support.AzureOptions, b: object_store_support.AzureOptions) bool {
    if (!optionalStringEql(a.account, b.account) or !optionalStringEql(a.endpoint, b.endpoint)) return false;
    if (a.credentials.source != b.credentials.source) return false;
    inline for (common_config.Config.azure_credential_fields) |name| {
        if (!optionalStringEql(@field(a.credentials, name), @field(b.credentials, name))) return false;
    }
    return true;
}

test "serverless Azure client pool separates accounts and credentials" {
    const alloc = std.testing.allocator;
    var pool = AzureClientPool{ .alloc = alloc, .io = std.testing.io };
    defer pool.deinit();
    var key = "a2V5".*;
    var other_key = "b3RoZXI=".*;
    const options: object_store_support.AzureOptions = .{ .credentials = .{ .source = .shared_key, .account_key = &key } };
    const first = try pool.getOrCreate(options, "data@acct.dfs.core.windows.net");
    const shared = try pool.getOrCreate(options, "logs@acct.dfs.core.windows.net");
    const account = try pool.getOrCreate(options, "data@other.dfs.core.windows.net");
    const credential = try pool.getOrCreate(.{ .credentials = .{ .source = .shared_key, .account_key = &other_key } }, "data@acct.dfs.core.windows.net");
    try std.testing.expect(first.ptr == shared.ptr);
    try std.testing.expect(first.ptr != account.ptr and first.ptr != credential.ptr);
}

test "serverless S3 client pool has a finite retained-worker ceiling" {
    var pool = try S3ClientPool.init(std.testing.allocator);
    defer pool.deinit();

    try std.testing.expectEqual(
        std.Io.Limit.limited(threaded_io_limits.serverless_object_store),
        pool.io_impl.concurrent_limit,
    );
}

fn s3OptionsEql(a: object_store_support.S3Options, b: object_store_support.S3Options) bool {
    return optionalStringEql(a.endpoint, b.endpoint) and
        optionalStringEql(a.sse_kms_key_id, b.sse_kms_key_id) and
        optionalStringEql(a.region, b.region) and
        optionalStringEql(a.access_key_id, b.access_key_id) and
        optionalStringEql(a.secret_access_key, b.secret_access_key) and
        optionalStringEql(a.session_token, b.session_token) and
        credentialSourceEql(a.credential_source, b.credential_source) and
        a.use_ssl == b.use_ssl and a.addressing_style == b.addressing_style;
}

test "serverless S3 client pool isolates lanes with different storage keys" {
    var pool = try S3ClientPool.init(std.testing.allocator);
    defer pool.deinit();
    var options: object_store_support.S3Options = .{
        .endpoint = "s3.example.test",
        .region = "us-east-1",
        .access_key_id = "writer",
        .secret_access_key = "fixture",
    };
    const bucket_default = try pool.getOrCreate(options);
    options.sse_kms_key_id = "alias/wal";
    const wal = try pool.getOrCreate(options);
    try std.testing.expect(wal.ptr != bucket_default.ptr);
    try std.testing.expect((try pool.getOrCreate(options)).ptr == wal.ptr);
    options.sse_kms_key_id = "alias/artifacts";
    const artifacts = try pool.getOrCreate(options);
    try std.testing.expect(artifacts.ptr != wal.ptr);
    try std.testing.expectEqual(@as(usize, 3), pool.entries.items.len);
}

fn gcsOptionsEql(a: object_store_support.GcsOptions, b: object_store_support.GcsOptions) bool {
    return optionalStringEql(a.endpoint, b.endpoint) and
        optionalStringEql(a.upload_endpoint, b.upload_endpoint) and
        optionalStringEql(a.project_id, b.project_id) and
        a.credential_source == b.credential_source and
        optionalStringEql(a.bearer_token, b.bearer_token) and
        optionalStringEql(a.service_account_json, b.service_account_json) and
        optionalStringEql(a.credentials_path, b.credentials_path) and
        optionalStringEql(a.scope, b.scope);
}

fn credentialSourceEql(a: aws.CredentialSource, b: aws.CredentialSource) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .default => true,
        .profile => |left| blk: {
            const right = b.profile;
            break :blk std.mem.eql(u8, left.name, right.name) and optionalStringEql(left.shared_credentials_file, right.shared_credentials_file);
        },
        .web_identity => |left| blk: {
            const right = b.web_identity;
            break :blk std.mem.eql(u8, left.role_arn, right.role_arn) and
                std.mem.eql(u8, left.token_file, right.token_file) and
                std.mem.eql(u8, left.session_name, right.session_name) and
                optionalStringEql(left.sts_endpoint, right.sts_endpoint);
        },
    };
}

fn optionalStringEql(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null or b == null) return a == null and b == null;
    return std.mem.eql(u8, a.?, b.?);
}

fn ensureConfiguredBucket(client: objectstore.Client, bucket: []const u8, create_if_missing: bool) !void {
    var bucket_client = client;
    if (try bucket_client.bucketExists(bucket)) return;
    if (!create_if_missing) return error.BucketNotFound;
    try bucket_client.makeBucket(bucket);
}

fn shouldCreateBucket(options: ?object_store_support.S3Options) bool {
    return if (options) |value| value.create_bucket else false;
}

fn shouldCreateGcsBucket(options: ?object_store_support.GcsOptions) bool {
    return if (options) |value| value.create_bucket else false;
}

const OwnedS3Target = struct {
    bucket: []u8,
    prefix: []u8,

    pub fn deinit(self: *OwnedS3Target, alloc: Allocator) void {
        alloc.free(self.bucket);
        alloc.free(self.prefix);
        self.* = undefined;
    }
};

const OwnedGcsTarget = struct {
    bucket: []u8,
    prefix: []u8,

    pub fn deinit(self: *OwnedGcsTarget, alloc: Allocator) void {
        alloc.free(self.bucket);
        alloc.free(self.prefix);
        self.* = undefined;
    }
};

fn s3TargetAlloc(alloc: Allocator, uri: []const u8) !?OwnedS3Target {
    var parsed = try remote_uri.parseAlloc(alloc, uri);
    return switch (parsed) {
        .file => |value| blk: {
            alloc.free(value);
            break :blk null;
        },
        .gcs, .azure => |*value| blk: {
            value.deinit(alloc);
            break :blk null;
        },
        .s3 => |*value| .{
            .bucket = value.bucket,
            .prefix = value.prefix,
        },
    };
}

fn gcsTargetAlloc(alloc: Allocator, uri: []const u8) !?OwnedGcsTarget {
    var parsed = try remote_uri.parseAlloc(alloc, uri);
    return switch (parsed) {
        .file => |value| blk: {
            alloc.free(value);
            break :blk null;
        },
        .s3, .azure => |*value| blk: {
            value.deinit(alloc);
            break :blk null;
        },
        .gcs => |*value| .{
            .bucket = value.bucket,
            .prefix = value.prefix,
        },
    };
}

fn azureTargetAlloc(alloc: Allocator, uri: []const u8) !?remote_uri.BucketPath {
    if (remote_uri.azureLocation(uri) == null) return null;
    return try remote_uri.bucketPathFromAzureUriAlloc(alloc, uri);
}

pub const OwnedStack = struct {
    alloc: Allocator,
    s3_client_pool: S3ClientPool,
    gcs_client_pool: GcsClientPool,
    azure_client_pool: AzureClientPool,
    artifacts_impl: artifacts_object_store.ObjectStore,
    artifacts: artifacts_mod.ArtifactStore,
    manifests_impl: manifest_object_store.ObjectStore,
    manifests: manifest_mod.ManifestStore,
    wal_impl: wal_object_store.ObjectStore,
    wal: wal_mod.WalStore,
    wal_collector: ?*wal_mod.collector.Collector = null,
    progress_impl: progress_object_store.ObjectProgressStore,
    progress: catalog_mod.ProgressStore,
    work_lease_impl: build_mod.ObjectWorkLeaseStore,
    catalog_impl: catalog_object_store.ObjectStore,
    catalog_store: catalog_mod.CatalogStore,
    builder: build_mod.Builder,
    catalog: catalog_mod.CatalogService,
    external_source_object_store_resolver: ConfiguredExternalSourceObjectStoreResolver = .{},
    external_source_plan_resolver: build_mod.ExternalSourcePublicationPlanResolver = undefined,
    api: api_mod.Service,
    query_cache: ?query_mod.QueryCache = null,
    read_states: query_mod.ReadStateCache = .{},
    read_state_enabled: bool = false,
    resident_points: query_mod.ServingShard = .{},
    resident_points_enabled: bool = false,
    point_index_enabled: bool = false,
    embedding_provider_runtime: managed_embedder.ProviderRuntime,
    embedding_cache: query_embedding_cache.QueryEmbeddingCache,
    embedding_cache_budget: cache_budget.CacheBudget,
    managed_query_embedder: ?managed_embedder.ManagedEmbedder = null,
    /// The standalone asset producer runtime, when the host lends none.
    asset_runtime: ?*asset_producer_runtime.Runtime = null,
    dense_query_index_name: ?[]u8 = null,
    sparse_query_index_name: []u8 = undefined,
    owned_foreign_registry: ?*foreign_mod.Registry = null,
    query: query_mod.QueryRuntime,
    runtime: runtime_manager.ManagedRuntime,
    status: RuntimeStatus,
    handler: api_mod.HttpHandler,

    fn azureLaneClient(self: *OwnedStack, cfg: BootstrapConfig, lane: usize, bucket: []const u8) !objectstore.Client {
        const options = cfg.azure_options[lane];
        const client = try self.azure_client_pool.getOrCreate(options, bucket);
        try ensureConfiguredBucket(client, bucket, if (options) |value| value.create_bucket else false);
        return client;
    }

    pub fn init(self: *OwnedStack, alloc: Allocator, cfg: BootstrapConfig, io: std.Io) !void {
        try validateConfig(alloc, cfg);
        self.alloc = alloc;
        self.embedding_provider_runtime = managed_embedder.ProviderRuntime.init(alloc, io);
        errdefer self.embedding_provider_runtime.deinit();
        const embedding_cache_config: query_embedding_cache.Config = .{};
        self.embedding_cache_budget = cache_budget.CacheBudget.init(embedding_cache_config.max_bytes);
        self.embedding_cache = query_embedding_cache.QueryEmbeddingCache.init(alloc, io, embedding_cache_config);
        errdefer self.embedding_cache.deinit(&self.embedding_cache_budget);
        const query_embedding_runtime = cfg.query_embedding_runtime orelse &self.embedding_provider_runtime;
        self.s3_client_pool = try S3ClientPool.init(alloc);
        errdefer self.s3_client_pool.deinit();
        self.gcs_client_pool = GcsClientPool.init(alloc, self.s3_client_pool.io_impl.io());
        errdefer self.gcs_client_pool.deinit();
        self.azure_client_pool = .{ .alloc = alloc, .io = self.s3_client_pool.io_impl.io() };
        errdefer self.azure_client_pool.deinit();
        self.read_states = .{};
        self.resident_points = .{};
        self.resident_points_enabled = cfg.resident_points;
        self.read_state_enabled = cfg.native_read_state;
        self.point_index_enabled = cfg.wal_document_index;
        self.wal_collector = null;
        self.query_cache = null;
        self.managed_query_embedder = null;
        self.dense_query_index_name = null;
        self.owned_foreign_registry = null;
        var artifacts_target = try s3TargetAlloc(alloc, cfg.artifacts_uri);
        defer if (artifacts_target) |*target| target.deinit(alloc);
        var artifacts_gcs_target = try gcsTargetAlloc(alloc, cfg.artifacts_uri);
        defer if (artifacts_gcs_target) |*target| target.deinit(alloc);
        var artifacts_azure_target = try azureTargetAlloc(alloc, cfg.artifacts_uri);
        defer if (artifacts_azure_target) |*target| target.deinit(alloc);
        self.artifacts_impl = if (cfg.native_location) |location| blk: {
            const prefix = try std.fmt.allocPrint(alloc, "{s}/artifacts", .{location.prefix});
            defer alloc.free(prefix);
            break :blk try artifacts_object_store.ObjectStore.initWithClient(alloc, location.client, location.bucket, prefix);
        } else if (artifacts_target) |target| blk: {
            const client = try self.s3_client_pool.getOrCreate(cfg.s3_options[0]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateBucket(cfg.s3_options[0]));
            break :blk try artifacts_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (artifacts_gcs_target) |target| blk: {
            const client = try self.gcs_client_pool.getOrCreate(cfg.gcs_options[0]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateGcsBucket(cfg.gcs_options[0]));
            break :blk try artifacts_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (artifacts_azure_target) |target| blk: {
            const client = try self.azureLaneClient(cfg, 0, target.bucket);
            break :blk try artifacts_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else try artifacts_object_store.ObjectStore.initRemoteUriWithS3Options(alloc, cfg.artifacts_uri, cfg.s3_options[0]);
        self.artifacts = self.artifacts_impl.artifactStore();
        self.artifacts.canonical_point_bodies = cfg.point_read_blocks;
        self.artifacts.point_read_blocks = cfg.point_read_blocks;
        errdefer self.artifacts.deinit();

        var manifests_target = try s3TargetAlloc(alloc, cfg.manifests_uri);
        defer if (manifests_target) |*target| target.deinit(alloc);
        var manifests_gcs_target = try gcsTargetAlloc(alloc, cfg.manifests_uri);
        defer if (manifests_gcs_target) |*target| target.deinit(alloc);
        var manifests_azure_target = try azureTargetAlloc(alloc, cfg.manifests_uri);
        defer if (manifests_azure_target) |*target| target.deinit(alloc);
        self.manifests_impl = if (cfg.native_location) |location| blk: {
            const prefix = try std.fmt.allocPrint(alloc, "{s}/manifests", .{location.prefix});
            defer alloc.free(prefix);
            break :blk try manifest_object_store.ObjectStore.initWithClient(alloc, location.client, location.bucket, prefix);
        } else if (manifests_target) |target| blk: {
            const client = try self.s3_client_pool.getOrCreate(cfg.s3_options[1]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateBucket(cfg.s3_options[1]));
            break :blk try manifest_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (manifests_gcs_target) |target| blk: {
            const client = try self.gcs_client_pool.getOrCreate(cfg.gcs_options[1]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateGcsBucket(cfg.gcs_options[1]));
            break :blk try manifest_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (manifests_azure_target) |target| blk: {
            const client = try self.azureLaneClient(cfg, 1, target.bucket);
            break :blk try manifest_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else try manifest_object_store.ObjectStore.initRemoteUriWithS3Options(alloc, cfg.manifests_uri, cfg.s3_options[1]);
        self.manifests = self.manifests_impl.manifestStore();
        errdefer self.manifests.deinit();

        var wal_target = try s3TargetAlloc(alloc, cfg.wal_uri);
        defer if (wal_target) |*target| target.deinit(alloc);
        var wal_gcs_target = try gcsTargetAlloc(alloc, cfg.wal_uri);
        defer if (wal_gcs_target) |*target| target.deinit(alloc);
        var wal_azure_target = try azureTargetAlloc(alloc, cfg.wal_uri);
        defer if (wal_azure_target) |*target| target.deinit(alloc);
        self.wal_impl = if (cfg.native_location) |location| blk: {
            const prefix = try std.fmt.allocPrint(alloc, "{s}/wal", .{location.prefix});
            defer alloc.free(prefix);
            break :blk try wal_object_store.ObjectStore.initWithClient(alloc, location.client, location.bucket, prefix);
        } else if (wal_target) |target| blk: {
            const client = try self.s3_client_pool.getOrCreate(cfg.s3_options[2]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateBucket(cfg.s3_options[2]));
            break :blk try wal_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (wal_gcs_target) |target| blk: {
            const client = try self.gcs_client_pool.getOrCreate(cfg.gcs_options[2]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateGcsBucket(cfg.gcs_options[2]));
            break :blk try wal_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (wal_azure_target) |target| blk: {
            const client = try self.azureLaneClient(cfg, 2, target.bucket);
            break :blk try wal_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else try wal_object_store.ObjectStore.initRemoteUriWithS3Options(alloc, cfg.wal_uri, cfg.s3_options[2]);
        self.wal = self.wal_impl.walStore();
        // Establish unwind ownership before configuration can perform I/O.
        if (cfg.indexed_wal) self.wal_impl.enableIndexed(.{ .catalog_fences = cfg.wal_catalog_fences, .read_state = cfg.native_read_state, .document_index = cfg.wal_document_index, .packed_pages = cfg.wal_packed_pages, .deferred_indexes = cfg.wal_deferred_indexes, .managed_collection = cfg.wal_gc }) catch |err| {
            self.wal.deinit();
            return err;
        };
        if (!cfg.indexed_wal) self.wal_impl.selectLegacy() catch |err| {
            self.wal.deinit();
            return err;
        };
        self.wal = self.wal_impl.walStore();
        errdefer self.wal.deinit();
        if (cfg.wal_gc) {
            const collector = try alloc.create(wal_mod.collector.Collector);
            collector.* = wal_mod.collector.Collector.init(alloc, self.wal_impl.indexed.?, io);
            self.wal_collector = collector;
        }
        errdefer if (self.wal_collector) |collector| alloc.destroy(collector);

        var progress_target = try s3TargetAlloc(alloc, cfg.progress_uri);
        defer if (progress_target) |*target| target.deinit(alloc);
        var progress_gcs_target = try gcsTargetAlloc(alloc, cfg.progress_uri);
        defer if (progress_gcs_target) |*target| target.deinit(alloc);
        var progress_azure_target = try azureTargetAlloc(alloc, cfg.progress_uri);
        defer if (progress_azure_target) |*target| target.deinit(alloc);
        self.progress_impl = if (cfg.native_location) |location| blk: {
            const prefix = try std.fmt.allocPrint(alloc, "{s}/progress", .{location.prefix});
            defer alloc.free(prefix);
            break :blk try progress_object_store.ObjectProgressStore.initWithClient(alloc, location.client, location.bucket, prefix);
        } else if (progress_target) |target| blk: {
            const client = try self.s3_client_pool.getOrCreate(cfg.s3_options[3]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateBucket(cfg.s3_options[3]));
            break :blk try progress_object_store.ObjectProgressStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (progress_gcs_target) |target| blk: {
            const client = try self.gcs_client_pool.getOrCreate(cfg.gcs_options[3]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateGcsBucket(cfg.gcs_options[3]));
            break :blk try progress_object_store.ObjectProgressStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (progress_azure_target) |target| blk: {
            const client = try self.azureLaneClient(cfg, 3, target.bucket);
            break :blk try progress_object_store.ObjectProgressStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else try progress_object_store.ObjectProgressStore.initRemoteUriWithS3Options(alloc, cfg.progress_uri, cfg.s3_options[3]);
        self.progress = self.progress_impl.progressStore();
        errdefer self.progress.deinit();
        self.work_lease_impl = try build_mod.ObjectWorkLeaseStore.initWithClient(
            alloc,
            self.progress_impl.client,
            self.progress_impl.bucket,
            self.progress_impl.prefix,
        );
        errdefer self.work_lease_impl.deinit();

        var catalog_target = try s3TargetAlloc(alloc, cfg.catalog_uri);
        defer if (catalog_target) |*target| target.deinit(alloc);
        var catalog_gcs_target = try gcsTargetAlloc(alloc, cfg.catalog_uri);
        defer if (catalog_gcs_target) |*target| target.deinit(alloc);
        var catalog_azure_target = try azureTargetAlloc(alloc, cfg.catalog_uri);
        defer if (catalog_azure_target) |*target| target.deinit(alloc);
        self.catalog_impl = if (cfg.native_location) |location| blk: {
            const prefix = try std.fmt.allocPrint(alloc, "{s}/catalog", .{location.prefix});
            defer alloc.free(prefix);
            break :blk try catalog_object_store.ObjectStore.initWithClient(alloc, location.client, location.bucket, prefix);
        } else if (catalog_target) |target| blk: {
            const client = try self.s3_client_pool.getOrCreate(cfg.s3_options[4]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateBucket(cfg.s3_options[4]));
            break :blk try catalog_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (catalog_gcs_target) |target| blk: {
            const client = try self.gcs_client_pool.getOrCreate(cfg.gcs_options[4]);
            try ensureConfiguredBucket(client, target.bucket, shouldCreateGcsBucket(cfg.gcs_options[4]));
            break :blk try catalog_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else if (catalog_azure_target) |target| blk: {
            const client = try self.azureLaneClient(cfg, 4, target.bucket);
            break :blk try catalog_object_store.ObjectStore.initWithClient(alloc, client, target.bucket, target.prefix);
        } else try catalog_object_store.ObjectStore.initRemoteUriWithS3Options(alloc, cfg.catalog_uri, cfg.s3_options[4]);
        self.catalog_store = self.catalog_impl.catalogStore();
        errdefer self.catalog_store.deinit();

        self.builder = build_mod.Builder.init(alloc, &self.artifacts, &self.manifests, &self.progress, &self.wal);
        self.builder.deferred_wal_maintenance = cfg.wal_deferred_indexes;
        self.builder.setIo(io);
        try self.builder.setGraphMetricMaxParallelism(cfg.graph_metric_max_parallelism);
        self.catalog = catalog_mod.CatalogService.init(alloc, &self.artifacts, &self.manifests, &self.progress, &self.wal, &self.builder, &self.catalog_store);
        self.external_source_object_store_resolver = .{};
        self.external_source_object_store_resolver.configure(cfg.node_config, cfg.secret_store);
        self.external_source_plan_resolver = build_mod.ExternalSourcePublicationPlanResolver.init(
            self.external_source_object_store_resolver.resolver(),
            .{},
        );
        self.catalog.setExternalSourcePlanResolver(self.external_source_plan_resolver.planResolver());
        self.api = api_mod.Service.init(alloc, &self.wal, &self.builder);
        self.query_cache = try cfg.openQueryCache(alloc);
        self.query = if (self.query_cache) |*query_cache|
            query_mod.QueryRuntime.initWithCache(alloc, &self.artifacts, &self.manifests, &self.progress, query_cache)
        else
            query_mod.QueryRuntime.init(alloc, &self.artifacts, &self.manifests, &self.progress);
        var query_cache_owned = self.query_cache != null;
        errdefer if (query_cache_owned) self.query_cache.?.deinit();
        var query_owned = true;
        errdefer if (query_owned) self.query.deinit();
        self.status = try runtimeStatusAlloc(alloc, cfg);
        var status_owned = true;
        errdefer if (status_owned) self.status.deinit(alloc);
        if (cfg.asset_producer == null) self.asset_runtime = try asset_producer_runtime.Runtime.createOwned(alloc, io, .{
            .provider_runtime = &self.embedding_provider_runtime,
            .inference_api_url = cfg.inference_api_url,
            .inference_api_key = cfg.inference_api_key,
            .secret_store = cfg.secret_store,
        });
        errdefer self.destroyAssetRuntime();
        self.runtime = runtime_manager.ManagedRuntime.initWithIo(alloc, io, .{
            .tick_interval_ms = cfg.tick_interval_ms,
            .sql_execution_gc = cfg.sql_execution_gc,
            .role = cfg.role,
            .publish_enabled = cfg.publish_enabled,
            .compaction_enabled = cfg.compaction_enabled,
            .prune_enabled = cfg.prune_enabled,
            .enrichment_enabled = cfg.enrichment_enabled,
            .embedder_options = .{
                .io = io,
                .bounded_http_request = true,
                .secret_store = cfg.secret_store,
                .remote_content = cfg.remote_content,
            },
            .asset_producer = cfg.asset_producer orelse self.asset_runtime.?.producer(),
        }, &self.catalog, build_mod.Pruner.init(alloc, &self.artifacts, &self.manifests, &self.progress, &self.wal));
        var runtime_owned = true;
        errdefer if (runtime_owned) self.runtime.deinit();
        self.runtime.wal_collector = self.wal_collector;
        const generated_lease_owner = if (cfg.work_lease_owner_id == null)
            try workLeaseOwnerIdAlloc(alloc, io)
        else
            null;
        defer if (generated_lease_owner) |owner_id| alloc.free(owner_id);
        try self.runtime.configureWorkLease(
            self.work_lease_impl.provider(),
            cfg.work_lease_owner_id orelse generated_lease_owner.?,
            std.math.mul(u64, cfg.work_lease_ttl_ms, std.time.ns_per_ms) catch
                return error.WorkLeaseTtlOverflow,
        );
        self.runtime.setCompactor(build_mod.Compactor.init(alloc, &self.artifacts, &self.manifests, &self.progress));
        var enricher = enrichment_mod.SparseEnricher.init(alloc, &self.artifacts, &self.manifests, &self.progress, &self.wal);
        var enricher_owned = true;
        errdefer if (enricher_owned) enricher.deinit();
        var pending_query_embedder: ?managed_embedder.ManagedEmbedder = null;
        errdefer if (pending_query_embedder) |*query_embedder| query_embedder.deinit();
        var pending_dense_query_index_name: ?[]u8 = null;
        errdefer if (pending_dense_query_index_name) |index_name| alloc.free(index_name);
        if (cfg.embedding_indexes_json) |indexes_json| {
            const embedder_options = managed_embedder.InitOptions{
                .io = io,
                .bounded_http_request = true,
                .secret_store = cfg.secret_store,
                .remote_content = cfg.remote_content,
                .provider_runtime = query_embedding_runtime,
                .remote_capability_cache = &query_embedding_runtime.remote_capability_cache,
                .inference_api_url = cfg.inference_api_url,
                .inference_api_key = cfg.inference_api_key,
            };
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
            defer parsed.deinit();
            var query_embedder = try managed_embedder.ManagedEmbedder.initDenseFromIndexValueObjectWithOptions(alloc, parsed.value, embedder_options);
            var query_embedder_owned = true;
            errdefer if (query_embedder_owned) query_embedder.deinit();
            if (query_embedder.hasDenseEntries()) {
                pending_query_embedder = query_embedder;
                query_embedder_owned = false;
                pending_dense_query_index_name = try alloc.dupe(u8, cfg.chunk_embedding_index_name);
            } else {
                query_embedder.deinit();
                query_embedder_owned = false;
            }
            if (try managed_embedder.ManagedEmbedder.createSparseEmbedderFromIndexValueWithOptions(alloc, parsed.value, embedder_options)) |sparse_embedder| {
                var embedder_owned = true;
                errdefer if (embedder_owned) sparse_embedder.deinit(alloc);
                try enricher.setSparseEmbedder(sparse_embedder, cfg.sparse_embedding_index_name);
                embedder_owned = false;
            }
            if (try managed_embedder.ManagedEmbedder.createDenseEmbedderFromIndexValueWithOptions(alloc, parsed.value, embedder_options)) |dense_embedder| {
                var embedder_owned = true;
                errdefer if (embedder_owned) dense_embedder.deinit(alloc);
                try enricher.setChunkEmbedder(dense_embedder, cfg.chunk_embedding_index_name, cfg.chunk_embedding_dimensions);
                embedder_owned = false;
                try enricher.configureModelChunkerFromIndexes(parsed.value, cfg.chunk_embedding_index_name, embedder_options);
            }
        }
        const sparse_query_index_name = try alloc.dupe(u8, cfg.sparse_embedding_index_name);
        var sparse_query_index_name_owned = true;
        errdefer if (sparse_query_index_name_owned) alloc.free(sparse_query_index_name);

        // Commit the interdependent runtime resources only after every
        // fallible allocation and provider construction has succeeded. This
        // keeps init failure cleanup local and prevents partially initialized
        // fields from leaking or being observed by the handler.
        self.managed_query_embedder = pending_query_embedder;
        pending_query_embedder = null;
        self.dense_query_index_name = pending_dense_query_index_name;
        pending_dense_query_index_name = null;
        self.sparse_query_index_name = sparse_query_index_name;
        sparse_query_index_name_owned = false;
        self.runtime.setEnricher(enricher);
        enricher_owned = false;
        self.handler = api_mod.HttpHandler.init(alloc, &self.api, &self.catalog, &self.manifests, &self.progress, &self.query, &self.status);
        if (cfg.indexed_wal) self.handler.live_read_options = .{ .resident_shard = if (cfg.resident_points) &self.resident_points else null, .resident_allocator = if (cfg.resident_points) self.alloc else null, .view = .{
            .state_cache = if (self.read_state_enabled) &self.read_states else null,
            .cache_allocator = if (self.read_state_enabled) self.alloc else null,
        } };
        try self.handler.setGraphExecutionLimits(cfg.graph_execution_limits);
        self.handler.setIo(io);
        self.handler.setEmbeddingProviderRuntime(query_embedding_runtime);
        self.handler.embedding_cache = cfg.embedding_cache orelse .{ .cache = &self.embedding_cache, .budget = &self.embedding_cache_budget };
        self.handler.inference_api_url = cfg.inference_api_url;
        self.handler.inference_api_key = cfg.inference_api_key;
        self.handler.embedding_secret_store = cfg.secret_store;
        self.handler.configureAdmission(cfg.query_max_concurrent_requests, cfg.write_max_concurrent_requests);
        self.handler.setRemoteContent(cfg.remote_content);
        if (self.query_cache) |*query_cache| self.handler.setQueryCache(query_cache);
        self.handler.setPublishedSearchSources(search_sources.publishedSearchSourcesForNames(
            self.dense_query_index_name,
            self.sparse_query_index_name,
        ));
        if (cfg.foreign_registry) |registry| {
            self.handler.setForeignRegistry(registry);
        } else {
            const registry = alloc.create(foreign_mod.Registry) catch null;
            if (registry) |value| {
                value.* = .{};
                if (foreign_mod.registerDefaultPostgresExecutor(alloc, value)) |_| {
                    self.owned_foreign_registry = value;
                    self.handler.setForeignRegistry(value);
                } else |_| {
                    value.deinit(alloc);
                    alloc.destroy(value);
                }
            }
        }
        if (self.managed_query_embedder) |*query_embedder| {
            self.handler.setManagedDenseQueryEmbedder(query_embedder, self.dense_query_index_name.?);
        }
        self.handler.setRuntimeMetrics(&self.runtime);
        runtime_owned = false;
        status_owned = false;
        query_owned = false;
        query_cache_owned = false;
    }

    /// Open a caller-owned fresh session over the same core used by the WASM
    /// host. Only derived bounded overlays survive in the stack's cache.
    pub fn openLiveSession(self: *OwnedStack, alloc: Allocator, namespace: []const u8, options: query_mod.live_session.Session.Options) !*query_mod.live_session.Session {
        var configured = options;
        if (self.resident_points_enabled) {
            configured.resident_shard = &self.resident_points;
            configured.resident_allocator = self.alloc;
        }
        if (self.read_state_enabled) {
            configured.view.state_cache = &self.read_states;
            configured.view.cache_allocator = self.alloc;
        }
        if (!self.point_index_enabled) configured.view.point_id = null;
        return query_mod.live_session.Session.open(alloc, &self.query, &self.wal, namespace, configured);
    }

    fn destroyAssetRuntime(self: *OwnedStack) void {
        const runtime = self.asset_runtime orelse return;
        runtime.deinit();
        self.alloc.destroy(runtime);
        self.asset_runtime = null;
    }

    pub fn deinit(self: *OwnedStack) void {
        self.resident_points.deinit(self.alloc);
        self.read_states.deinit();
        self.runtime.deinit();
        self.destroyAssetRuntime();
        if (self.wal_collector) |collector| self.alloc.destroy(collector);
        if (self.managed_query_embedder) |*query_embedder| query_embedder.deinit();
        self.embedding_cache.deinit(&self.embedding_cache_budget);
        self.embedding_provider_runtime.deinit();
        if (self.dense_query_index_name) |index_name| self.alloc.free(index_name);
        self.alloc.free(self.sparse_query_index_name);
        if (self.owned_foreign_registry) |registry| {
            registry.deinit(self.alloc);
            self.alloc.destroy(registry);
        }
        self.status.deinit(self.alloc);
        self.query.deinit();
        if (self.query_cache) |*query_cache| query_cache.deinit();
        self.catalog_store.deinit();
        self.work_lease_impl.deinit();
        self.progress.deinit();
        self.wal.deinit();
        self.manifests.deinit();
        self.artifacts.deinit();
        self.azure_client_pool.deinit();
        self.gcs_client_pool.deinit();
        self.s3_client_pool.deinit();
        self.* = undefined;
    }
};

fn workLeaseOwnerIdAlloc(alloc: Allocator, io: std.Io) ![]u8 {
    var entropy: [2]u64 = undefined;
    io.random(std.mem.asBytes(&entropy));
    return try std.fmt.allocPrint(
        alloc,
        "serverless-{x:0>16}{x:0>16}",
        .{ entropy[0], entropy[1] },
    );
}

pub fn validateConfig(alloc: Allocator, cfg: BootstrapConfig) !void {
    if ((cfg.resident_points or cfg.native_read_state or cfg.wal_document_index or cfg.wal_gc or cfg.wal_packed_pages or cfg.wal_deferred_indexes or cfg.wal_catalog_fences) and !cfg.indexed_wal) return error.IndexedWalRequired;
    if (cfg.tick_interval_ms == 0) return error.InvalidTickInterval;
    if (cfg.graph_metric_max_parallelism == 0 or cfg.graph_metric_max_parallelism > build_mod.max_graph_metric_compute_parallelism)
        return error.InvalidGraphMetricBuildOptions;
    if (cfg.work_lease_ttl_ms == 0) return error.InvalidWorkLeaseTtl;
    if (cfg.work_lease_owner_id) |owner_id| {
        if (std.mem.trim(u8, owner_id, &std.ascii.whitespace).len == 0) {
            return error.InvalidWorkLeaseOwner;
        }
    }
    if (cfg.query_cache_dir) |path| {
        if (std.mem.trim(u8, path, &std.ascii.whitespace).len == 0) return error.InvalidQueryCacheDir;
        if (cfg.query_cache_max_bytes == 0) return error.InvalidQueryCacheBudget;
        if (cfg.query_cache_payload_max_bytes == 0) return error.InvalidQueryCachePayloadBudget;
        if (cfg.query_cache_payload_max_bytes > cfg.query_cache_max_bytes) return error.QueryCachePayloadExceedsBudget;
    }

    if (cfg.native_location != null) return;
    for ([_][]const u8{
        cfg.artifacts_uri,
        cfg.manifests_uri,
        cfg.wal_uri,
        cfg.progress_uri,
        cfg.catalog_uri,
    }, 0..) |uri, lane_index| {
        var parsed = try remote_uri.parseAlloc(alloc, uri);
        defer switch (parsed) {
            .file => |value| alloc.free(value),
            .gcs => |*value| value.deinit(alloc),
            .s3, .azure => |*value| value.deinit(alloc),
        };

        switch (parsed) {
            .file => {},
            .gcs => {
                var gcs_cfg = try object_store_support.gcsConfigAlloc(alloc, cfg.gcs_options[lane_index]);
                gcs_cfg.deinit(alloc);
            },
            .s3 => {
                var s3_cfg = try object_store_support.s3ConfigAlloc(alloc, cfg.s3_options[lane_index]);
                s3_cfg.deinit(alloc);
            },
            .azure => |value| {
                var azure_cfg = try object_store_support.azureConfigAlloc(alloc, value.bucket, cfg.azure_options[lane_index], null);
                azure_cfg.deinit(alloc);
            },
        }
    }
}

pub fn runtimeStatusAlloc(alloc: Allocator, cfg: BootstrapConfig) !RuntimeStatus {
    const targets = try alloc.alloc(api_mod.RuntimeStorageTarget, 5);
    errdefer alloc.free(targets);

    const lanes = [_][]const u8{ "artifacts", "manifests", "wal", "progress", "catalog" };
    const uris = [_][]const u8{
        cfg.artifacts_uri,
        cfg.manifests_uri,
        cfg.wal_uri,
        cfg.progress_uri,
        cfg.catalog_uri,
    };

    var initialized: usize = 0;
    errdefer {
        for (targets[0..initialized]) |*target| target.deinit(alloc);
        alloc.free(targets);
    }

    for (lanes, uris, 0..) |lane, uri, idx| {
        targets[idx] = try targetFromUriAlloc(alloc, lane, uri);
        initialized += 1;
    }

    return .{
        .role = cfg.role,
        .combined_mode = cfg.combined_mode,
        .tick_interval_ms = cfg.tick_interval_ms,
        .validated = true,
        .publish_enabled = cfg.publish_enabled,
        .compaction_enabled = cfg.compaction_enabled,
        .prune_enabled = cfg.prune_enabled,
        .enrichment_enabled = cfg.enrichment_enabled,
        .published_search_sources = try search_sources.publishedSearchSourcesForNamesAlloc(
            alloc,
            if (cfg.embedding_indexes_json != null) cfg.chunk_embedding_index_name else null,
            cfg.sparse_embedding_index_name,
        ),
        .targets = targets,
    };
}

fn targetFromUriAlloc(alloc: Allocator, lane: []const u8, uri: []const u8) !api_mod.RuntimeStorageTarget {
    var parsed = try remote_uri.parseAlloc(alloc, uri);
    defer switch (parsed) {
        .file => |value| alloc.free(value),
        .gcs => |*value| value.deinit(alloc),
        .s3, .azure => |*value| value.deinit(alloc),
    };

    return switch (parsed) {
        .file => |path| .{
            .lane = try alloc.dupe(u8, lane),
            .uri = try alloc.dupe(u8, uri),
            .backend = .file,
            .path = try alloc.dupe(u8, path),
        },
        .gcs => |value| .{
            .lane = try alloc.dupe(u8, lane),
            .uri = try alloc.dupe(u8, uri),
            .backend = .gs,
            .bucket = try alloc.dupe(u8, value.bucket),
            .prefix = try alloc.dupe(u8, value.prefix),
        },
        .s3 => |value| .{
            .lane = try alloc.dupe(u8, lane),
            .uri = try alloc.dupe(u8, uri),
            .backend = .s3,
            .bucket = try alloc.dupe(u8, value.bucket),
            .prefix = try alloc.dupe(u8, value.prefix),
        },
        .azure => |value| .{
            .lane = try alloc.dupe(u8, lane),
            .uri = try alloc.dupe(u8, uri),
            .backend = .az,
            .bucket = try alloc.dupe(u8, value.bucket),
            .prefix = try alloc.dupe(u8, value.prefix),
        },
    };
}

test "runtime bootstrap assembles serverless stack from uri config" {
    const alloc = std.testing.allocator;

    var artifacts_buf: [256]u8 = undefined;
    var manifests_buf: [256]u8 = undefined;
    var wal_buf: [256]u8 = undefined;
    var progress_buf: [256]u8 = undefined;
    var catalog_buf: [256]u8 = undefined;
    const artifacts_root = tmpPath(&artifacts_buf, "bootstrap-artifacts");
    const manifests_root = tmpPath(&manifests_buf, "bootstrap-manifests");
    const wal_root = tmpPath(&wal_buf, "bootstrap-wal");
    const progress_root = tmpPath(&progress_buf, "bootstrap-progress");
    const catalog_root = tmpPath(&catalog_buf, "bootstrap-catalog");
    defer cleanupTmp(artifacts_root);
    defer cleanupTmp(manifests_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(progress_root);
    defer cleanupTmp(catalog_root);

    const artifacts_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(artifacts_root)});
    defer alloc.free(artifacts_uri);
    const manifests_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(manifests_root)});
    defer alloc.free(manifests_uri);
    const wal_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(wal_root)});
    defer alloc.free(wal_uri);
    const progress_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(progress_root)});
    defer alloc.free(progress_uri);
    const catalog_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(catalog_root)});
    defer alloc.free(catalog_uri);

    var stack: OwnedStack = undefined;
    try stack.init(alloc, .{
        .artifacts_uri = artifacts_uri,
        .manifests_uri = manifests_uri,
        .wal_uri = wal_uri,
        .progress_uri = progress_uri,
        .catalog_uri = catalog_uri,
        .query_cache_dir = null,
        .tick_interval_ms = 1,
        .role = .combined,
        .combined_mode = true,
    }, std.testing.io);
    defer stack.deinit();

    try std.testing.expect(stack.status.combined_mode);

    try std.testing.expect(try stack.catalog.ensureTable("docs", 100));

    const mutations = [_]api_mod.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "alpha" },
    };
    var ingest = try stack.api.ingestTableBatch(.{
        .table_name = "docs",
        .timestamp_ns = 123,
        .mutations = &mutations,
    });
    defer ingest.deinit(alloc);

    var build = try stack.catalog.buildTable("docs");
    defer build.deinit(alloc);
    try std.testing.expect(build.published);

    var resp = try stack.handler.handle(.{
        .method = .get,
        .path = "/tables/docs/query/published",
    });
    defer resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"table_name\":\"docs\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"doc_id\":\"doc-a\"") != null);
}

test "serverless runtime bootstrap failure unwinds query cache and runtime ownership" {
    const alloc = std.testing.allocator;

    var artifacts_buf: [256]u8 = undefined;
    var manifests_buf: [256]u8 = undefined;
    var wal_buf: [256]u8 = undefined;
    var progress_buf: [256]u8 = undefined;
    var catalog_buf: [256]u8 = undefined;
    var cache_buf: [256]u8 = undefined;
    const artifacts_root = tmpPath(&artifacts_buf, "bootstrap-failure-artifacts");
    const manifests_root = tmpPath(&manifests_buf, "bootstrap-failure-manifests");
    const wal_root = tmpPath(&wal_buf, "bootstrap-failure-wal");
    const progress_root = tmpPath(&progress_buf, "bootstrap-failure-progress");
    const catalog_root = tmpPath(&catalog_buf, "bootstrap-failure-catalog");
    const cache_root = tmpPath(&cache_buf, "bootstrap-failure-cache");
    defer cleanupTmp(artifacts_root);
    defer cleanupTmp(manifests_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(progress_root);
    defer cleanupTmp(catalog_root);
    defer cleanupTmp(cache_root);

    const artifacts_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(artifacts_root)});
    defer alloc.free(artifacts_uri);
    const manifests_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(manifests_root)});
    defer alloc.free(manifests_uri);
    const wal_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(wal_root)});
    defer alloc.free(wal_uri);
    const progress_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(progress_root)});
    defer alloc.free(progress_uri);
    const catalog_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(catalog_root)});
    defer alloc.free(catalog_uri);

    const base = BootstrapConfig{
        .artifacts_uri = artifacts_uri,
        .manifests_uri = manifests_uri,
        .wal_uri = wal_uri,
        .progress_uri = progress_uri,
        .catalog_uri = catalog_uri,
        .query_cache_dir = std.mem.span(cache_root),
        .query_cache_max_bytes = 1024 * 1024,
        .query_cache_payload_max_bytes = 256 * 1024,
        .tick_interval_ms = 1,
    };
    var invalid = base;
    invalid.embedding_indexes_json = "{";

    var failed_stack: OwnedStack = undefined;
    try std.testing.expectError(error.UnexpectedEndOfInput, failed_stack.init(alloc, invalid, std.testing.io));

    // A clean retry exercises file/lease release as well as allocator cleanup.
    var retry_stack: OwnedStack = undefined;
    try retry_stack.init(alloc, base, std.testing.io);
    retry_stack.deinit();
}

test "runtime bootstrap wires foreign registry into public join handler" {
    const alloc = std.testing.allocator;

    const DummyForeign = struct {
        fn destroy(ptr: *anyopaque, inner_alloc: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            inner_alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: std.mem.Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"cust:a\",\"name\":\"Alice\"}", .{});
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 64 };
        }

        fn factory(inner_alloc: std.mem.Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned = config;
            defer owned.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                },
            };
        }
    };

    var artifacts_buf: [256]u8 = undefined;
    var manifests_buf: [256]u8 = undefined;
    var wal_buf: [256]u8 = undefined;
    var progress_buf: [256]u8 = undefined;
    var catalog_buf: [256]u8 = undefined;
    const artifacts_root = tmpPath(&artifacts_buf, "bootstrap-foreign-artifacts");
    const manifests_root = tmpPath(&manifests_buf, "bootstrap-foreign-manifests");
    const wal_root = tmpPath(&wal_buf, "bootstrap-foreign-wal");
    const progress_root = tmpPath(&progress_buf, "bootstrap-foreign-progress");
    const catalog_root = tmpPath(&catalog_buf, "bootstrap-foreign-catalog");
    defer cleanupTmp(artifacts_root);
    defer cleanupTmp(manifests_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(progress_root);
    defer cleanupTmp(catalog_root);

    const artifacts_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(artifacts_root)});
    defer alloc.free(artifacts_uri);
    const manifests_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(manifests_root)});
    defer alloc.free(manifests_uri);
    const wal_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(wal_root)});
    defer alloc.free(wal_uri);
    const progress_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(progress_root)});
    defer alloc.free(progress_uri);
    const catalog_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(catalog_root)});
    defer alloc.free(catalog_uri);

    var foreign_registry = foreign_mod.Registry{};
    defer foreign_registry.deinit(alloc);
    try foreign_registry.register(alloc, .postgres, DummyForeign.factory);

    var stack: OwnedStack = undefined;
    try stack.init(alloc, .{
        .artifacts_uri = artifacts_uri,
        .manifests_uri = manifests_uri,
        .wal_uri = wal_uri,
        .progress_uri = progress_uri,
        .catalog_uri = catalog_uri,
        .query_cache_dir = null,
        .tick_interval_ms = 1,
        .role = .combined,
        .combined_mode = true,
        .foreign_registry = &foreign_registry,
    }, std.testing.io);
    defer stack.deinit();

    try std.testing.expect(try stack.catalog.ensureTable("orders", 100));

    const mutations = [_]api_mod.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "order:1", .body = "{\"body\":\"alpha order\",\"customer_id\":\"cust:a\"}" },
    };
    var ingest = try stack.api.ingestTableBatch(.{
        .table_name = "orders",
        .timestamp_ns = 123,
        .mutations = &mutations,
    });
    defer ingest.deinit(alloc);

    var build = try stack.catalog.buildTable("orders");
    defer build.deinit(alloc);
    try std.testing.expect(build.published);

    var resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/orders/query",
        .body =
        \\{"full_text_search":{"query":"body:order"},"fields":["customer_id"],"join":{"right_table":"pg_customers","join_type":"inner","on":{"left_field":"customer_id","right_field":"id","operator":"eq"}},"foreign_sources":{"pg_customers":{"type":"postgres","dsn":"postgres://db","postgres_table":"customers"}}}
        ,
    });
    defer resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"pg_customers.name\":\"Alice\"") != null);
}

test "runtime bootstrap supports published semantic search with embedding_template and remoteText" {
    const alloc = std.testing.allocator;
    const http_common = @import("../../raft/transport/http_common.zig");
    const std_http_listener = @import("../../raft/transport/std_http_listener.zig");

    const FakeEmbeddingProvider = struct {
        fn executor() http_common.RequestExecutor {
            return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
        }

        fn execute(_: *anyopaque, req_alloc: Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/v1/embeddings"));
            const alpha = std.mem.indexOf(u8, req.body, "alpha") != null;
            const beta = std.mem.indexOf(u8, req.body, "beta") != null;
            const vector = if (alpha and !beta)
                "[1,0,0]"
            else if (beta and !alpha)
                "[0,1,0]"
            else
                "[0.5,0.5,0]";
            const body = try std.fmt.allocPrint(
                req_alloc,
                "{{\"object\":\"list\",\"data\":[{{\"object\":\"embedding\",\"index\":0,\"embedding\":{s}}}],\"model\":\"text-embedding-3-small\",\"usage\":{{\"prompt_tokens\":1,\"total_tokens\":1}}}}",
                .{vector},
            );
            return .{
                .status = 200,
                .content_type = try req_alloc.dupe(u8, "application/json"),
                .body = body,
            };
        }
    };

    const FakeRemoteAssets = struct {
        fn executor() http_common.RequestExecutor {
            return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
        }

        fn execute(_: *anyopaque, req_alloc: Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.GET, req.method);
            if (std.mem.endsWith(u8, req.uri, "/alpha.txt")) {
                return .{
                    .status = 200,
                    .content_type = try req_alloc.dupe(u8, "text/plain"),
                    .body = try req_alloc.dupe(u8, "alpha transcript"),
                };
            }
            if (std.mem.endsWith(u8, req.uri, "/beta.txt")) {
                return .{
                    .status = 200,
                    .content_type = try req_alloc.dupe(u8, "text/plain"),
                    .body = try req_alloc.dupe(u8, "beta transcript"),
                };
            }
            if (std.mem.endsWith(u8, req.uri, "/kitten.png")) {
                return .{
                    .status = 200,
                    .content_type = try req_alloc.dupe(u8, "image/png"),
                    .body = try req_alloc.dupe(u8, "png"),
                };
            }
            return .{
                .status = 404,
                .content_type = try req_alloc.dupe(u8, "text/plain"),
                .body = try req_alloc.dupe(u8, "missing"),
            };
        }
    };

    var artifacts_buf: [256]u8 = undefined;
    var manifests_buf: [256]u8 = undefined;
    var wal_buf: [256]u8 = undefined;
    var progress_buf: [256]u8 = undefined;
    var catalog_buf: [256]u8 = undefined;
    const artifacts_root = tmpPath(&artifacts_buf, "bootstrap-semantic-artifacts");
    const manifests_root = tmpPath(&manifests_buf, "bootstrap-semantic-manifests");
    const wal_root = tmpPath(&wal_buf, "bootstrap-semantic-wal");
    const progress_root = tmpPath(&progress_buf, "bootstrap-semantic-progress");
    const catalog_root = tmpPath(&catalog_buf, "bootstrap-semantic-catalog");
    defer cleanupTmp(artifacts_root);
    defer cleanupTmp(manifests_root);
    defer cleanupTmp(wal_root);
    defer cleanupTmp(progress_root);
    defer cleanupTmp(catalog_root);

    var embed_listener = std_http_listener.StdHttpListener.init(alloc, .{}, FakeEmbeddingProvider.executor());
    defer embed_listener.deinit();
    try embed_listener.start();
    const embed_base_uri = try embed_listener.baseUri(alloc);
    defer alloc.free(embed_base_uri);

    var remote_listener = std_http_listener.StdHttpListener.init(alloc, .{}, FakeRemoteAssets.executor());
    defer remote_listener.deinit();
    try remote_listener.start();
    const remote_base_uri = try remote_listener.baseUri(alloc);
    defer alloc.free(remote_base_uri);

    const artifacts_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(artifacts_root)});
    defer alloc.free(artifacts_uri);
    const manifests_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(manifests_root)});
    defer alloc.free(manifests_uri);
    const wal_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(wal_root)});
    defer alloc.free(wal_uri);
    const progress_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(progress_root)});
    defer alloc.free(progress_uri);
    const catalog_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{std.mem.span(catalog_root)});
    defer alloc.free(catalog_uri);
    const indexes_json = try std.fmt.allocPrint(alloc,
        \\{{"serverless_chunk":{{"type":"embeddings","field":"text","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}},"serverless_sparse":{{"type":"embeddings","field":"text","sparse":true}}}}
    , .{embed_base_uri});
    defer alloc.free(indexes_json);

    var stack: OwnedStack = undefined;
    try stack.init(alloc, .{
        .artifacts_uri = artifacts_uri,
        .manifests_uri = manifests_uri,
        .wal_uri = wal_uri,
        .progress_uri = progress_uri,
        .catalog_uri = catalog_uri,
        .embedding_indexes_json = indexes_json,
        .chunk_embedding_index_name = "serverless_chunk",
        .chunk_embedding_dimensions = 3,
        .query_cache_dir = null,
        .tick_interval_ms = 1,
        .role = .combined,
    }, std.testing.io);
    defer stack.deinit();

    try std.testing.expect(try stack.catalog.ensureTableWithDefinition(
        "docs",
        100,
        .{
            .default_query_view = .published,
            .chunk_preview_enabled = true,
            .chunk_embeddings_enabled = true,
        },
        "",
        "",
        indexes_json,
    ));

    const alpha_url = try std.fmt.allocPrint(alloc, "{s}/alpha.txt", .{remote_base_uri});
    defer alloc.free(alpha_url);
    const beta_url = try std.fmt.allocPrint(alloc, "{s}/beta.txt", .{remote_base_uri});
    defer alloc.free(beta_url);
    const mutations = [_]api_mod.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = try std.fmt.allocPrint(alloc, "{{\"text\":\"alpha bravo\",\"transcript\":{f},\"sparse_embedding\":{{\"1\":1.0,\"2\":0.5}},\"graph_edges\":[{{\"target\":\"doc-b\",\"edge_type\":\"cites\",\"weight\":1.0}}]}}", .{std.json.fmt(alpha_url, .{})}) },
        .{ .kind = .upsert, .doc_id = "doc-b", .body = try std.fmt.allocPrint(alloc, "{{\"text\":\"beta charlie\",\"transcript\":{f},\"sparse_embedding\":{{\"9\":1.0}},\"graph_edges\":[{{\"target\":\"doc-a\",\"edge_type\":\"related\",\"weight\":1.0}}]}}", .{std.json.fmt(beta_url, .{})}) },
    };
    defer {
        alloc.free(mutations[0].body.?);
        alloc.free(mutations[1].body.?);
    }
    var ingest = try stack.api.ingestTableBatch(.{
        .table_name = "docs",
        .timestamp_ns = 123,
        .mutations = &mutations,
    });
    defer ingest.deinit(alloc);

    var build = try stack.catalog.buildTable("docs");
    defer build.deinit(alloc);
    try std.testing.expect(build.published);

    var rounds: usize = 0;
    while (rounds < 8) : (rounds += 1) _ = try stack.runtime.runOnce();

    var status = try stack.catalog.buildStatus("docs");
    defer status.deinit(alloc);
    try std.testing.expect(status.chunk_preview_complete);
    try std.testing.expect(status.chunk_embeddings_complete);

    const query_url = try std.fmt.allocPrint(alloc, "{s}/alpha.txt", .{remote_base_uri});
    defer alloc.free(query_url);
    const search_body = try std.fmt.allocPrint(alloc,
        \\{{"semantic_search":{f},"embedding_template":"{{{{remoteText url=this}}}}","indexes":["serverless_chunk"],"limit":5}}
    , .{std.json.fmt(query_url, .{})});
    defer alloc.free(search_body);

    var resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = search_body,
    });
    defer resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"table_name\":\"docs\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"doc_id\":\"doc-a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"mode\":\"vector\"") != null);

    var direct_resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"embeddings\":{\"serverless_chunk\":[1,0,0]},\"limit\":5}",
    });
    defer direct_resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), direct_resp.status);
    try std.testing.expect(std.mem.indexOf(u8, direct_resp.body, "\"doc_id\":\"doc-a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, direct_resp.body, "\"mode\":\"vector\"") != null);

    var sparse_resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"embeddings\":{\"serverless_sparse\":{\"indices\":[1,2],\"values\":[1.0,0.5]}},\"limit\":5}",
    });
    defer sparse_resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), sparse_resp.status);
    try std.testing.expect(std.mem.indexOf(u8, sparse_resp.body, "\"doc_id\":\"doc-a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, sparse_resp.body, "\"mode\":\"sparse\"") != null);

    var dense_graph_resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body = "{\"embeddings\":{\"serverless_chunk\":[1,0,0]},\"graph_queries\":{\"neighbors_from_dense\":{\"index\":\"graph_idx\",\"traverse\":{\"start\":{\"result_ref\":\"$query_results\",\"limit\":1},\"edge_types\":[\"cites\"],\"max_depth\":1}}},\"limit\":5}",
    });
    defer dense_graph_resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), dense_graph_resp.status);
    try std.testing.expect(std.mem.indexOf(u8, dense_graph_resp.body, "\"neighbors_from_dense\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dense_graph_resp.body, "\"key\":\"doc-b\"") != null);

    var sparse_graph_resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query",
        .body = "{\"embeddings\":{\"serverless_sparse\":{\"indices\":[1,2],\"values\":[1.0,0.5]}},\"graph_queries\":{\"neighbors_from_sparse\":{\"index\":\"graph_idx\",\"traverse\":{\"start\":{\"result_ref\":\"$query_results\",\"limit\":1},\"edge_types\":[\"cites\"],\"max_depth\":1}}},\"limit\":5}",
    });
    defer sparse_graph_resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), sparse_graph_resp.status);
    try std.testing.expect(std.mem.indexOf(u8, sparse_graph_resp.body, "\"neighbors_from_sparse\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, sparse_graph_resp.body, "\"key\":\"doc-b\"") != null);

    var hybrid_resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = "{\"full_text_search\":{\"match\":{\"field\":\"body\",\"text\":\"alpha\"}},\"embeddings\":{\"serverless_chunk\":[1,0,0]},\"limit\":5}",
    });
    defer hybrid_resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), hybrid_resp.status);
    try std.testing.expect(std.mem.indexOf(u8, hybrid_resp.body, "\"doc_id\":\"doc-a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, hybrid_resp.body, "\"mode\":\"hybrid\"") != null);

    const bad_query_url = try std.fmt.allocPrint(alloc, "{s}/kitten.png", .{remote_base_uri});
    defer alloc.free(bad_query_url);
    const bad_search_body = try std.fmt.allocPrint(alloc,
        \\{{"semantic_search":{f},"embedding_template":"{{{{remoteText url=this}}}}","indexes":["serverless_chunk"],"limit":5}}
    , .{std.json.fmt(bad_query_url, .{})});
    defer alloc.free(bad_search_body);

    var bad_resp = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/query/search",
        .body = bad_search_body,
    });
    defer bad_resp.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), bad_resp.status);
}

test "runtime bootstrap validation rejects unsupported uri scheme" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.UnsupportedRemoteUri, validateConfig(alloc, .{
        .artifacts_uri = "r2://bucket/artifacts",
        .manifests_uri = "file:///tmp/antfly-manifests",
        .wal_uri = "file:///tmp/antfly-wal",
        .progress_uri = "file:///tmp/antfly-progress",
        .catalog_uri = "file:///tmp/antfly-catalog",
    }));
}

test "runtime bootstrap validation rejects invalid remote uri" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidRemoteUri, validateConfig(alloc, .{
        .artifacts_uri = "s3://",
        .manifests_uri = "file:///tmp/antfly-manifests",
        .wal_uri = "file:///tmp/antfly-wal",
        .progress_uri = "file:///tmp/antfly-progress",
        .catalog_uri = "file:///tmp/antfly-catalog",
    }));
}

test "runtime bootstrap validation rejects zero tick interval" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidTickInterval, validateConfig(alloc, .{
        .artifacts_uri = "file:///tmp/antfly-artifacts",
        .manifests_uri = "file:///tmp/antfly-manifests",
        .wal_uri = "file:///tmp/antfly-wal",
        .progress_uri = "file:///tmp/antfly-progress",
        .catalog_uri = "file:///tmp/antfly-catalog",
        .tick_interval_ms = 0,
    }));
}

test "serverless managed runtime inherits query cache protection before opening files" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(dir);
    const root = try std.fs.path.join(a, &.{ dir, "cache" });
    defer a.free(root);
    var cfg: BootstrapConfig = .{
        .artifacts_uri = "",
        .manifests_uri = "",
        .wal_uri = "",
        .progress_uri = "",
        .catalog_uri = "",
        .query_cache_dir = root,
    };
    for ([_][]const u8{
        \\{"lake_cache":{"keyring_path":"/keys/cache"}}
        ,
        \\{"storage":{"engine":"local","local":{"primary_keyring_dir":"/keys/data"}}}
        ,
    }) |json| {
        var node = try common_config.Config.parseFromSlice(a, json);
        defer node.deinit();
        cfg.node_config = &node;
        var disabled = try cfg.openQueryCache(a);
        defer if (disabled) |*cache| cache.deinit();
        try std.testing.expect(disabled == null);
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(std.testing.io, "cache", .{}));
    }
    // Unprotected servers retain the explicitly configured disk tier.
    cfg.node_config = null;
    var enabled = (try cfg.openQueryCache(a)) orelse return error.MissingQueryCache;
    defer enabled.deinit();
    try std.testing.expectEqualStrings(root, enabled.root_dir);
}

test "runtime bootstrap requires bounded query cache budgets" {
    const alloc = std.testing.allocator;
    const base = BootstrapConfig{
        .artifacts_uri = "file:///tmp/antfly-artifacts",
        .manifests_uri = "file:///tmp/antfly-manifests",
        .wal_uri = "file:///tmp/antfly-wal",
        .progress_uri = "file:///tmp/antfly-progress",
        .catalog_uri = "file:///tmp/antfly-catalog",
        .query_cache_dir = "/tmp/antfly-query-cache",
        .query_cache_max_bytes = 1024,
        .query_cache_payload_max_bytes = 128,
    };
    try validateConfig(alloc, base);

    var invalid = base;
    invalid.query_cache_max_bytes = 0;
    try std.testing.expectError(error.InvalidQueryCacheBudget, validateConfig(alloc, invalid));
    invalid = base;
    invalid.query_cache_payload_max_bytes = 0;
    try std.testing.expectError(error.InvalidQueryCachePayloadBudget, validateConfig(alloc, invalid));
    invalid = base;
    invalid.query_cache_payload_max_bytes = 2048;
    try std.testing.expectError(error.QueryCachePayloadExceedsBudget, validateConfig(alloc, invalid));
}

test "runtime bootstrap requires bounded graph metric parallelism" {
    const alloc = std.testing.allocator;
    const base = BootstrapConfig{
        .artifacts_uri = "file:///tmp/antfly-artifacts",
        .manifests_uri = "file:///tmp/antfly-manifests",
        .wal_uri = "file:///tmp/antfly-wal",
        .progress_uri = "file:///tmp/antfly-progress",
        .catalog_uri = "file:///tmp/antfly-catalog",
    };
    try validateConfig(alloc, base);
    var invalid = base;
    invalid.graph_metric_max_parallelism = 0;
    try std.testing.expectError(error.InvalidGraphMetricBuildOptions, validateConfig(alloc, invalid));
    invalid.graph_metric_max_parallelism = 17;
    try std.testing.expectError(error.InvalidGraphMetricBuildOptions, validateConfig(alloc, invalid));
}

test "runtime bootstrap bucket provisioning fails closed" {
    const alloc = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    const client = memory.client();

    try std.testing.expectError(error.BucketNotFound, ensureConfiguredBucket(client, "production", false));
    try ensureConfiguredBucket(client, "development", true);
    var check_client = client;
    try std.testing.expect(try check_client.bucketExists("development"));
    try std.testing.expect(!(try check_client.bucketExists("production")));
}

test "runtime status describes configured backends" {
    const alloc = std.testing.allocator;
    var status = try runtimeStatusAlloc(alloc, .{
        .artifacts_uri = "file:///tmp/antfly-artifacts",
        .manifests_uri = "s3://bucket/manifests/dev",
        .wal_uri = "gs://bucket/wal/dev",
        .progress_uri = "file:///tmp/antfly-progress",
        .catalog_uri = "s3://bucket/catalog/dev",
        .tick_interval_ms = 25,
    });
    defer status.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 5), status.targets.len);
    try std.testing.expectEqual(api_mod.RuntimeStorageBackend.file, status.targets[0].backend);
    try std.testing.expectEqualStrings("/tmp/antfly-artifacts", status.targets[0].path.?);
    try std.testing.expectEqual(api_mod.RuntimeStorageBackend.s3, status.targets[1].backend);
    try std.testing.expectEqualStrings("bucket", status.targets[1].bucket.?);
    try std.testing.expectEqualStrings("manifests/dev", status.targets[1].prefix.?);
    try std.testing.expectEqual(api_mod.RuntimeStorageBackend.gs, status.targets[2].backend);
    try std.testing.expectEqualStrings("wal/dev", status.targets[2].prefix.?);
    try std.testing.expect(status.published_search_sources.findVector() == null);
    try std.testing.expectEqualStrings(search_sources.default_sparse_embedding_index_name, status.published_search_sources.findSparse().?.index_name);
    try std.testing.expectEqual(search_sources.SparseDocumentSource.sparse_embedding, status.published_search_sources.findSparse().?.document_source);
}

var test_nonce: std.atomic.Value(u64) = .init(0);

fn nowNs() u64 {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const now = std.Io.Timestamp.now(io_impl.io(), .awake);
    return @intCast(now.toNanoseconds());
}

fn tmpPath(buf: []u8, label: []const u8) [*:0]const u8 {
    const nonce = test_nonce.fetchAdd(1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "/tmp/antfly-serverless-{s}-{d}-{d}\x00", .{ label, nowNs(), nonce }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn cleanupTmp(path: [*:0]const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "serverless multiprovider managed empty HTTP namespace remains writable" {
    const a = std.testing.allocator;
    var path_buf: [512]u8 = undefined;
    const path = tmpPath(&path_buf, "managed-empty-http");
    defer cleanupTmp(path);
    const artifacts = try std.fmt.allocPrint(a, "file://{s}/artifacts", .{std.mem.span(path)});
    defer a.free(artifacts);
    const manifests = try std.fmt.allocPrint(a, "file://{s}/manifests", .{std.mem.span(path)});
    defer a.free(manifests);
    const wal = try std.fmt.allocPrint(a, "file://{s}/wal", .{std.mem.span(path)});
    defer a.free(wal);
    const progress = try std.fmt.allocPrint(a, "file://{s}/progress", .{std.mem.span(path)});
    defer a.free(progress);
    const catalog = try std.fmt.allocPrint(a, "file://{s}/catalog", .{std.mem.span(path)});
    defer a.free(catalog);
    const cache = try std.fmt.allocPrint(a, "{s}/cache", .{std.mem.span(path)});
    defer a.free(cache);
    var stack: OwnedStack = undefined;
    try stack.init(a, .{
        .artifacts_uri = artifacts,
        .manifests_uri = manifests,
        .wal_uri = wal,
        .progress_uri = progress,
        .catalog_uri = catalog,
        .indexed_wal = true,
        .wal_gc = true,
        .native_read_state = true,
        .wal_document_index = true,
        .query_cache_dir = cache,
        .query_cache_max_bytes = 64 * 1024 * 1024,
        .role = .api_only,
        .publish_enabled = true,
        .compaction_enabled = false,
        .prune_enabled = false,
        .enrichment_enabled = false,
    }, std.testing.io);
    defer stack.deinit();
    var ensured = try stack.handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs",
        .body = "{\"created_at_ns\":123,\"policy\":{\"default_query_view\":\"published\",\"keep_latest_versions\":4,\"max_pending_records\":4,\"compaction_trigger_version_count\":2,\"vector_distance_metric\":\"inner_product\"}}",
    });
    defer ensured.deinit(a);
    try std.testing.expectEqual(@as(u16, 201), ensured.status);
    // Surface the underlying status error rather than the HTTP adapter's 500.
    var status = try stack.catalog.buildStatus("docs");
    defer status.deinit(a);
    try std.testing.expectEqual(@as(u64, 0), status.latest_wal_lsn);
    var ingested = try stack.handler.handle(.{
        .method = .put,
        .path = "/internal/v1/namespaces/docs/ingest-batch",
        .body = "{\"timestamp_ns\":456,\"mutations\":[{\"kind\":\"upsert\",\"doc_id\":\"doc-a\",\"body\":\"alpha\"},{\"kind\":\"upsert\",\"doc_id\":\"doc-b\",\"body\":\"beta\"}]}",
    });
    defer ingested.deinit(a);
    try std.testing.expectEqual(@as(u16, 202), ingested.status);
    try std.testing.expectEqual(@as(u64, 2), try stack.wal.latestLsn("docs"));
}

test "serverless multiprovider bootstrap owns indexed WAL and bounded live read state through publication" {
    for ([_]bool{ false, true }) |use_blocks| {
        const a = std.testing.allocator;
        var memory = objectstore.MemoryClient.init(a);
        defer memory.deinit();
        var client = memory.client();
        try client.makeBucket("db");
        var stack: OwnedStack = undefined;
        try stack.init(a, .{
            .native_location = .{ .client = client, .bucket = "db", .prefix = "native" },
            .artifacts_uri = "file:///unused",
            .manifests_uri = "file:///unused",
            .wal_uri = "file:///unused",
            .progress_uri = "file:///unused",
            .catalog_uri = "file:///unused",
            .indexed_wal = true,
            .native_read_state = true,
            .resident_points = true,
            .wal_document_index = true,
            .wal_packed_pages = use_blocks,
            .wal_deferred_indexes = use_blocks,
            .point_read_blocks = use_blocks,
        }, std.testing.io);
        defer stack.deinit();
        try std.testing.expect(try stack.catalog.ensureTable("docs", 100));
        const ns = try stack.catalog.resolveTableNamespaceAlloc("docs");
        defer a.free(ns);
        const mutations = [_]api_mod.DocumentMutation{.{ .kind = .upsert, .doc_id = "doc-a", .body = "alpha" }};
        var ingested = try stack.api.ingestTableBatch(.{ .table_name = "docs", .timestamp_ns = 123, .mutations = &mutations });
        defer ingested.deinit(a);
        for (0..2) |_| {
            const session = try stack.openLiveSession(a, ns, .{ .io = std.testing.io, .view = .{ .point_id = "doc-a" } });
            defer session.deinit();
            const body = (try session.lookupAlloc("doc-a")).?;
            defer a.free(body);
            try std.testing.expectEqualStrings("alpha", body);
        }

        try std.testing.expect(stack.resident_points.bytes <= query_mod.ServingShard.max_bytes);
        try std.testing.expect(stack.read_states.hits > 0);
        try std.testing.expect(stack.read_states.bytes <= query_mod.ReadStateCache.max_bytes);
        var published = try stack.catalog.buildTable("docs");
        defer published.deinit(a);
        try std.testing.expect(published.published);
        const reopened = try stack.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 1), try reopened.countDocuments());
        for (0..2) |_| {
            const cached = (try reopened.lookupAlloc("doc-a")).?;
            defer a.free(cached);
            try std.testing.expectEqualStrings("alpha", cached);
        }
        try std.testing.expect(stack.resident_points.hits > 0);
        const changed = [_]api_mod.DocumentMutation{.{ .kind = .upsert, .doc_id = "doc-a", .body = "beta" }};
        var update = try stack.api.ingestTableBatch(.{ .table_name = "docs", .timestamp_ns = 124, .mutations = &changed });
        defer update.deinit(a);
        const fresh = try stack.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer fresh.deinit();
        const changed_body = (try fresh.lookupAlloc("doc-a")).?;
        defer a.free(changed_body);
        try std.testing.expectEqualStrings("beta", changed_body);
        const removed = [_]api_mod.DocumentMutation{.{ .kind = .delete, .doc_id = "doc-a" }};
        var deletion = try stack.api.ingestTableBatch(.{ .table_name = "docs", .timestamp_ns = 125, .mutations = &removed });
        defer deletion.deinit(a);
        const absent = try stack.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer absent.deinit();
        try std.testing.expect((try absent.lookupAlloc("doc-a")) == null);
    }
}

test "serverless multiprovider public batches use bounded fresh transforms without charging replacement writes" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var stack: OwnedStack = undefined;
    try stack.init(a, .{
        .native_location = .{ .client = client, .bucket = "db", .prefix = "native-batches" },
        .artifacts_uri = "file:///unused",
        .manifests_uri = "file:///unused",
        .wal_uri = "file:///unused",
        .progress_uri = "file:///unused",
        .catalog_uri = "file:///unused",
        .indexed_wal = true,
        .native_read_state = true,
    }, std.testing.io);
    defer stack.deinit();
    try std.testing.expect(try stack.catalog.ensureTable("docs", 100));
    const ns = try stack.catalog.resolveTableNamespaceAlloc("docs");
    defer a.free(ns);
    // Replacements require no current body, even when no tail read is admitted.
    stack.handler.live_read_options.?.view.max_records = 0;
    var written = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/batch",
        .body =
        \\{"inserts":{"a":{"v":1},"b":{"v":2}}}
        ,
    });
    defer written.deinit(a);
    try std.testing.expectEqual(@as(u16, 201), written.status);
    const before = try stack.wal.latestLsn(ns);
    try std.testing.expectEqual(@as(u64, 2), before);
    const transform =
        \\{"transforms":[{"key":"a","operations":[{"op":"$set","path":"v","value":3}]}]}
    ;
    var rejected = try stack.handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body = transform });
    defer rejected.deinit(a);
    try std.testing.expectEqual(@as(u16, 429), rejected.status);
    try std.testing.expectEqual(before, try stack.wal.latestLsn(ns));
    // Restoring the budget admits a complete fresh cut, including unpublished
    // writes. A failed bounded read must never use the legacy materializer.
    stack.handler.live_read_options.?.view.max_records = 4096;
    var accepted = try stack.handler.handle(.{ .method = .post, .path = "/tables/docs/batch", .body = transform });
    defer accepted.deinit(a);
    try std.testing.expectEqual(@as(u16, 201), accepted.status);
    try std.testing.expect(stack.read_states.bytes > 0);
    const live = try stack.openLiveSession(a, ns, .{});
    defer live.deinit();
    const body = (try live.lookupAlloc("a")).?;
    defer a.free(body);
    try std.testing.expectEqualStrings("{\"v\":3}", body);
    try std.testing.expectEqual(@as(u64, 2), try live.countDocuments());
    var published = try stack.catalog.buildTable("docs");
    defer published.deinit(a);
    try std.testing.expect(published.published);
    var after_publication = try stack.handler.handle(.{
        .method = .post,
        .path = "/tables/docs/batch",
        .body =
        \\{"transforms":[{"key":"a","operations":[{"op":"$set","path":"v","value":5}]},{"key":"b","operations":[{"op":"$set","path":"v","value":6}]}]}
        ,
    });
    defer after_publication.deinit(a);
    try std.testing.expectEqual(@as(u16, 201), after_publication.status);
    const fresh = try stack.openLiveSession(a, ns, .{});
    defer fresh.deinit();
    const fresh_body = (try fresh.lookupAlloc("b")).?;
    defer a.free(fresh_body);
    try std.testing.expectEqualStrings("{\"v\":6}", fresh_body);
    // The earlier session retains its original accepted cut throughout the
    // publication and subsequent batch instead of silently refreshing it.
    const old_body = (try live.lookupAlloc("b")).?;
    defer a.free(old_body);
    try std.testing.expectEqualStrings("{\"v\":2}", old_body);
}

test "serverless multiprovider native runtime rotates managed collection slots without tick aliasing" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    const cfg: BootstrapConfig = .{
        .native_location = .{ .client = client, .bucket = "db", .prefix = "managed-runtime" },
        .artifacts_uri = "file:///unused",
        .manifests_uri = "file:///unused",
        .wal_uri = "file:///unused",
        .progress_uri = "file:///unused",
        .catalog_uri = "file:///unused",
        .indexed_wal = true,
        .wal_gc = true,
        .native_read_state = true,
        .wal_document_index = true,
        .publish_enabled = false,
        .compaction_enabled = false,
        .prune_enabled = false,
        .enrichment_enabled = false,
    };
    {
        var stack: OwnedStack = undefined;
        try stack.init(a, cfg, std.testing.io);
        defer stack.deinit();
        var now: u64 = std.time.ns_per_s;
        const Clock = struct {
            fn read(raw: ?*const anyopaque) u64 {
                return @as(*const u64, @ptrCast(@alignCast(raw.?))).*;
            }
        };
        stack.wal_impl.indexed.?.read_clock = .{ .ptr = &now, .now_fn = Clock.read };
        const tables = [_][]const u8{ "a", "b", "c", "d" };
        for (tables) |table| {
            try std.testing.expect(try stack.catalog.ensureTable(table, 100));
            var result = try stack.api.ingestTableBatch(.{ .table_name = table, .timestamp_ns = 1, .mutations = &.{.{ .kind = .upsert, .doc_id = "row", .body = "alpha" }} });
            defer result.deinit(a);
        }
        // 250 ms collection slots against 25 ms ticks must not repeatedly
        // select only tenants 0 and 2. Advance the cursor on offered slots.
        for (0..40) |_| {
            now += 25 * std.time.ns_per_ms;
            _ = try stack.runtime.runOnce();
        }
        for (tables) |table| {
            const ns = try stack.catalog.resolveTableNamespaceAlloc(table);
            defer a.free(ns);
            try std.testing.expect(try stack.wal_impl.indexed.?.collectionStatus(ns, null) != null);
        }
        const stats = stack.runtime.metricsSnapshot();
        try std.testing.expect(stats.wal_collection_steps >= 4);
        try std.testing.expect(stats.wal_collection_marked_pages >= 4);
    }
    {
        var disabled = cfg;
        disabled.wal_gc = false;
        var reopened: OwnedStack = undefined;
        try reopened.init(a, disabled, std.testing.io);
        defer reopened.deinit();
        try std.testing.expect(reopened.wal_collector == null);
        try std.testing.expect(reopened.wal_impl.indexed.?.managed_reads);
        const ns = try reopened.catalog.resolveTableNamespaceAlloc("a");
        defer a.free(ns);
        const live = try reopened.openLiveSession(a, ns, .{});
        defer live.deinit();
        const body = (try live.lookupAlloc("row")).?;
        defer a.free(body);
        try std.testing.expectEqualStrings("alpha", body);
    }
}

test "serverless multiprovider live runtime persists indexed receipts and fresh reads across reopen" {
    const enabled = std.c.getenv("ANTFLY_PROVIDER_LIVE") orelse return error.SkipZigTest;
    if (!std.mem.eql(u8, std.mem.span(enabled), "1")) return error.SkipZigTest;
    const uri = std.mem.span(std.c.getenv("ANTFLY_QUALIFY_STORAGE_URI") orelse return error.MissingQualificationStorageUri);
    const a = std.testing.allocator;
    const artifacts = try std.fmt.allocPrint(a, "{s}/artifacts", .{uri});
    defer a.free(artifacts);
    const manifests = try std.fmt.allocPrint(a, "{s}/manifests", .{uri});
    defer a.free(manifests);
    const wal = try std.fmt.allocPrint(a, "{s}/wal", .{uri});
    defer a.free(wal);
    const progress = try std.fmt.allocPrint(a, "{s}/progress", .{uri});
    defer a.free(progress);
    const catalog = try std.fmt.allocPrint(a, "{s}/catalog", .{uri});
    defer a.free(catalog);
    const cfg: BootstrapConfig = .{ .artifacts_uri = artifacts, .manifests_uri = manifests, .wal_uri = wal, .progress_uri = progress, .catalog_uri = catalog, .indexed_wal = true, .native_read_state = true, .wal_document_index = true };
    const mutations = [_]api_mod.DocumentMutation{ .{ .kind = .upsert, .doc_id = "doc-a", .body = "alpha" }, .{ .kind = .upsert, .doc_id = "doc-b", .body = "beta" } };
    var first_end: u64 = 0;
    {
        var stack: OwnedStack = undefined;
        try stack.init(a, cfg, std.testing.io);
        defer stack.deinit();
        try std.testing.expect(try stack.catalog.ensureTable("docs", 100));
        var ingested = try stack.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "qualification-seed", .timestamp_ns = 123, .mutations = &mutations });
        defer ingested.deinit(a);
        first_end = ingested.end_lsn;
        {
            const indexed = stack.wal_impl.indexed.?;
            const backing = indexed.client;
            var faults = objectstore.ScriptedFaultClient.init(a, backing);
            defer faults.deinit();
            indexed.client = faults.client();
            defer indexed.client = backing;
            var marker: u8 = 0;
            faults.put_filter = .{ .ptr = &marker, .matches = struct {
                fn matches(_: *anyopaque, _: []const u8, key: []const u8, _: []const u8) bool {
                    return std.mem.endsWith(u8, key, "/HEAD");
                }
            }.matches };
            faults.commitNextPutThenFail(error.InjectedQualificationAckLoss);
            const update = [_]api_mod.DocumentMutation{.{ .kind = .upsert, .doc_id = "doc-b", .body = "beta-updated" }};
            try std.testing.expectError(error.InjectedQualificationAckLoss, stack.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "qualification-update", .timestamp_ns = 124, .mutations = &update }));
            var recovered = try stack.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "qualification-update", .timestamp_ns = 124, .mutations = &update });
            defer recovered.deinit(a);
            try std.testing.expectEqual(first_end + 1, recovered.end_lsn);
        }

        const ns = try stack.catalog.resolveTableNamespaceAlloc("docs");
        defer a.free(ns);
        const live = try stack.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer live.deinit();
        const body = (try live.lookupAlloc("doc-a")).?;
        defer a.free(body);
        try std.testing.expectEqualStrings("alpha", body);
        var published = try stack.catalog.buildTable("docs");
        defer published.deinit(a);
        try std.testing.expect(published.published);
    }
    {
        var reopened: OwnedStack = undefined;
        try reopened.init(a, cfg, std.testing.io);
        defer reopened.deinit();
        var replay = try reopened.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "qualification-seed", .timestamp_ns = 123, .mutations = &mutations });
        defer replay.deinit(a);
        try std.testing.expectEqual(first_end, replay.end_lsn);
        const ns = try reopened.catalog.resolveTableNamespaceAlloc("docs");
        defer a.free(ns);
        const live = try reopened.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer live.deinit();
        try std.testing.expectEqual(@as(u64, 2), try live.countDocuments());
        const body = (try live.lookupAlloc("doc-b")).?;
        defer a.free(body);
        try std.testing.expectEqualStrings("beta-updated", body);
    }
    {
        // Exercise the ordinary provider-backed pruner as well as serving.
        // Release every read session before retiring the previous generation.
        var maintained: OwnedStack = undefined;
        try maintained.init(a, cfg, std.testing.io);
        defer maintained.deinit();
        const update = [_]api_mod.DocumentMutation{.{ .kind = .upsert, .doc_id = "doc-a", .body = "alpha-maintained" }};
        var ingested = try maintained.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "qualification-maintenance", .timestamp_ns = 125, .mutations = &update });
        defer ingested.deinit(a);
        var published = try maintained.catalog.buildTable("docs");
        defer published.deinit(a);
        try std.testing.expect(published.published);
        const ns = try maintained.catalog.resolveTableNamespaceAlloc("docs");
        defer a.free(ns);
        var pruned = try maintained.runtime.pruner.pruneNamespace(ns, 1);
        defer pruned.deinit(a);
        try std.testing.expect(!pruned.gc_watermark_conflict and !pruned.work_lease_conflict);
        var replay = try maintained.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "qualification-seed", .timestamp_ns = 123, .mutations = &mutations });
        defer replay.deinit(a);
        try std.testing.expectEqual(first_end, replay.end_lsn);
        const live = try maintained.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer live.deinit();
        try std.testing.expectEqual(@as(u64, 2), try live.countDocuments());
        const body = (try live.lookupAlloc("doc-a")).?;
        defer a.free(body);
        try std.testing.expectEqualStrings("alpha-maintained", body);
    }
    {
        var native_http: OwnedStack = undefined;
        try native_http.init(a, cfg, std.testing.io);
        defer native_http.deinit();
        try std.testing.expect(try native_http.catalog.ensureTable("batches", 200));
        var inserted = try native_http.handler.handle(.{
            .method = .post,
            .path = "/tables/batches/batch",
            .body =
            \\{"inserts":{"row":{"v":1}}}
            ,
        });
        defer inserted.deinit(a);
        try std.testing.expectEqual(@as(u16, 201), inserted.status);
        var published = try native_http.catalog.buildTable("batches");
        defer published.deinit(a);
        try std.testing.expect(published.published);
        var transformed = try native_http.handler.handle(.{
            .method = .post,
            .path = "/tables/batches/batch",
            .body =
            \\{"transforms":[{"key":"row","operations":[{"op":"$set","path":"v","value":2}]}]}
            ,
        });
        defer transformed.deinit(a);
        try std.testing.expectEqual(@as(u16, 201), transformed.status);
    }
    {
        var reopened: OwnedStack = undefined;
        try reopened.init(a, cfg, std.testing.io);
        defer reopened.deinit();
        const ns = try reopened.catalog.resolveTableNamespaceAlloc("batches");
        defer a.free(ns);
        const live = try reopened.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer live.deinit();
        const body = (try live.lookupAlloc("row")).?;
        defer a.free(body);
        try std.testing.expectEqualStrings("{\"v\":2}", body);
        try std.testing.expectEqual(@as(u64, 1), try live.countDocuments());
    }
}

test "serverless multiprovider live managed collection preserves published bodies and original receipts across reopen" {
    const enabled = std.c.getenv("ANTFLY_PROVIDER_GC_LIVE") orelse return error.SkipZigTest;
    if (!std.mem.eql(u8, std.mem.span(enabled), "1")) return error.SkipZigTest;
    const uri = std.mem.span(std.c.getenv("ANTFLY_QUALIFY_STORAGE_URI") orelse return error.MissingQualificationStorageUri);
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const cfg: BootstrapConfig = .{
        .artifacts_uri = try std.fmt.allocPrint(scratch, "{s}/managed/artifacts", .{uri}),
        .manifests_uri = try std.fmt.allocPrint(scratch, "{s}/managed/manifests", .{uri}),
        .wal_uri = try std.fmt.allocPrint(scratch, "{s}/managed/wal", .{uri}),
        .progress_uri = try std.fmt.allocPrint(scratch, "{s}/managed/progress", .{uri}),
        .catalog_uri = try std.fmt.allocPrint(scratch, "{s}/managed/catalog", .{uri}),
        .indexed_wal = true,
        .wal_gc = true,
        .native_read_state = true,
        .wal_document_index = true,
        .publish_enabled = false,
        .compaction_enabled = false,
        .prune_enabled = false,
        .enrichment_enabled = false,
    };
    const mutations = try scratch.alloc(api_mod.DocumentMutation, 512);
    const padding: [1000]u8 = @splat('x');
    for (mutations, 0..) |*mutation, i| mutation.* = .{
        .kind = .upsert,
        .doc_id = try std.fmt.allocPrint(scratch, "doc-{d:0>4}", .{i}),
        .body = try std.fmt.allocPrint(scratch, "{{\"value\":{d},\"padding\":\"{s}\"}}", .{ i, &padding }),
    };
    {
        var stack: OwnedStack = undefined;
        try stack.init(a, cfg, std.testing.io);
        defer stack.deinit();
        try std.testing.expect(try stack.catalog.ensureTable("docs", 100));
        var seed = try stack.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "gc-seed", .timestamp_ns = 1, .mutations = mutations });
        defer seed.deinit(a);
        try std.testing.expectEqual(@as(u64, 512), seed.end_lsn);
        var published = try stack.catalog.buildTable("docs");
        defer published.deinit(a);
        try std.testing.expect(published.published);
        // Native pruning retires an older published generation. With only
        // the initial generation there is no retired cut to truncate yet.
        var advance = try stack.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "gc-published", .timestamp_ns = 2, .mutations = mutations[511..] });
        defer advance.deinit(a);
        try std.testing.expectEqual(@as(u64, 513), advance.end_lsn);
        var second = try stack.catalog.buildTable("docs");
        defer second.deinit(a);
        try std.testing.expect(second.published);
        const ns = try stack.catalog.resolveTableNamespaceAlloc("docs");
        defer a.free(ns);
        var pruned = try stack.runtime.pruner.pruneNamespace(ns, 1);
        defer pruned.deinit(a);
        try std.testing.expect(!pruned.gc_watermark_conflict and !pruned.work_lease_conflict);
        try std.testing.expect(pruned.wal_records_removed > 0);
        const indexed = stack.wal_impl.indexed.?;
        const started = indexed.read_clock.read();
        var newer = false;
        var finished = false;
        var deleted: usize = 0;
        var marked: usize = 0;
        for (0..1200) |_| {
            if (indexed.read_clock.read() - started > 300 * std.time.ns_per_s) return error.CollectionQualificationTimedOut;
            const result = try stack.wal_collector.?.step(ns, null);
            deleted += result.deleted_objects;
            marked += result.marked_pages;
            if (!newer and try indexed.collectionStatus(ns, null) != null) {
                var update = try stack.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "gc-newer", .timestamp_ns = 3, .mutations = &.{.{ .kind = .upsert, .doc_id = mutations[0].doc_id, .body = "{\"value\":-1}" }} });
                defer update.deinit(a);
                try std.testing.expectEqual(@as(u64, 514), update.end_lsn);
                newer = true;
            }
            if (result.phase == .finished) {
                finished = true;
                break;
            }
            try std.testing.io.sleep(.fromMilliseconds(250), .awake);
        }
        std.debug.print("managed collection: newer={} finished={} marked={d} deleted={d} elapsed_ms={d}\n", .{ newer, finished, marked, deleted, (indexed.read_clock.read() - started) / std.time.ns_per_ms });
        try std.testing.expect(newer);
        try std.testing.expect(finished);
        try std.testing.expect(deleted > 0);
        try std.testing.expect(marked > 0);
        try std.testing.expect(indexed.read_clock.read() - started >= @import("../wal/collector.zig").Collector.grace_ns);
        try std.testing.expect(try indexed.collectionStatus(ns, null) == null);
        // A completed job's private native metadata is reclaimed in bounded
        // later slots, without starting another collection before idle backoff.
        var idle = false;
        for (0..1200) |_| {
            const result = try stack.wal_collector.?.step(ns, null);
            if (result.phase == .idle) {
                idle = true;
                break;
            }
            try std.testing.io.sleep(.fromMilliseconds(250), .awake);
        }
        try std.testing.expect(idle);
        std.debug.print("managed collection: marked={d} deleted={d} elapsed_ms={d}\n", .{ marked, deleted, (indexed.read_clock.read() - started) / std.time.ns_per_ms });
    }
    {
        var disabled = cfg;
        disabled.wal_gc = false;
        var reopened: OwnedStack = undefined;
        try reopened.init(a, disabled, std.testing.io);
        defer reopened.deinit();
        try std.testing.expect(reopened.wal_collector == null and reopened.wal_impl.indexed.?.managed_reads);
        var replay = try reopened.api.ingestTableBatch(.{ .table_name = "docs", .operation_id = "gc-seed", .timestamp_ns = 1, .mutations = mutations });
        defer replay.deinit(a);
        try std.testing.expectEqual(@as(u64, 512), replay.end_lsn);
        const ns = try reopened.catalog.resolveTableNamespaceAlloc("docs");
        defer a.free(ns);
        const live = try reopened.openLiveSession(a, ns, .{ .io = std.testing.io });
        defer live.deinit();
        try std.testing.expectEqual(@as(u64, 512), try live.countDocuments());
        // Bound each verification session too. Qualification must not depend
        // on extending a root lifetime for a long sequence of provider GETs.
        for (0..16) |batch| {
            const verification = try reopened.openLiveSession(a, ns, .{ .io = std.testing.io });
            defer verification.deinit();
            for (mutations[batch * 32 ..][0..32], batch * 32..) |mutation, i| {
                const body = (try verification.lookupAlloc(mutation.doc_id)).?;
                defer a.free(body);
                try std.testing.expectEqualStrings(if (i == 0) "{\"value\":-1}" else mutation.body.?, body);
            }
        }
    }
}

test "serverless multiprovider resident point working sets require indexed admission" {
    try std.testing.expectError(error.IndexedWalRequired, validateConfig(std.testing.allocator, .{
        .artifacts_uri = "file:///unused",
        .manifests_uri = "file:///unused",
        .wal_uri = "file:///unused",
        .progress_uri = "file:///unused",
        .catalog_uri = "file:///unused",
        .resident_points = true,
    }));
}
