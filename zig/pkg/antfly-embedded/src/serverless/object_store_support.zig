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
const object_storage = @import("../storage/object_storage.zig");
const aws = @import("antfly_credentials").aws;
const google_auth = @import("antfly_google").auth;
const remote_uri = @import("remote_uri.zig");

const Allocator = std.mem.Allocator;
pub const Transport = struct {
    artifact_kms_mount: ?*@import("../common/secret_keyring.zig").KmsMount = null,
    io: ?std.Io = null,
    requests: ?*@import("httpx").RequestLimit = null,
    query_requests: ?*@import("httpx").RequestLimit = null,
    speculative: bool = false,
    wait_for_speculative_io: bool = false,
};
const AwsCredentialContext = @import("aws_credential_context.zig").AwsCredentialContext;

pub const S3Options = struct {
    endpoint: ?[]const u8 = null,
    sse_kms_key_id: ?[]const u8 = null,
    region: ?[]const u8 = null,
    access_key_id: ?[]const u8 = null,
    secret_access_key: ?[]const u8 = null,
    session_token: ?[]const u8 = null,
    credential_source: aws.CredentialSource = .default,
    use_ssl: bool = true,
    addressing_style: object_storage.S3.AddressingStyle = .path,
    create_bucket: bool = false,
};

pub const GcsCredentialSource = enum { default, bearer_token, service_account };

pub const GcsOptions = struct {
    endpoint: ?[]const u8 = null,
    upload_endpoint: ?[]const u8 = null,
    project_id: ?[]const u8 = null,
    credential_source: GcsCredentialSource = .default,
    bearer_token: ?[]const u8 = null,
    service_account_json: ?[]const u8 = null,
    credentials_path: ?[]const u8 = null,
    scope: ?[]const u8 = null,
    create_bucket: bool = false,
};

pub const AzureOptions = struct {
    account: ?[]const u8 = null,
    endpoint: ?[]const u8 = null,
    /// Borrowed; the opened client copies what it needs.
    credentials: object_storage.Azure.Credentials = .{},
    create_bucket: bool = false,
};

pub fn azureConfigAlloc(alloc: Allocator, bucket: ?[]const u8, maybe_options: ?AzureOptions, io: ?std.Io) !object_storage.Azure.Config {
    const options = maybe_options orelse AzureOptions{};
    return object_storage.Azure.configAlloc(alloc, options.credentials, options.account, options.endpoint, bucket, io, io);
}

pub fn s3ConfigAlloc(alloc: Allocator, options: ?S3Options) !object_storage.S3.Config {
    const opts = options orelse S3Options{};
    var config = try object_storage.S3.fromEnvAlloc(
        alloc,
        opts.endpoint,
        opts.use_ssl,
        opts.access_key_id,
        opts.secret_access_key,
        opts.session_token,
        opts.region,
        opts.addressing_style,
    );
    errdefer config.deinit(alloc);
    try config.setSseKmsKeyId(alloc, opts.sse_kms_key_id);
    return config;
}

pub fn gcsConfigAlloc(alloc: Allocator, maybe_options: ?GcsOptions) !object_storage.Gcs.JsonApiConfig {
    const options = maybe_options orelse GcsOptions{};
    var cfg = switch (options.credential_source) {
        .default => try object_storage.Gcs.jsonApiClientConfigFromEnvWithScopeAlloc(alloc, options.scope),
        .bearer_token => try object_storage.Gcs.jsonApiClientConfigWithBearerTokenAlloc(
            alloc,
            options.bearer_token orelse return error.MissingGcsBearerToken,
            options.project_id,
        ),
        .service_account => blk: {
            var service_account = if (options.service_account_json) |raw|
                try google_auth.parseServiceAccountJsonAlloc(alloc, raw)
            else if (options.credentials_path) |path|
                try google_auth.serviceAccountFromFileAlloc(alloc, path)
            else
                return error.MissingServiceAccount;
            var service_account_owned = true;
            errdefer if (service_account_owned) service_account.deinit(alloc);
            const discovered_project = service_account.project_id;
            var auth_cfg = try google_auth.configFromServiceAccountAlloc(
                alloc,
                service_account,
                options.scope orelse google_auth.default_scope,
            );
            service_account_owned = false;
            var auth_cfg_owned = true;
            errdefer if (auth_cfg_owned) auth_cfg.deinit(alloc);
            const source = try alloc.create(google_auth.CachedTokenSource);
            var source_allocation_owned = true;
            errdefer if (source_allocation_owned) alloc.destroy(source);
            source.* = try google_auth.CachedTokenSource.init(alloc, auth_cfg);
            auth_cfg_owned = false;
            var source_owned = true;
            errdefer if (source_owned) source.deinit();
            var result = try object_storage.Gcs.jsonApiClientConfigAlloc(alloc);
            errdefer result.deinit(alloc);
            result.auth = .{ .google_token_source = source };
            source_owned = false;
            source_allocation_owned = false;
            if (options.project_id orelse discovered_project) |project_id| {
                result.project_id = try alloc.dupe(u8, project_id);
            }
            break :blk result;
        },
    };
    errdefer cfg.deinit(alloc);
    if (options.endpoint) |endpoint| {
        const replacement = try alloc.dupe(u8, endpoint);
        alloc.free(cfg.endpoint);
        cfg.endpoint = replacement;
    }
    if (options.upload_endpoint) |upload_endpoint| {
        const replacement = try alloc.dupe(u8, upload_endpoint);
        alloc.free(cfg.upload_endpoint);
        cfg.upload_endpoint = replacement;
    }
    if (options.project_id) |project_id| {
        const replacement = try alloc.dupe(u8, project_id);
        if (cfg.project_id) |owned| alloc.free(owned);
        cfg.project_id = replacement;
    }
    return cfg;
}

pub const OpenedObjectStore = struct {
    alloc: Allocator,
    client: object_storage.ObjectStorage,
    fs_client: ?*object_storage.FilesystemObjectStorage = null,
    gcs_client: ?*object_storage.Gcs.JsonApiClient = null,
    s3_client: ?*object_storage.S3.Client = null,
    azure_client: ?*object_storage.Azure.Client = null,
    owns_client: bool = true,
    credential_context: ?*if (@import("builtin").os.tag == .freestanding) void else AwsCredentialContext = null,
    credential_io: ?*if (@import("builtin").os.tag == .freestanding) void else std.Io.Threaded = null,
    bucket: []u8,
    prefix: []u8,

    pub const OpenOptions = struct {
        ensure_bucket: bool = true,
        collect_plaintext: bool = false,
        /// Borrowed runtime; it must outlive the opened provider client.
        io: ?std.Io = null,
        requests: ?*@import("httpx").RequestLimit = null,
        query_requests: ?*@import("httpx").RequestLimit = null,
        speculative: bool = false,
        wait_for_speculative_io: bool = false,
        gcs_endpoint: ?[]const u8 = null,
        gcs_upload_endpoint: ?[]const u8 = null,
    };

    pub fn initRemoteUri(alloc: Allocator, uri: []const u8, file_bucket: []const u8) !OpenedObjectStore {
        return try initRemoteUriWithS3AndOpenOptions(alloc, uri, file_bucket, null, .{});
    }

    pub fn initRemoteUriWithOptions(
        alloc: Allocator,
        uri: []const u8,
        file_bucket: []const u8,
        options: OpenOptions,
    ) !OpenedObjectStore {
        return try initRemoteUriWithS3AndOpenOptions(alloc, uri, file_bucket, null, options);
    }

    /// Opens an existing remote namespace without creating a missing bucket.
    /// This is the only safe constructor for destructive cleanup: a missing
    /// bucket must be observed as an error, not manufactured into an empty
    /// success.
    pub fn initExistingRemoteUri(alloc: Allocator, uri: []const u8) !OpenedObjectStore {
        var parsed = try remote_uri.parseAlloc(alloc, uri);
        defer switch (parsed) {
            .file => |value| alloc.free(value),
            .s3, .gcs, .azure => |*value| value.deinit(alloc),
        };
        return switch (parsed) {
            .file => error.UnsupportedRemoteUri,
            .s3 => |value| try initExistingS3UriWithOptions(alloc, value.bucket, value.prefix, null),
            .gcs => |value| try initGcsUriWithOptions(alloc, value.bucket, value.prefix, .{ .ensure_bucket = false }),
            .azure => |value| try initAzureUriWithOptions(alloc, value.bucket, value.prefix, null, .{ .ensure_bucket = false }),
        };
    }

    pub fn initRemoteUriWithS3Options(
        alloc: Allocator,
        uri: []const u8,
        file_bucket: []const u8,
        s3_options: ?S3Options,
    ) !OpenedObjectStore {
        return try initRemoteUriWithS3AndOpenOptions(alloc, uri, file_bucket, s3_options, .{});
    }

    pub fn initRemoteUriWithS3AndOpenOptions(
        alloc: Allocator,
        uri: []const u8,
        file_bucket: []const u8,
        s3_options: ?S3Options,
        open_options: OpenOptions,
    ) !OpenedObjectStore {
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
                break :blk try initFileUriWithOptions(alloc, file_uri, file_bucket, open_options);
            },
            .gcs => |value| try initGcsUriWithOptions(alloc, value.bucket, value.prefix, open_options),
            .s3 => |value| try initS3UriWithS3AndOpenOptions(alloc, value.bucket, value.prefix, s3_options, open_options),
            .azure => |value| try initAzureUriWithOptions(alloc, value.bucket, value.prefix, null, open_options),
        };
    }

    pub fn initAzureUriWithOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        azure_options: ?AzureOptions,
        options: OpenOptions,
    ) !OpenedObjectStore {
        const azure = try alloc.create(object_storage.Azure.Client);
        errdefer alloc.destroy(azure);
        azure.* = blk: {
            var cfg = try azureConfigAlloc(alloc, bucket, azure_options, options.io);
            errdefer cfg.deinit(alloc);
            break :blk try object_storage.Azure.Client.init(alloc, cfg);
        };
        if (azure.owned_httpx) |transport| {
            transport.client.config.request_limit = options.requests;
            transport.client.config.query_request_limit = options.query_requests;
            transport.client.config.speculative_io = options.speculative;
            transport.client.config.wait_for_speculative_io = options.wait_for_speculative_io;
        }
        var owned_client = azure.client();
        errdefer owned_client.deinit();
        if (options.ensure_bucket and !(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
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

    /// Extend a location or cache digest with the Azure account. Other
    /// providers' digests are persisted, so they must not change.
    pub fn bindAzureScope(self: *const OpenedObjectStore, digest: *[32]u8, scope: enum { location, credentials }) void {
        if (comptime @import("builtin").os.tag == .freestanding) return;
        const azure = self.azure_client orelse return;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("azure-blob-v1");
        hash.update(digest);
        switch (scope) {
            .location => hash.update(azure.cfg.endpoint),
            .credentials => hash.update(&azure.cfg.credentialDigest()),
        }
        hash.final(digest);
    }

    pub fn initFileUri(alloc: Allocator, uri: []const u8, bucket: []const u8) !OpenedObjectStore {
        return try initFileUriWithOptions(alloc, uri, bucket, .{});
    }

    pub fn initFileUriWithOptions(
        alloc: Allocator,
        uri: []const u8,
        bucket: []const u8,
        options: OpenOptions,
    ) !OpenedObjectStore {
        const path = try remote_uri.filePathFromUriAlloc(alloc, uri);
        defer alloc.free(path);
        const manifest = std.mem.endsWith(u8, path, ".parquet-manifest.json");
        return initFileRoot(alloc, if (manifest) std.fs.path.dirname(path) orelse "." else path, bucket, if (manifest) std.fs.path.basename(path) else "", options, null);
    }

    pub fn initFileRoot(alloc: Allocator, root: []const u8, bucket: []const u8, prefix: []const u8, options: OpenOptions, key: ?*const [32]u8) !OpenedObjectStore {
        const fs = try alloc.create(object_storage.FilesystemObjectStorage);
        errdefer alloc.destroy(fs);
        fs.* = if (options.collect_plaintext) collect: {
            if (key != null or options.ensure_bucket or prefix.len != 0) return error.InvalidArtifactStoreOptions;
            break :collect try object_storage.FilesystemObjectStorage.initForCollection(alloc, root, bucket);
        } else if (key) |mounted| try object_storage.FilesystemObjectStorage.initProtected(alloc, root, @import("../common/authenticated_pages.zig"), mounted) else try object_storage.FilesystemObjectStorage.init(alloc, root);

        var owned_client = fs.client();
        errdefer owned_client.deinit();
        if (options.ensure_bucket and !(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        return .{
            .alloc = alloc,
            .client = owned_client,
            .fs_client = fs,
            .bucket = owned_bucket,
            .prefix = try alloc.dupe(u8, prefix),
        };
    }

    pub fn initGcsUri(alloc: Allocator, bucket: []const u8, prefix: []const u8) !OpenedObjectStore {
        return try initGcsUriWithOptions(alloc, bucket, prefix, .{});
    }

    pub fn initGcsUriWithOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        options: OpenOptions,
    ) !OpenedObjectStore {
        return try initGcsUriWithBearerTokenAndOptions(alloc, bucket, prefix, null, options);
    }

    pub fn initGcsUriWithBearerTokenAndOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        bearer_token: ?[]const u8,
        options: OpenOptions,
    ) !OpenedObjectStore {
        const gcs = try alloc.create(object_storage.Gcs.JsonApiClient);
        errdefer alloc.destroy(gcs);
        var cfg = if (bearer_token) |token|
            try object_storage.Gcs.jsonApiClientConfigWithBearerTokenAlloc(alloc, token, null)
        else
            try object_storage.Gcs.jsonApiClientConfigFromEnvWithAuthoritiesAlloc(alloc, null, options.io, null);
        var cfg_owned = true;
        errdefer if (cfg_owned) cfg.deinit(alloc);
        if (options.gcs_endpoint) |endpoint| {
            const owned = try alloc.dupe(u8, endpoint);
            alloc.free(cfg.endpoint);
            cfg.endpoint = owned;
        }
        if (options.gcs_upload_endpoint) |endpoint| {
            const owned = try alloc.dupe(u8, endpoint);
            alloc.free(cfg.upload_endpoint);
            cfg.upload_endpoint = owned;
        }
        if (options.io) |io| cfg.io = io;
        gcs.* = try object_storage.Gcs.JsonApiClient.init(alloc, cfg);
        cfg_owned = false;
        if (gcs.owned_httpx) |transport| {
            transport.client.config.request_limit = options.requests;
            transport.client.config.query_request_limit = options.query_requests;
            transport.client.config.speculative_io = options.speculative;
            transport.client.config.wait_for_speculative_io = options.wait_for_speculative_io;
        }

        var owned_client = gcs.client();
        errdefer owned_client.deinit();
        if (options.ensure_bucket and !(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        return .{
            .alloc = alloc,
            .client = owned_client,
            .gcs_client = gcs,
            .bucket = owned_bucket,
            .prefix = try alloc.dupe(u8, prefix),
        };
    }

    pub fn initS3Uri(alloc: Allocator, bucket: []const u8, prefix: []const u8) !OpenedObjectStore {
        return try initS3UriWithS3AndOpenOptions(alloc, bucket, prefix, null, .{});
    }

    pub fn initS3UriWithOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        options: ?S3Options,
    ) !OpenedObjectStore {
        return try initS3UriWithS3AndOpenOptions(alloc, bucket, prefix, options, .{});
    }

    fn initExistingS3UriWithOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        options: ?S3Options,
    ) !OpenedObjectStore {
        return try initS3UriWithS3AndOpenOptions(alloc, bucket, prefix, options, .{ .ensure_bucket = false });
    }

    pub fn initS3UriWithOpenOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        options: OpenOptions,
    ) !OpenedObjectStore {
        return try initS3UriWithS3AndOpenOptions(alloc, bucket, prefix, null, options);
    }

    pub const S3Overrides = struct {
        endpoint: ?[]const u8 = null,
        sse_kms_key_id: ?[]const u8 = null,
        use_ssl: bool = true,
        access_key_id: ?[]const u8 = null,
        secret_access_key: ?[]const u8 = null,
        session_token: ?[]const u8 = null,
        region: ?[]const u8 = null,
        addressing_style: object_storage.S3.AddressingStyle = .path,
    };

    pub fn initS3UriWithOverrides(alloc: Allocator, bucket: []const u8, prefix: []const u8, overrides: S3Overrides) !OpenedObjectStore {
        return try initS3UriWithOverridesAndOptions(alloc, bucket, prefix, overrides, .{});
    }

    pub fn initS3UriWithOverridesAndOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        overrides: S3Overrides,
        options: OpenOptions,
    ) !OpenedObjectStore {
        return try initS3UriWithS3AndOpenOptions(alloc, bucket, prefix, .{
            .endpoint = overrides.endpoint,
            .sse_kms_key_id = overrides.sse_kms_key_id,
            .region = overrides.region,
            .access_key_id = overrides.access_key_id,
            .secret_access_key = overrides.secret_access_key,
            .session_token = overrides.session_token,
            .use_ssl = overrides.use_ssl,
            .addressing_style = overrides.addressing_style,
        }, options);
    }

    pub fn initS3UriWithS3AndOpenOptions(
        alloc: Allocator,
        bucket: []const u8,
        prefix: []const u8,
        s3_options: ?S3Options,
        open_options: OpenOptions,
    ) !OpenedObjectStore {
        const s3 = try alloc.create(object_storage.S3.Client);
        errdefer alloc.destroy(s3);
        const options = s3_options orelse S3Options{};
        if ((options.access_key_id == null) != (options.secret_access_key == null)) return error.IncompleteStaticCredentials;
        const dynamic = options.access_key_id == null;
        var config_options = options;
        if (dynamic) {
            config_options.access_key_id = "dynamic-provider";
            config_options.secret_access_key = "dynamic-provider";
        }
        var cfg = try s3ConfigAlloc(alloc, config_options);
        var cfg_owned = true;
        errdefer if (cfg_owned) cfg.deinit(alloc);
        var credential_io: ?*std.Io.Threaded = null;
        errdefer if (credential_io) |io| {
            io.deinit();
            alloc.destroy(io);
        };
        var credential_context: ?*AwsCredentialContext = null;
        errdefer if (credential_context) |context| {
            context.deinit();
            alloc.destroy(context);
        };
        if (dynamic) {
            const io = try alloc.create(std.Io.Threaded);
            io.* = @import("antfly_runtime_fs").threaded_io_limits.initServerlessObjectStore(alloc);
            credential_io = io;
            const context = try alloc.create(AwsCredentialContext);
            errdefer alloc.destroy(context);
            context.* = try AwsCredentialContext.init(alloc, cfg.credentials.region, options.credential_source, io.io());
            credential_context = context;
            cfg.io = io.io();
            cfg.credential_provider = context.provider();
        }
        if (open_options.io) |io| cfg.io = io;
        s3.* = try object_storage.S3.Client.init(alloc, cfg);
        cfg_owned = false;
        if (s3.owned_httpx) |transport| {
            transport.client.config.request_limit = open_options.requests;
            transport.client.config.query_request_limit = open_options.query_requests;
            transport.client.config.speculative_io = open_options.speculative;
            transport.client.config.wait_for_speculative_io = open_options.wait_for_speculative_io;
        }
        var owned_client = s3.client();
        errdefer owned_client.deinit();
        if (open_options.ensure_bucket and !(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        return .{
            .alloc = alloc,
            .client = owned_client,
            .s3_client = s3,
            .bucket = owned_bucket,
            .prefix = try alloc.dupe(u8, prefix),
            .credential_context = credential_context,
            .credential_io = credential_io,
        };
    }

    pub fn initWithClient(alloc: Allocator, client: object_storage.ObjectStorage, bucket: []const u8, prefix: []const u8) !OpenedObjectStore {
        return try initWithClientOptions(alloc, client, bucket, prefix, .{});
    }

    pub fn initWithClientOptions(
        alloc: Allocator,
        client: object_storage.ObjectStorage,
        bucket: []const u8,
        prefix: []const u8,
        options: OpenOptions,
    ) !OpenedObjectStore {
        var owned_client = client;
        if (options.ensure_bucket and !(try owned_client.bucketExists(bucket))) try owned_client.makeBucket(bucket);
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        return .{
            .alloc = alloc,
            .client = owned_client,
            .owns_client = false,
            .bucket = owned_bucket,
            .prefix = try alloc.dupe(u8, prefix),
        };
    }

    pub fn initWithExistingClient(alloc: Allocator, client: object_storage.ObjectStorage, bucket: []const u8, prefix: []const u8) !OpenedObjectStore {
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        return .{
            .alloc = alloc,
            .client = client,
            .owns_client = false,
            .bucket = owned_bucket,
            .prefix = try alloc.dupe(u8, prefix),
        };
    }

    pub fn deinit(self: *OpenedObjectStore) void {
        if (self.owns_client) self.client.deinit();
        if (comptime @import("builtin").os.tag != .freestanding) if (self.credential_context) |context| {
            context.deinit();
            self.alloc.destroy(context);
        };
        if (comptime @import("builtin").os.tag != .freestanding) if (self.credential_io) |io| {
            io.deinit();
            self.alloc.destroy(io);
        };
        if (comptime @import("builtin").os.tag != .freestanding) if (self.fs_client) |fs| self.alloc.destroy(fs);
        if (comptime @import("builtin").os.tag != .freestanding) if (self.gcs_client) |gcs| self.alloc.destroy(gcs);
        if (comptime @import("builtin").os.tag != .freestanding) if (self.s3_client) |s3| self.alloc.destroy(s3);
        if (comptime @import("builtin").os.tag != .freestanding) if (self.azure_client) |azure| self.alloc.destroy(azure);
        self.alloc.free(self.bucket);
        self.alloc.free(self.prefix);
        self.* = undefined;
    }
};

test "storage.hot_standby cleanup object store does not create a missing bucket while opening deletion authority" {
    const alloc = std.testing.allocator;
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try std.testing.expect(!(try client.bucketExists("missing-ha-bucket")));

    var opened = try OpenedObjectStore.initWithExistingClient(
        alloc,
        client,
        "missing-ha-bucket",
        "instances/instance-a/ha-seeds/",
    );
    defer opened.deinit();
    try std.testing.expect(!(try client.bucketExists("missing-ha-bucket")));
}

test "external lake provider clients borrow the live runtime without private transport executors" {
    const a = std.testing.allocator;
    var requests: @import("httpx").RequestLimit = .{ .capacity = 4 };
    {
        var opened = try OpenedObjectStore.initGcsUriWithBearerTokenAndOptions(a, "test-bucket", "prefix", "test-token", .{ .ensure_bucket = false, .io = std.testing.io, .requests = &requests });
        defer opened.deinit();
        try std.testing.expect(opened.gcs_client.?.cfg.io != null);
        try std.testing.expect(opened.gcs_client.?.owned_httpx.?.client.config.request_limit == &requests);
        try std.testing.expect(opened.gcs_client.?.owned_httpx.?.io_impl == null);
    }
    {
        var opened = try OpenedObjectStore.initS3UriWithS3AndOpenOptions(a, "test-bucket", "prefix", .{ .access_key_id = "test-key", .secret_access_key = "test-secret", .endpoint = "localhost", .use_ssl = false }, .{ .ensure_bucket = false, .io = std.testing.io, .requests = &requests });
        defer opened.deinit();
        try std.testing.expect(opened.s3_client.?.cfg.io != null);
        try std.testing.expect(opened.s3_client.?.owned_httpx.?.client.config.request_limit == &requests);
        try std.testing.expect(opened.s3_client.?.owned_httpx.?.io_impl == null);
    }
    // Both provider clients are gone; the borrowed runtime remains usable.
    try std.testing.io.sleep(.fromMilliseconds(1), .awake);
}

test "lake store opening scopes azure cache and location digests by account and credential" {
    const a = std.testing.allocator;
    var requests: @import("httpx").RequestLimit = .{ .capacity = 4 };
    var before = "Zmlyc3Q=".*;
    var after = "c2Vjb25k".*;
    const bucket = "lake@acct.dfs.core.windows.net";
    var first = try OpenedObjectStore.initAzureUriWithOptions(a, bucket, "prefix", .{ .credentials = .{ .source = .shared_key, .account_key = &before } }, .{ .ensure_bucket = false, .io = std.testing.io, .requests = &requests });
    defer first.deinit();
    try std.testing.expect(first.azure_client.?.owned_httpx.?.client.config.request_limit == &requests);
    try std.testing.expect(first.azure_client.?.owned_httpx.?.io_impl == null);
    var rotated = try OpenedObjectStore.initAzureUriWithOptions(a, bucket, "prefix", .{ .credentials = .{ .source = .shared_key, .account_key = &after } }, .{ .ensure_bucket = false });
    defer rotated.deinit();
    var digests: [4][32]u8 = @splat(@splat(0));
    first.bindAzureScope(&digests[0], .location);
    rotated.bindAzureScope(&digests[1], .location);
    first.bindAzureScope(&digests[2], .credentials);
    rotated.bindAzureScope(&digests[3], .credentials);
    try std.testing.expectEqual(digests[0], digests[1]);
    try std.testing.expect(!std.mem.eql(u8, &digests[2], &digests[3]));
}

test "external lake provider clients preserve explicit GCS endpoint and bearer configuration" {
    var opened = try OpenedObjectStore.initGcsUriWithBearerTokenAndOptions(std.testing.allocator, "bucket", "native", "local-test-only", .{
        .ensure_bucket = false,
        .io = std.testing.io,
        .gcs_endpoint = "http://127.0.0.1:1/storage/v1",
        .gcs_upload_endpoint = "http://127.0.0.1:1/upload/storage/v1",
    });
    defer opened.deinit();
    const cfg = opened.gcs_client.?.cfg;
    try std.testing.expectEqualStrings("http://127.0.0.1:1/storage/v1", cfg.endpoint);
    try std.testing.expectEqualStrings("http://127.0.0.1:1/upload/storage/v1", cfg.upload_endpoint);
    try std.testing.expectEqualStrings("local-test-only", cfg.auth.bearer_token);
}

test "lake store opening retires filesystem client at every allocation failure" {
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    const uri = try std.fmt.allocPrint(std.testing.allocator, "file://.zig-cache/tmp/{s}", .{directory.sub_path});
    defer std.testing.allocator.free(uri);
    const Fixture = struct {
        fn open(allocator: Allocator, source: []const u8) !void {
            var store = try OpenedObjectStore.initFileUriWithOptions(allocator, source, "existing", .{ .ensure_bucket = false });
            defer store.deinit();
            try std.testing.expectEqualStrings("existing", store.bucket);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.open, .{uri});
}

test "lake store opening preserves GCS config ownership when overriding endpoints" {
    const Fixture = struct {
        fn open(allocator: Allocator) !void {
            var cfg = try gcsConfigAlloc(allocator, .{
                .credential_source = .bearer_token,
                .bearer_token = "test-token",
                .endpoint = "http://localhost/storage",
                .upload_endpoint = "http://localhost/upload",
                .project_id = "test-project",
            });
            defer cfg.deinit(allocator);
            try std.testing.expectEqualStrings("test-project", cfg.project_id.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.open, .{});
}

test "lake store opening retires GCS client and transferred config at every allocation failure" {
    const Fixture = struct {
        fn open(allocator: Allocator) !void {
            var store = try OpenedObjectStore.initGcsUriWithBearerTokenAndOptions(allocator, "existing", "lake/prefix", "test-token", .{ .ensure_bucket = false });
            defer store.deinit();
            try std.testing.expectEqualStrings("lake/prefix", store.prefix);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.open, .{});
}

test "lake store opening retires S3 client at every allocation failure" {
    const Fixture = struct {
        fn open(allocator: Allocator) !void {
            var store = try OpenedObjectStore.initS3UriWithOverridesAndOptions(allocator, "existing", "lake/prefix", .{ .endpoint = "http://127.0.0.1:1", .use_ssl = false, .region = "us-east-1", .access_key_id = "test-id", .secret_access_key = "test-secret" }, .{ .ensure_bucket = false });
            defer store.deinit();
            try std.testing.expectEqualStrings("lake/prefix", store.prefix);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.open, .{});
}

test "lake store opening frees partial names without destroying borrowed client" {
    var memory = object_storage.MemoryObjectStorage.init(std.testing.allocator);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("existing");
    const Fixture = struct {
        fn open(allocator: Allocator, borrowed: object_storage.ObjectStorage) !void {
            var store = try OpenedObjectStore.initWithClientOptions(allocator, borrowed, "existing", "lake/prefix", .{ .ensure_bucket = false });
            defer store.deinit();
            try std.testing.expect(!store.owns_client);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.open, .{client});
    // A rejected opening must neither destroy nor replace its producer.
    try std.testing.expect(try client.bucketExists("existing"));
}
