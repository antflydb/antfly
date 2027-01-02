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

pub const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
pub const fs_paths = @import("antfly_runtime_fs").fs_paths;
pub const group_ids = @import("../common/group_ids.zig");
pub const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
pub const metadata_table_manager = @import("../metadata/catalog.zig");
pub const object_storage = @import("../storage/object_storage.zig");
pub const remote_uri = @import("../serverless/remote_uri.zig");
pub const tables_api = @import("tables.zig");
pub const common_secrets = @import("../common/secrets.zig");
pub const common_config = @import("../common/config.zig");
pub const aws = @import("antfly_credentials").aws;
pub const httpx = @import("httpx");
pub const google_auth = @import("antfly_google").auth;
pub const backup_contract = @import("backup_contract.zig");
pub const Publication = @import("../common/backup_files.zig").Publication;
pub const CancellationToken = @import("antfly_cancellation").CancellationToken;
const native_backup = @import("../storage/db/native_backup.zig");

pub fn objectCancellationToken(cancellation: CancellationToken) ?object_storage.CancellationToken {
    return object_storage.CancellationToken.fromCallback(
        cancellation.ptr,
        cancellation.is_cancelled_fn,
    );
}

pub const format_version = backup_contract.format_version;
pub const max_backup_manifest_bytes: usize = 16 * 1024 * 1024;
pub const max_backup_attempt_lease_bytes: usize = 256;
// `:` is intentionally outside validateBackupId's public alphabet. Cleanup
// owners therefore cannot be confused with a caller-supplied attempt ID, while
// the suffix can still carry the full 128-byte public identity losslessly.
pub const backup_cleanup_lease_owner_prefix = "antfly-cleanup:";
pub const backup_attempt_lease_renew_interval_ns: u64 = std.time.ns_per_min;
/// Current storage owners renew this lease for as long as artifact production
/// remains live. The initial 24-hour term preserves the pre-lease grace window
/// when forwarding to a rolling-upgrade peer that does not yet renew it.
pub const backup_attempt_lease_clock_skew_allowance_ns: u64 =
    2 * backup_attempt_lease_renew_interval_ns;
pub const backup_integrity_read_chunk_bytes: u64 = 8 * 1024 * 1024;
pub const backup_integrity_max_native_files: usize = 1_000_000;
pub const backup_integrity_max_native_list_pages: usize =
    (backup_integrity_max_native_files + 999) / 1000 + 1;
pub const UploadSource = object_storage.UploadSource;
pub const FileUploadSource = object_storage.FileUploadSource;
pub const BackupFormat = backup_contract.BackupFormat;
pub const ArtifactIntegrityMode = backup_contract.ArtifactIntegrityMode;
pub const TableBackupManifest = backup_contract.TableBackupManifest;
pub const ShardSnapshot = backup_contract.ShardSnapshot;

pub const ArtifactIntegrity = struct {
    size_bytes: u64,
    sha256: []u8,

    pub fn deinit(self: *ArtifactIntegrity, alloc: std.mem.Allocator) void {
        alloc.free(self.sha256);
        self.* = undefined;
    }
};

pub const TableBackupPlan = backup_contract.TableBackupPlan;
pub const TableRestorePlan = backup_contract.TableRestorePlan;
pub const BackupOperationControl = backup_contract.BackupOperationControl;
pub const BackupLocation = union(enum) {
    file: []u8,
    remote: RemoteBackupStore,

    pub fn deinit(self: *BackupLocation, alloc: std.mem.Allocator) void {
        switch (self.*) {
            .file => |value| alloc.free(value),
            .remote => |*store| store.deinit(),
        }
        self.* = undefined;
    }
};

/// Production adapter from the configured backup location to the canonical
/// refs/manifests/blobs repository. The adapter borrows `location`; callers
/// must keep both values alive for the complete repository operation.
pub const OpenOptions = struct {
    secret_store: ?*common_secrets.FileStore = null,
    node_config: ?*const common_config.Config = null,
    connection: ?[]const u8 = null,
    required_capability: []const u8 = "",
    /// Network-only authority retained by remote object clients and dynamic
    /// credential refresh. Callers may omit it and receive an owned threaded
    /// fallback.
    network_io: ?std.Io = null,
    /// Filesystem-only authority used while resolving local repository paths
    /// and credential files. It is never retained as the remote transport.
    filesystem_io: ?std.Io = null,
};

pub fn createOwnedThreadedIo(alloc: std.mem.Allocator) !*std.Io.Threaded {
    const owned = try alloc.create(std.Io.Threaded);
    // CLI and embedded backup stores can live for the whole operation and
    // issue concurrent HTTP work. Keep the fallback finite when a server
    // runtime was not supplied.
    owned.* = threaded_io_limits.initService(alloc);
    return owned;
}

pub const AwsCredentialContext = struct {
    alloc: std.mem.Allocator,
    io_impl: ?*std.Io.Threaded,
    http: httpx.Client,
    cache: aws.CredentialCache = .{},
    region: []u8,
    source: aws.CredentialSource,
    filesystem_io: ?std.Io,

    pub fn init(
        alloc: std.mem.Allocator,
        region: []const u8,
        source: aws.CredentialSource,
        network_io: ?std.Io,
        filesystem_io: ?std.Io,
    ) !AwsCredentialContext {
        const owned_region = try alloc.dupe(u8, region);
        errdefer alloc.free(owned_region);
        const io_impl: ?*std.Io.Threaded = if (network_io == null) blk: {
            break :blk try createOwnedThreadedIo(alloc);
        } else null;
        errdefer if (io_impl) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };
        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .http = httpx.Client.init(alloc, network_io orelse io_impl.?.io()),
            .region = owned_region,
            .source = source,
            .filesystem_io = filesystem_io,
        };
    }

    pub fn deinit(self: *AwsCredentialContext) void {
        self.cache.deinit(self.alloc);
        self.http.deinit();
        if (self.io_impl) |io_impl| {
            io_impl.deinit();
            self.alloc.destroy(io_impl);
        }
        self.alloc.free(self.region);
        self.* = undefined;
    }

    pub fn provider(self: *AwsCredentialContext) object_storage.S3.CredentialProvider {
        return .{ .ptr = self, .get_fn = get };
    }

    pub fn get(ptr: *anyopaque, alloc: std.mem.Allocator) anyerror!object_storage.S3.DynamicCredentials {
        const self: *AwsCredentialContext = @ptrCast(@alignCast(ptr));
        _ = alloc;
        const lease = try self.cache.getLeaseForSourceWithIo(
            self.alloc,
            &self.http,
            self.filesystem_io,
            self.region,
            self.source,
        );
        const credentials = lease.credentials();
        return .{
            .access_key_id = @constCast(credentials.access_key_id),
            .secret_access_key = @constCast(credentials.secret_access_key),
            .session_token = if (credentials.session_token) |value| @constCast(value) else null,
            .ownership = .{ .borrowed = .{
                .ctx = lease.releaseContext(),
                .release = aws.CredentialCache.Lease.releaseOpaque,
            } },
        };
    }
};

pub fn authorizedObjectConnection(
    config: *const common_config.Config,
    connection_id: []const u8,
    protocol: common_config.Config.ExternalIoProtocol,
    bucket: []const u8,
    raw_prefix: []const u8,
    required_capability: []const u8,
) !common_config.Config.ExternalIoConnectionConfig {
    const connection = config.connections.get(connection_id) orelse return error.ConnectionNotFound;
    if (connection.kind != .external_io) return error.ConnectionKindMismatch;
    const external = connection.external_io orelse return error.ConnectionKindMismatch;
    if (external.protocol != protocol) return error.ConnectionProtocolMismatch;
    var capability_allowed = false;
    for (connection.capabilities) |capability| {
        if (std.mem.eql(u8, capability, required_capability)) {
            capability_allowed = true;
            break;
        }
    }
    if (!capability_allowed) return error.ConnectionCapabilityDenied;
    if (external.buckets.len == 0) return error.ConnectionBucketDenied;
    var bucket_allowed = false;
    // An Azure location may also name its account, which the client verifies.
    const name = if (protocol == .azure_blob) object_storage.Azure.containerName(bucket) else bucket;
    for (external.buckets) |allowed| {
        if (std.mem.eql(u8, allowed, name)) {
            bucket_allowed = true;
            break;
        }
    }
    if (!bucket_allowed) return error.ConnectionBucketDenied;
    if (external.prefix) |scope_raw| {
        const scope = std.mem.trim(u8, scope_raw, "/");
        const prefix = std.mem.trim(u8, raw_prefix, "/");
        if (scope.len > 0 and !(std.mem.eql(u8, scope, prefix) or (prefix.len > scope.len and std.mem.startsWith(u8, prefix, scope) and prefix[scope.len] == '/'))) {
            return error.ConnectionPrefixDenied;
        }
    }
    return external;
}

pub fn authorizedFilesystemConnection(
    config: *const common_config.Config,
    connection_id: []const u8,
    required_capability: []const u8,
) !common_config.Config.ExternalIoConnectionConfig {
    const connection = config.connections.get(connection_id) orelse return error.ConnectionNotFound;
    if (connection.kind != .external_io) return error.ConnectionKindMismatch;
    const external = connection.external_io orelse return error.ConnectionKindMismatch;
    if (external.protocol != .filesystem or external.root == null) return error.ConnectionProtocolMismatch;
    for (connection.capabilities) |capability| {
        if (std.mem.eql(u8, capability, required_capability)) return external;
    }
    return error.ConnectionCapabilityDenied;
}

pub fn s3ConfigForConnection(
    alloc: std.mem.Allocator,
    external: common_config.Config.ExternalIoConnectionConfig,
    credential_context: *?*AwsCredentialContext,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !object_storage.S3.Config {
    const static = external.credentials.source == .static;
    var cfg = try object_storage.S3.fromEnvAlloc(
        alloc,
        external.endpoint,
        external.use_ssl orelse true,
        if (static) external.credentials.access_key_id else "dynamic-provider",
        if (static) external.credentials.secret_access_key else "dynamic-provider",
        if (static) external.credentials.session_token else null,
        external.region,
        switch (external.addressing_style) {
            .path => .path,
            .virtual_hosted => .virtual_hosted,
        },
    );
    errdefer cfg.deinit(alloc);
    try cfg.setSseKmsKeyId(alloc, external.sse_kms_key_id);
    if (static) return cfg;

    const source: aws.CredentialSource = switch (external.credentials.source) {
        .default => .default,
        .static => unreachable,
        .profile => .{ .profile = .{
            .name = external.credentials.profile orelse return error.InvalidConnectionCredentials,
            .shared_credentials_file = external.credentials.shared_credentials_file,
        } },
        .web_identity => .{ .web_identity = .{
            .role_arn = external.credentials.role_arn orelse return error.InvalidConnectionCredentials,
            .token_file = external.credentials.token_file orelse return error.InvalidConnectionCredentials,
            .session_name = external.credentials.session_name orelse "antfly-backup",
            .sts_endpoint = external.credentials.sts_endpoint,
        } },
    };
    const context = try alloc.create(AwsCredentialContext);
    errdefer alloc.destroy(context);
    context.* = try AwsCredentialContext.init(
        alloc,
        cfg.credentials.region,
        source,
        network_io,
        filesystem_io,
    );
    credential_context.* = context;
    cfg.credential_provider = context.provider();
    return cfg;
}

pub const BackupLeaseFenceClaim = enum { active, claimed };

pub const RemoteBackupStore = struct {
    const BoundedReadOptions = struct {
        known_size: ?u64 = null,
        skip_metadata_probe: bool = false,
        if_match_etag: ?[]const u8 = null,
        cancellation: CancellationToken = .none,
    };

    alloc: std.mem.Allocator,
    io_impl: ?*std.Io.Threaded = null,
    io: std.Io,
    // The provider owns response memory. A caller may use a different
    // allocator for request scratch, paths and values copied out of a reply.
    client: object_storage.ObjectStorage,
    gcs_client: ?*object_storage.Gcs.JsonApiClient = null,
    azure_client: ?*object_storage.Azure.Client = null,
    s3_client: ?*object_storage.S3.Client = null,
    credential_context: ?*AwsCredentialContext = null,
    resolved_credentials: ?common_config.Config.ResolvedExternalIoCredentials = null,
    owns_client: bool = true,
    create_bucket_if_missing: bool = false,
    bucket_ready: std.atomic.Value(bool) = .init(false),
    bucket: []u8,
    prefix: []u8,

    pub fn initRemoteUri(alloc: std.mem.Allocator, location: []const u8, options: OpenOptions) !RemoteBackupStore {
        const normalized = try normalizeRemoteLocationAlloc(alloc, location);
        defer alloc.free(normalized);

        var parsed = try remote_uri.parseAlloc(alloc, normalized);
        defer switch (parsed) {
            .file => |value| alloc.free(value),
            .gcs => |*value| value.deinit(alloc),
            .s3, .azure => |*value| value.deinit(alloc),
        };

        return switch (parsed) {
            .file => error.UnsupportedBackupLocation,
            .gcs => |value| try initGcsUri(alloc, value.bucket, value.prefix, options),
            .s3 => |value| try initS3Uri(alloc, value.bucket, value.prefix, options),
            .azure => |value| try initAzureUri(alloc, value.bucket, value.prefix, options),
        };
    }

    pub fn initAzureUri(alloc: std.mem.Allocator, bucket: []const u8, prefix: []const u8, options: OpenOptions) !RemoteBackupStore {
        const io_impl: ?*std.Io.Threaded = if (options.network_io == null) try createOwnedThreadedIo(alloc) else null;
        errdefer if (io_impl) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };
        const network_io = options.network_io orelse io_impl.?.io();
        const azure = try alloc.create(object_storage.Azure.Client);
        errdefer alloc.destroy(azure);
        var create_bucket_if_missing = false;
        var resolved_credentials: ?common_config.Config.ResolvedExternalIoCredentials = null;
        errdefer if (resolved_credentials) |*credentials| credentials.deinit(alloc);
        azure.* = blk: {
            var cfg = if (options.connection) |connection_id| cfg: {
                const external = try authorizedObjectConnection(
                    options.node_config orelse return error.ConnectionConfigUnavailable,
                    connection_id,
                    .azure_blob,
                    bucket,
                    prefix,
                    options.required_capability,
                );
                create_bucket_if_missing = external.bucket_provisioning == .create_if_missing;
                resolved_credentials = try common_config.Config.resolveExternalIoCredentials(alloc, external, options.secret_store);
                break :cfg try azureConfigForConnection(alloc, resolved_credentials.?.apply(external), bucket, network_io, options.filesystem_io);
            } else try object_storage.Azure.configFromEnvAlloc(alloc, bucket, network_io, options.filesystem_io);
            errdefer cfg.deinit(alloc);
            break :blk try object_storage.Azure.Client.init(alloc, cfg);
        };
        errdefer azure.deinit();
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_prefix = try alloc.dupe(u8, prefix);

        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .io = network_io,
            .client = azure.client(),
            .azure_client = azure,
            .resolved_credentials = resolved_credentials,
            .create_bucket_if_missing = create_bucket_if_missing,
            .bucket = owned_bucket,
            .prefix = owned_prefix,
        };
    }

    pub fn initGcsUri(alloc: std.mem.Allocator, bucket: []const u8, prefix: []const u8, options: OpenOptions) !RemoteBackupStore {
        const io_impl: ?*std.Io.Threaded = if (options.network_io == null) blk: {
            break :blk try createOwnedThreadedIo(alloc);
        } else null;
        errdefer if (io_impl) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };
        const network_io = options.network_io orelse io_impl.?.io();
        const gcs = try alloc.create(object_storage.Gcs.JsonApiClient);
        errdefer alloc.destroy(gcs);
        var create_bucket_if_missing = false;
        var resolved_credentials: ?common_config.Config.ResolvedExternalIoCredentials = null;
        errdefer if (resolved_credentials) |*credentials| credentials.deinit(alloc);
        const cfg = if (options.connection) |connection_id| blk: {
            const external = try authorizedObjectConnection(
                options.node_config orelse return error.ConnectionConfigUnavailable,
                connection_id,
                .gcs,
                bucket,
                prefix,
                options.required_capability,
            );
            create_bucket_if_missing = external.bucket_provisioning == .create_if_missing;
            resolved_credentials = try common_config.Config.resolveExternalIoCredentials(alloc, external, options.secret_store);
            break :blk try gcsConfigForConnection(
                alloc,
                resolved_credentials.?.apply(external),
                network_io,
                options.filesystem_io,
            );
        } else try object_storage.Gcs.jsonApiClientConfigFromEnvWithAuthoritiesAlloc(
            alloc,
            null,
            network_io,
            options.filesystem_io,
        );
        gcs.* = try object_storage.Gcs.JsonApiClient.init(alloc, cfg);
        errdefer {
            var client = gcs.client();
            client.deinit();
        }
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_prefix = try alloc.dupe(u8, prefix);

        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .io = network_io,
            .client = gcs.client(),
            .gcs_client = gcs,
            .resolved_credentials = resolved_credentials,
            .create_bucket_if_missing = create_bucket_if_missing,
            .bucket = owned_bucket,
            .prefix = owned_prefix,
        };
    }

    pub fn initS3Uri(
        alloc: std.mem.Allocator,
        bucket: []const u8,
        prefix: []const u8,
        options: OpenOptions,
    ) !RemoteBackupStore {
        const io_impl: ?*std.Io.Threaded = if (options.network_io == null) blk: {
            break :blk try createOwnedThreadedIo(alloc);
        } else null;
        errdefer if (io_impl) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };
        const network_io = options.network_io orelse io_impl.?.io();
        const s3 = try alloc.create(object_storage.S3.Client);
        errdefer alloc.destroy(s3);
        var credential_context: ?*AwsCredentialContext = null;
        errdefer if (credential_context) |context| {
            context.deinit();
            alloc.destroy(context);
        };
        var create_bucket_if_missing = false;
        var resolved_credentials: ?common_config.Config.ResolvedExternalIoCredentials = null;
        errdefer if (resolved_credentials) |*credentials| credentials.deinit(alloc);
        var cfg = if (options.connection) |connection_id| blk: {
            const connection = try authorizedObjectConnection(options.node_config orelse return error.ConnectionConfigUnavailable, connection_id, .s3, bucket, prefix, options.required_capability);
            create_bucket_if_missing = connection.bucket_provisioning == .create_if_missing;
            resolved_credentials = try common_config.Config.resolveExternalIoCredentials(alloc, connection, options.secret_store);
            break :blk try s3ConfigForConnection(
                alloc,
                resolved_credentials.?.apply(connection),
                &credential_context,
                network_io,
                options.filesystem_io,
            );
        } else blk: {
            var overrides = try loadS3SecretOverrides(alloc, options.secret_store);
            defer overrides.deinit(alloc);
            break :blk try object_storage.S3.fromEnvAlloc(
                alloc,
                overrides.endpoint,
                true,
                overrides.access_key_id,
                overrides.secret_access_key,
                overrides.session_token,
                overrides.region,
                .path,
            );
        };
        cfg.io = network_io;
        s3.* = object_storage.S3.Client.init(alloc, cfg) catch |err| {
            cfg.deinit(alloc);
            return err;
        };
        errdefer {
            var client = s3.client();
            client.deinit();
        }
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_prefix = try alloc.dupe(u8, prefix);

        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .io = network_io,
            .client = s3.client(),
            .s3_client = s3,
            .credential_context = credential_context,
            .resolved_credentials = resolved_credentials,
            .create_bucket_if_missing = create_bucket_if_missing,
            .bucket = owned_bucket,
            .prefix = owned_prefix,
        };
    }

    pub fn initWithClient(
        alloc: std.mem.Allocator,
        client: object_storage.ObjectStorage,
        bucket: []const u8,
        prefix: []const u8,
    ) !RemoteBackupStore {
        const io_impl = try createOwnedThreadedIo(alloc);
        errdefer alloc.destroy(io_impl);
        errdefer io_impl.deinit();
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_prefix = try alloc.dupe(u8, prefix);
        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .io = io_impl.io(),
            .client = client,
            .owns_client = false,
            .create_bucket_if_missing = true,
            .bucket = owned_bucket,
            .prefix = owned_prefix,
        };
    }

    pub fn deinit(self: *RemoteBackupStore) void {
        if (self.owns_client) self.client.deinit();
        if (self.gcs_client) |gcs| self.alloc.destroy(gcs);
        if (self.azure_client) |azure| self.alloc.destroy(azure);
        if (self.s3_client) |s3| self.alloc.destroy(s3);
        if (self.credential_context) |context| {
            context.deinit();
            self.alloc.destroy(context);
        }
        if (self.resolved_credentials) |*credentials| credentials.deinit(self.alloc);
        if (self.io_impl) |io_impl| {
            io_impl.deinit();
            self.alloc.destroy(io_impl);
        }
        self.alloc.free(self.bucket);
        self.alloc.free(self.prefix);
        self.* = undefined;
    }

    pub fn ensureBucket(self: *RemoteBackupStore) !void {
        return self.ensureBucketWithCancellation(.none);
    }

    pub fn ensureBucketWithCancellation(
        self: *RemoteBackupStore,
        cancellation: CancellationToken,
    ) !void {
        // Normal backup writers may intentionally have PutObject without
        // HeadBucket/ListBucket. Only provisioning connections need to probe
        // and create buckets; ordinary writes let the object operation report
        // a missing or unauthorized bucket directly.
        if (!self.create_bucket_if_missing) return;
        if (self.bucket_ready.load(.acquire)) return;
        try cancellation.check();
        const options: object_storage.BucketOptions = .{
            .cancellation = objectCancellationToken(cancellation),
        };
        if (try self.client.bucketExistsWithOptions(self.bucket, options)) {
            self.bucket_ready.store(true, .release);
            return;
        }
        self.client.makeBucketWithOptions(self.bucket, options) catch |err| {
            // Another request may have created the bucket after our probe.
            // Recheck rather than surfacing a harmless provider conflict.
            try cancellation.check();
            if (self.client.bucketExistsWithOptions(self.bucket, options) catch false) {
                self.bucket_ready.store(true, .release);
                return;
            }
            try cancellation.check();
            return err;
        };
        try cancellation.check();
        self.bucket_ready.store(true, .release);
    }

    pub fn keyAlloc(self: *const RemoteBackupStore, alloc: std.mem.Allocator, suffix: []const u8) ![]u8 {
        const canonical_prefix = trimRightSlash(self.prefix);
        const trimmed_suffix = trimLeftSlash(suffix);
        if (trimmed_suffix.len > 0) try validateArtifactRelativePath(trimmed_suffix);
        if (canonical_prefix.len == 0) return try alloc.dupe(u8, trimmed_suffix);
        if (trimmed_suffix.len == 0) return try alloc.dupe(u8, canonical_prefix);
        return try std.fmt.allocPrint(alloc, "{s}/{s}", .{ canonical_prefix, trimmed_suffix });
    }

    pub fn keyPrefixAlloc(self: *const RemoteBackupStore, alloc: std.mem.Allocator, suffix: []const u8) ![]u8 {
        const trimmed = std.mem.trim(u8, suffix, "/");
        if (trimmed.len == 0) return error.InvalidBackupArtifactPath;
        const base = try self.keyAlloc(alloc, trimmed);
        defer alloc.free(base);
        return try std.fmt.allocPrint(alloc, "{s}/", .{base});
    }

    pub fn writeBytes(self: *RemoteBackupStore, alloc: std.mem.Allocator, suffix: []const u8, body: []const u8, content_type: []const u8) !void {
        return self.writeBytesWithCancellation(alloc, suffix, body, content_type, .none);
    }

    pub fn writeBytesWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        body: []const u8,
        content_type: []const u8,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        try self.ensureBucketWithCancellation(cancellation);
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        var result = try self.client.putObject(self.bucket, key, body, .{
            .content_type = content_type,
            .cancellation = objectCancellationToken(cancellation),
        });
        defer result.deinit(self.client.allocator);
    }

    pub fn writeBytesIfAbsent(self: *RemoteBackupStore, alloc: std.mem.Allocator, suffix: []const u8, body: []const u8, content_type: []const u8) !void {
        return self.writeBytesIfAbsentWithCancellation(alloc, suffix, body, content_type, .none);
    }

    pub fn writeBytesIfAbsentWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        body: []const u8,
        content_type: []const u8,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        try self.ensureBucketWithCancellation(cancellation);
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        try cancellation.check();
        var result = self.client.compareAndPut(self.bucket, key, body, null, .{
            .content_type = content_type,
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.PreconditionFailed => return error.BackupAlreadyExists,
            else => return err,
        };
        defer result.deinit(self.client.allocator);
    }

    pub fn replaceBytesIfOwned(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
        body: []const u8,
        content_type: []const u8,
    ) !bool {
        return self.replaceBytesIfOwnedWithCancellation(
            alloc,
            suffix,
            expected_owner,
            body,
            content_type,
            .none,
        );
    }

    pub fn replaceBytesIfOwnedWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
        body: []const u8,
        content_type: []const u8,
        cancellation: CancellationToken,
    ) !bool {
        return self.replaceReservation(alloc, suffix, .{ .owner = expected_owner }, body, content_type, cancellation);
    }

    const ReservationCondition = union(enum) { owner: []const u8, vacant };

    fn replaceReservation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        condition: ReservationCondition,
        body: []const u8,
        content_type: []const u8,
        cancellation: CancellationToken,
    ) !bool {
        try cancellation.check();
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        var current = self.client.getObject(self.bucket, key, .{
            .range = .{ .offset = 0, .length = max_backup_attempt_lease_bytes },
            .skip_metadata_probe = true,
            .max_response_bytes = max_backup_attempt_lease_bytes,
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        defer current.deinit(self.client.allocator);
        switch (condition) {
            .owner => |expected| if (!std.mem.eql(u8, reservationOwner(current.body), expected)) return false,
            .vacant => if (!isVacantReservation(current.body)) return false,
        }
        const revision = current.metadata.writeRevision() orelse
            return error.BackupReservationIdentityUnavailable;
        try cancellation.check();
        var result = self.client.compareAndPut(self.bucket, key, body, revision, .{
            .content_type = content_type,
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.FileNotFound, error.PreconditionFailed => return false,
            else => return err,
        };
        defer result.deinit(self.client.allocator);
        return true;
    }

    pub fn deleteSuffix(self: *RemoteBackupStore, alloc: std.mem.Allocator, suffix: []const u8) !void {
        return self.deleteSuffixWithCancellation(alloc, suffix, .none);
    }

    pub fn deleteSuffixWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        self.client.deleteObject(self.bucket, key, .{
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
    }

    pub fn deleteSuffixBudgeted(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        operation_budget: *usize,
    ) !void {
        return self.deleteSuffixBudgetedWithCancellation(
            alloc,
            suffix,
            operation_budget,
            .none,
        );
    }

    pub fn deleteSuffixBudgetedWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        operation_budget: *usize,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        if (operation_budget.* == 0) return error.BackupCleanupBudgetExceeded;
        operation_budget.* -= 1;
        try self.deleteSuffixWithCancellation(alloc, suffix, cancellation);
    }

    /// A single location-wide slot serializes cluster backup publication.
    pub const cluster_reservation_name = ".antfly-cluster-reservation";
    const vacant_prefix = "afbr-";
    const vacant_expiry = "\n1\n";
    pub const VacantReservation = [vacant_prefix.len + 32 + vacant_expiry.len]u8;

    // Some S3 stores ignore If-Match on DELETE. Keep the slot and change
    // its ETag on *every* release, so even a delayed acquire from an earlier
    // vacancy loses its conditional PUT. Older readers see an expired lease
    // with its own attempt ID and no journal.
    pub fn vacantReservation(self: *RemoteBackupStore) !VacantReservation {
        var nonce: [16]u8 = undefined;
        try self.io.randomSecure(&nonce);
        return vacant_prefix.* ++ std.fmt.bytesToHex(nonce, .lower) ++ vacant_expiry.*;
    }

    pub fn isVacantReservation(body: []const u8) bool {
        if (body.len != @sizeOf(VacantReservation) or !std.mem.startsWith(u8, body, vacant_prefix) or
            !std.mem.endsWith(u8, body, vacant_expiry)) return false;
        for (body[vacant_prefix.len..][0..32]) |byte| switch (byte) {
            '0'...'9', 'a'...'f' => {},
            else => return false,
        };
        return true;
    }

    pub fn reserveClusterSlot(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        body: []const u8,
        cancellation: CancellationToken,
    ) !void {
        self.writeBytesIfAbsentWithCancellation(alloc, cluster_reservation_name, body, "text/plain", cancellation) catch |err| switch (err) {
            error.BackupAlreadyExists => {
                if (!try self.replaceReservation(alloc, cluster_reservation_name, .vacant, body, "text/plain", cancellation))
                    return error.BackupAlreadyExists;
            },
            else => return err,
        };
    }

    /// Replace the observed owner's lease with a fresh vacancy. A failed
    /// precondition leaves the new owner in control.
    pub fn releaseReservationIfOwned(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
    ) !bool {
        return self.releaseReservationIfOwnedWithCancellation(alloc, suffix, expected_owner, .none);
    }

    pub fn releaseReservationIfOwnedWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
        cancellation: CancellationToken,
    ) !bool {
        try cancellation.check();
        const vacant = try self.vacantReservation();
        return self.replaceBytesIfOwnedWithCancellation(alloc, suffix, expected_owner, &vacant, "text/plain", cancellation);
    }

    pub fn suffixOwnerMatches(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
    ) !?bool {
        return self.suffixOwnerMatchesWithCancellation(
            alloc,
            suffix,
            expected_owner,
            .none,
        );
    }

    pub fn suffixOwnerMatchesWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
        cancellation: CancellationToken,
    ) !?bool {
        try cancellation.check();
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        var result = self.client.getObject(self.bucket, key, .{
            .range = .{ .offset = 0, .length = max_backup_attempt_lease_bytes },
            .skip_metadata_probe = true,
            .max_response_bytes = max_backup_attempt_lease_bytes,
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer result.deinit(self.client.allocator);
        if (std.mem.eql(u8, suffix, cluster_reservation_name) and isVacantReservation(result.body)) return null;
        return std.mem.eql(u8, reservationOwner(result.body), expected_owner);
    }

    /// Atomically retire an expired lease and return its owner. The provider revision
    /// protects a concurrent heartbeat or replacement from stale cleanup.
    pub fn takeExpiredReservation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        now_unix_ns: u64,
        expected_owner: ?[]const u8,
        cancellation: CancellationToken,
    ) !?[]u8 {
        try cancellation.check();
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        var current = self.client.getObject(self.bucket, key, .{
            .range = .{ .offset = 0, .length = max_backup_attempt_lease_bytes },
            .skip_metadata_probe = true,
            .cancellation = objectCancellationToken(cancellation),
            .max_response_bytes = max_backup_attempt_lease_bytes,
        }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer current.deinit(self.client.allocator);
        if (isVacantReservation(current.body)) return null;
        const lease = parseClusterBackupReservationLease(current.body) catch
            return null;
        if (expected_owner) |owner| {
            if (!std.mem.eql(u8, lease.attempt_id, owner)) return null;
        }
        if (!clusterBackupLeaseReclaimable(
            lease.expires_at_unix_ns,
            now_unix_ns,
        ))
            return null;
        const revision = current.metadata.writeRevision() orelse
            return error.BackupReservationIdentityUnavailable;
        const owned_attempt_id = try alloc.dupe(u8, lease.attempt_id);
        errdefer alloc.free(owned_attempt_id);
        try cancellation.check();
        const vacant = try self.vacantReservation();
        var released = self.client.compareAndPut(self.bucket, key, &vacant, revision, .{
            .content_type = "text/plain",
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.FileNotFound, error.PreconditionFailed => {
                alloc.free(owned_attempt_id);
                return null;
            },
            else => return err,
        };
        defer released.deinit(self.client.allocator);
        return owned_attempt_id;
    }

    /// Atomically replaces an expired lease, or fills an absent lease slot,
    /// with a durable cleanup owner. Unlike deletion, the replacement keeps
    /// delayed writers fenced until exact cleanup has completed.
    pub fn claimExpiredLeaseWithFence(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
        cleanup_owner: []const u8,
        legacy_cleanup_owner: ?[]const u8,
        now_unix_ns: u64,
        replacement: []const u8,
    ) !BackupLeaseFenceClaim {
        return self.claimExpiredLeaseWithFenceAndCancellation(
            alloc,
            suffix,
            expected_owner,
            cleanup_owner,
            legacy_cleanup_owner,
            now_unix_ns,
            replacement,
            .none,
        );
    }

    pub fn claimExpiredLeaseWithFenceAndCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        expected_owner: []const u8,
        cleanup_owner: []const u8,
        legacy_cleanup_owner: ?[]const u8,
        now_unix_ns: u64,
        replacement: []const u8,
        cancellation: CancellationToken,
    ) !BackupLeaseFenceClaim {
        try cancellation.check();
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        var current = self.client.getObject(self.bucket, key, .{
            .range = .{ .offset = 0, .length = max_backup_attempt_lease_bytes },
            .skip_metadata_probe = true,
            .max_response_bytes = max_backup_attempt_lease_bytes,
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.FileNotFound => {
                try cancellation.check();
                var created = self.client.compareAndPut(self.bucket, key, replacement, null, .{
                    .content_type = "text/plain",
                    .cancellation = objectCancellationToken(cancellation),
                }) catch |put_err| switch (put_err) {
                    error.PreconditionFailed => return .active,
                    else => return put_err,
                };
                created.deinit(self.client.allocator);
                return .claimed;
            },
            else => return err,
        };
        defer current.deinit(self.client.allocator);
        // The transport can probe disconnection. A conditional mutation
        // also needs the caller's fallible ownership checkpoint after GET.
        try cancellation.check();
        const lease = parseClusterBackupReservationLease(current.body) catch return .active;
        if (std.mem.eql(u8, lease.attempt_id, cleanup_owner)) return .claimed;
        const migrating = if (legacy_cleanup_owner) |legacy| std.mem.eql(u8, lease.attempt_id, legacy) else false;
        const vacant = std.mem.eql(u8, suffix, cluster_reservation_name) and isVacantReservation(current.body);
        if (!migrating and !vacant and (!std.mem.eql(u8, lease.attempt_id, expected_owner) or
            !clusterBackupLeaseReclaimable(lease.expires_at_unix_ns, now_unix_ns)))
            return .active;
        const revision = current.metadata.writeRevision() orelse
            return error.BackupReservationIdentityUnavailable;
        try cancellation.check();
        var replaced = self.client.compareAndPut(self.bucket, key, replacement, revision, .{
            .content_type = "text/plain",
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            error.FileNotFound, error.PreconditionFailed => return .active,
            else => return err,
        };
        replaced.deinit(self.client.allocator);
        return .claimed;
    }

    pub fn deletePrefix(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        operation_budget: *usize,
    ) !void {
        return self.deletePrefixWithCancellation(
            alloc,
            suffix,
            operation_budget,
            .none,
        );
    }

    pub fn deletePrefixWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        operation_budget: *usize,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        const key_prefix = try self.keyPrefixAlloc(alloc, suffix);
        defer alloc.free(key_prefix);
        // Delete in bounded pages. Restarting at the prefix after each batch
        // avoids continuation-token invalidation while the keyset is changing.
        while (true) {
            try cancellation.check();
            // Reserve one operation for the listing request and at least one
            // for forward progress deleting an object returned by that list.
            if (operation_budget.* < 2) return error.BackupCleanupBudgetExceeded;
            const page_size: u32 = @intCast(@min(operation_budget.* - 1, 1000));
            operation_budget.* -= 1;
            var listed = try self.client.listObjects(self.bucket, .{
                .prefix = key_prefix,
                .recursive = true,
                .max_keys = page_size,
                .cancellation = objectCancellationToken(cancellation),
            });
            defer listed.deinit(self.client.allocator);
            // Only the owner may run the lease checkpoint. Workers receive
            // the independent transport probe for their bounded batch.
            try cancellation.check();
            if (listed.entries.len == 0) return;
            for (listed.entries) |entry| if (!std.mem.startsWith(u8, entry.key, key_prefix))
                return error.InvalidBackupArtifactPath;
            const allowed = @min(listed.entries.len, operation_budget.*);
            var deletion: ObjectDeletion = .{ .store = self, .entries = listed.entries[0..allowed] };
            defer operation_budget.* -= deletion.attempted.load(.acquire);
            try object_storage.parallel.forEach(&deletion, .{
                .alloc = alloc,
                .io = if (self.client.vtable.supports_concurrent_requests) self.io else null,
                .count = allowed,
                .cancellation = objectCancellationToken(cancellation),
            });
            if (allowed < listed.entries.len) return error.BackupCleanupBudgetExceeded;
        }
    }

    const ObjectDeletion = struct {
        store: *RemoteBackupStore,
        entries: []const object_storage.ListEntry,
        attempted: std.atomic.Value(usize) = .init(0),

        pub fn run(self: *ObjectDeletion, index: usize, _: []u8, cancellation: ?object_storage.CancellationToken) !void {
            var dispatched = false;
            defer if (dispatched) {
                _ = self.attempted.fetchAdd(1, .monotonic);
            };
            self.store.client.deleteObjectTracked(self.store.bucket, self.entries[index].key, .{ .cancellation = cancellation }, &dispatched) catch |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            };
        }
    };

    pub fn writeFile(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        source_io: std.Io,
        suffix: []const u8,
        src_path: []const u8,
        content_type: []const u8,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        try self.ensureBucketWithCancellation(cancellation);
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        var result = try self.client.putFileWithIo(source_io, self.bucket, key, src_path, .{
            .content_type = content_type,
            .cancellation = objectCancellationToken(cancellation),
        });
        defer result.deinit(self.client.allocator);
    }

    pub fn readBytesAllocLimited(self: *RemoteBackupStore, alloc: std.mem.Allocator, suffix: []const u8, max_bytes: usize) ![]u8 {
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        return try self.readKeyBytesAllocLimited(alloc, key, max_bytes, .{});
    }

    pub fn readBytesAllocLimitedWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        max_bytes: usize,
        cancellation: CancellationToken,
    ) ![]u8 {
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        return try self.readKeyBytesAllocLimited(alloc, key, max_bytes, .{
            .cancellation = cancellation,
        });
    }

    pub fn readKeyBytesAllocLimited(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        key: []const u8,
        max_bytes: usize,
        options: BoundedReadOptions,
    ) ![]u8 {
        if (max_bytes == std.math.maxInt(usize)) return error.InvalidBackupManifestLimit;
        if (options.known_size) |size| {
            if (size > @as(u64, @intCast(max_bytes))) return error.BackupManifestTooLarge;
        }
        var result = self.client.getObject(self.bucket, key, .{
            // Fetch one sentinel byte beyond the accepted limit. The range is
            // authoritative for buffering even if provider metadata is stale.
            .range = .{ .offset = 0, .length = @intCast(max_bytes + 1) },
            .skip_metadata_probe = options.skip_metadata_probe,
            .if_match_etag = options.if_match_etag,
            .max_response_bytes = max_bytes + 1,
            .cancellation = objectCancellationToken(options.cancellation),
        }) catch |err| switch (err) {
            error.ResponseTooLarge => return error.BackupManifestTooLarge,
            error.PreconditionFailed => return error.SourceFileChanged,
            else => return err,
        };
        defer result.deinit(self.client.allocator);
        if (result.body.len > max_bytes) return error.BackupManifestTooLarge;
        return try alloc.dupe(u8, result.body);
    }

    pub fn validateArtifactAvailable(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        format: BackupFormat,
        integrity_mode: ArtifactIntegrityMode,
        shard: *const ShardSnapshot,
    ) !void {
        switch (format) {
            .portable => {
                const key = try self.keyAlloc(alloc, shard.snapshot_path);
                defer alloc.free(key);
                var metadata = try self.client.statObject(self.bucket, key);
                defer metadata.deinit(self.client.allocator);
                if (metadata.content_length == 0)
                    return error.BackupArtifactMissing;
                if (integrity_mode == .declared and
                    metadata.content_length != shard.artifact_size_bytes)
                {
                    return error.BackupArtifactIntegrityMismatch;
                }
            },
            .native => {
                const key_prefix = try self.keyPrefixAlloc(alloc, shard.snapshot_path);
                defer alloc.free(key_prefix);
                var listed = try self.client.listObjects(self.bucket, .{
                    .prefix = key_prefix,
                    .recursive = true,
                    .max_keys = 1,
                });
                defer listed.deinit(self.client.allocator);
                if (listed.entries.len == 0 or
                    !std.mem.startsWith(u8, listed.entries[0].key, key_prefix))
                {
                    return error.BackupArtifactMissing;
                }
            },
        }
    }

    pub fn hashObjectVersion(
        self: *RemoteBackupStore,
        _: std.mem.Allocator,
        key: []const u8,
        size: u64,
        etag: []const u8,
        hasher: *std.crypto.hash.sha2.Sha256,
    ) !void {
        return self.hashObjectVersionCancellable(key, size, etag, hasher, .none);
    }

    pub fn hashObjectVersionCancellable(
        self: *RemoteBackupStore,
        key: []const u8,
        size: u64,
        etag: []const u8,
        hasher: *std.crypto.hash.sha2.Sha256,
        cancellation: CancellationToken,
    ) !void {
        var tree: ObjectHasher = .{ .store = self, .hasher = hasher, .cancellation = cancellation };
        try tree.addObject(null, key, size, etag, null);
        try tree.flush();
    }

    /// Hashes object bodies in the order they are added while fetching several
    /// ranges at a time. Added strings must stay valid until `flush`.
    const ObjectHasher = struct {
        store: *RemoteBackupStore,
        hasher: *std.crypto.hash.sha2.Sha256,
        /// Also receives the bytes, to write a verified copy.
        copy: ?struct { io: std.Io, file: std.Io.File } = null,
        cancellation: CancellationToken = .none,
        sink: ?NativeTreeSink = null,
        reads: [32]object_storage.ordered_reads.Read = undefined,
        /// The first range contributes the tree header. Later batches retain
        /// the same path and destination for ordered capture and spooling.
        outputs: [32]Output = undefined,
        len: usize = 0,
        queued_bytes: u64 = 0,

        const Output = struct { path: ?[]const u8, size: u64, capture: ?[]u8 };

        fn addObject(self: *ObjectHasher, path: ?[]const u8, key: []const u8, size: u64, etag: []const u8, capture: ?[]u8) !void {
            var offset: u64 = 0;
            // A zero-length file still contributes its header and sink event.
            while (true) {
                const length = @min(size - offset, backup_integrity_read_chunk_bytes);
                // A worker may call consume. Return to the owner for a lease
                // checkpoint between bounded windows of ordered reads.
                if (self.len == self.reads.len or self.queued_bytes + length > object_storage.transfer.memory_budget)
                    try self.flush();
                self.queued_bytes += length;
                self.reads[self.len] = .{ .key = key, .etag = etag, .offset = offset, .length = length };
                self.outputs[self.len] = .{ .path = path, .size = size, .capture = capture };
                self.len += 1;
                offset += length;
                if (offset == size) break;
            }
        }

        fn flush(self: *ObjectHasher) !void {
            defer {
                self.len = 0;
                self.queued_bytes = 0;
            }
            try self.cancellation.check();
            object_storage.ordered_reads.forEach(&self.store.client, self.store.bucket, self.reads[0..self.len], objectCancellationToken(self.cancellation), self) catch |err| switch (err) {
                error.PreconditionFailed, error.ShortObjectRead => return error.SourceFileChanged,
                else => return err,
            };
            try self.cancellation.check();
        }

        pub fn consume(self: *ObjectHasher, index: usize, body: []const u8) !void {
            const output = self.outputs[index];
            const offset = self.reads[index].offset;
            if (offset == 0) if (output.path) |path| {
                hashArtifactBytes(self.hasher, path);
                hashArtifactU64(self.hasher, output.size);
            };
            self.hasher.update(body);
            if (output.capture) |bytes| @memcpy(bytes[@intCast(offset)..][0..body.len], body);
            if (self.sink) |sink| try sink.write(sink.ptr, output.path.?, output.size, offset, body);
            if (self.copy) |copy| try copy.file.writePositionalAll(copy.io, body, offset);
        }
    };

    pub fn verifyPortableArtifactIntegrity(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        shard: *const ShardSnapshot,
    ) !void {
        return self.verifyPortableArtifactIntegrityWithIdentity(
            alloc,
            shard,
            null,
        );
    }

    pub fn verifyPortableArtifactIntegrityWithIdentity(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        shard: *const ShardSnapshot,
        identity_hasher: ?*std.crypto.hash.sha2.Sha256,
    ) !void {
        return self.verifyPortableArtifactIntegrityWithIdentityAndCancellation(alloc, shard, identity_hasher, .none);
    }

    pub fn verifyPortableArtifactIntegrityWithIdentityAndCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        shard: *const ShardSnapshot,
        identity_hasher: ?*std.crypto.hash.sha2.Sha256,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        const key = try self.keyAlloc(alloc, shard.snapshot_path);
        defer alloc.free(key);
        var metadata = try self.client.statObjectWithOptions(self.bucket, key, .{
            .cancellation = objectCancellationToken(cancellation),
        });
        defer metadata.deinit(self.client.allocator);
        try cancellation.check();
        if (metadata.content_length != shard.artifact_size_bytes)
            return error.BackupArtifactIntegrityMismatch;
        const etag = metadata.etag orelse return error.RestoreArtifactIdentityMissing;
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        try self.hashObjectVersionCancellable(key, metadata.content_length, etag, &hasher, cancellation);
        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
        hasher.final(&digest);
        const hex = std.fmt.bytesToHex(digest, .lower);
        if (!std.mem.eql(u8, &hex, shard.artifact_sha256))
            return error.BackupArtifactIntegrityMismatch;
        try cancellation.check();
        if (identity_hasher) |identity| {
            hashArtifactBytes(identity, key);
            hashArtifactU64(identity, metadata.content_length);
            hashArtifactBytes(identity, etag);
        }
    }

    const RemoteNativeArtifactScan = struct {
        file_count: u64,
        total_size: u64,
    };

    /// Scan a native artifact in provider key order without retaining its
    /// object set. The first pass obtains the file count required by the
    /// stable v1 tree-hash envelope; the second pass streams payload bytes.
    /// Strict key progress rejects unordered/repeated pages, while the page
    /// ceiling also bounds pathological empty-page token chains.
    pub fn scanNativeArtifact(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        key_prefix: []const u8,
        hasher: ?*std.crypto.hash.sha2.Sha256,
        identity_hasher: ?*std.crypto.hash.sha2.Sha256,
        capture: ?*NativeManifestCapture,
        sink: ?NativeTreeSink,
        cancellation: CancellationToken,
    ) !RemoteNativeArtifactScan {
        var file_count: u64 = 0;
        var total_size: u64 = 0;
        var continuation_token: ?[]u8 = null;
        defer if (continuation_token) |value| alloc.free(value);
        var previous_page_last_key: ?[]u8 = null;
        defer if (previous_page_last_key) |value| alloc.free(value);
        var page_count: usize = 0;

        while (true) {
            try cancellation.check();
            if (page_count == backup_integrity_max_native_list_pages)
                return error.BackupArtifactTooLarge;
            page_count += 1;

            var listed = try self.client.listObjects(self.bucket, .{
                .prefix = key_prefix,
                .recursive = true,
                .max_keys = 1000,
                .continuation_token = continuation_token,
                .cancellation = objectCancellationToken(cancellation),
            });
            defer listed.deinit(self.client.allocator);
            try cancellation.check();
            var etags = std.heap.ArenaAllocator.init(alloc);
            defer etags.deinit();
            var bodies: ?ObjectHasher = if (hasher) |stream| .{ .store = self, .hasher = stream, .sink = sink, .cancellation = cancellation } else null;

            var previous_key: ?[]const u8 = previous_page_last_key;
            var page_last_key: ?[]const u8 = null;
            for (listed.entries) |entry| {
                try cancellation.check();
                if (!std.mem.startsWith(u8, entry.key, key_prefix))
                    return error.InvalidBackupArtifactPath;
                if (previous_key) |value| {
                    if (std.mem.order(u8, value, entry.key) != .lt)
                        return error.InvalidContinuationToken;
                }
                previous_key = entry.key;
                page_last_key = entry.key;

                const relative_path = entry.key[key_prefix.len..];
                if (relative_path.len == 0) continue;
                try validateArtifactRelativePath(relative_path);
                if (file_count == backup_integrity_max_native_files)
                    return error.BackupArtifactTooLarge;
                file_count += 1;
                total_size = std.math.add(u64, total_size, entry.size) catch
                    return error.BackupArtifactTooLarge;

                if (hasher != null or identity_hasher != null) {
                    const etag = if (entry.etag) |value|
                        value
                    else blk: {
                        var metadata = try self.client.statObjectWithOptions(self.bucket, entry.key, .{
                            .cancellation = objectCancellationToken(cancellation),
                        });
                        defer metadata.deinit(self.client.allocator);
                        try cancellation.check();
                        if (metadata.content_length != entry.size)
                            return error.SourceFileChanged;
                        break :blk try etags.allocator().dupe(
                            u8,
                            metadata.etag orelse
                                return error.RestoreArtifactIdentityMissing,
                        );
                    };
                    if (identity_hasher) |identity| {
                        hashArtifactBytes(identity, relative_path);
                        hashArtifactU64(identity, entry.size);
                        hashArtifactBytes(identity, etag);
                    }
                    if (bodies) |*stream| {
                        const captured = if (capture) |witness| try witness.reserve(alloc, relative_path, entry.size) else null;
                        try stream.addObject(relative_path, entry.key, entry.size, etag, captured);
                    }
                }
            }
            if (bodies) |*stream| try stream.flush();

            if (page_last_key) |value| {
                const owned = try alloc.dupe(u8, value);
                if (previous_page_last_key) |previous| alloc.free(previous);
                previous_page_last_key = owned;
            }

            const next = if (listed.next_continuation_token) |value|
                try alloc.dupe(u8, value)
            else
                null;
            errdefer if (next) |value| alloc.free(value);
            if (continuation_token != null and next != null and
                std.mem.eql(u8, continuation_token.?, next.?))
            {
                return error.InvalidContinuationToken;
            }
            if (continuation_token) |value| alloc.free(value);
            continuation_token = next;
            if (continuation_token == null) break;
        }
        try cancellation.check();
        return .{ .file_count = file_count, .total_size = total_size };
    }

    pub fn verifyNativeArtifactIntegrity(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        shard: *const ShardSnapshot,
    ) !void {
        return self.verifyNativeArtifactIntegrityWithIdentity(
            alloc,
            shard,
            null,
        );
    }

    pub fn verifyNativeArtifactIntegrityWithIdentity(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        shard: *const ShardSnapshot,
        identity_hasher: ?*std.crypto.hash.sha2.Sha256,
    ) !void {
        return self.verifyNativeArtifactIntegrityWithIdentityAndCancellation(alloc, shard, identity_hasher, .none);
    }

    pub fn verifyNativeArtifactIntegrityWithIdentityAndCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        shard: *const ShardSnapshot,
        identity_hasher: ?*std.crypto.hash.sha2.Sha256,
        cancellation: CancellationToken,
    ) !void {
        return self.verifyNativeArtifactCapturing(alloc, shard, identity_hasher, null, null, cancellation);
    }

    fn verifyNativeArtifactCapturing(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        shard: *const ShardSnapshot,
        identity_hasher: ?*std.crypto.hash.sha2.Sha256,
        capture: ?*NativeManifestCapture,
        sink: ?NativeTreeSink,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        const key_prefix = try self.keyPrefixAlloc(alloc, shard.snapshot_path);
        defer alloc.free(key_prefix);

        const counted = try self.scanNativeArtifact(alloc, key_prefix, null, null, null, null, cancellation);
        if (counted.file_count == 0) return error.BackupArtifactMissing;
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hasher.update("antfly-native-backup-tree-v1");
        hashArtifactU64(&hasher, counted.file_count);
        // Preserve the caller's prefix if the body, digest or owner fails.
        var pending_identity = if (identity_hasher) |identity| identity.* else undefined;
        const streamed = try self.scanNativeArtifact(
            alloc,
            key_prefix,
            &hasher,
            if (identity_hasher != null) &pending_identity else null,
            capture,
            sink,
            cancellation,
        );
        if (streamed.file_count != counted.file_count)
            return error.SourceFileChanged;
        hashArtifactU64(&hasher, streamed.total_size);
        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
        hasher.final(&digest);
        const hex = std.fmt.bytesToHex(digest, .lower);
        if (streamed.total_size != shard.artifact_size_bytes or
            !std.mem.eql(u8, &hex, shard.artifact_sha256))
        {
            return error.BackupArtifactIntegrityMismatch;
        }
        try cancellation.check();
        if (identity_hasher) |identity| {
            hashArtifactU64(&pending_identity, streamed.file_count);
            identity.* = pending_identity;
        }
    }

    pub fn verifyArtifactIntegrity(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        format: BackupFormat,
        shard: *const ShardSnapshot,
    ) !void {
        if (!isLowerSha256Hex(shard.artifact_sha256))
            return error.BackupIntegrityMissing;
        return switch (format) {
            .portable => self.verifyPortableArtifactIntegrity(alloc, shard),
            .native => self.verifyNativeArtifactIntegrity(alloc, shard),
        };
    }

    pub fn readFile(self: *RemoteBackupStore, alloc: std.mem.Allocator, destination_io: std.Io, suffix: []const u8, dest_path: []const u8) !void {
        return self.readFileWithCancellation(alloc, destination_io, suffix, dest_path, .none);
    }

    fn readFileWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        destination_io: std.Io,
        suffix: []const u8,
        dest_path: []const u8,
        cancellation: CancellationToken,
    ) !void {
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        try self.client.getFileWithIo(destination_io, self.bucket, key, dest_path, .{
            .cancellation = objectCancellationToken(cancellation),
        });
        // Only the owner can run a fallible checkpoint after the transport drains.
        try cancellation.check();
    }

    pub fn copyFileVerified(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        destination_io: std.Io,
        suffix: []const u8,
        destination_path: []const u8,
        expected_size: u64,
        expected_sha256: []const u8,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        // The digest covers a body that fits in one response, so neither its
        // size nor its version needs a request of its own.
        if (expected_size > 0 and expected_size <= backup_integrity_read_chunk_bytes)
            return self.copySmallFileVerified(destination_io, key, destination_path, @intCast(expected_size), expected_sha256, cancellation);
        var metadata = try self.client.statObjectWithOptions(self.bucket, key, .{
            .cancellation = objectCancellationToken(cancellation),
        });
        defer metadata.deinit(self.client.allocator);
        try cancellation.check();
        if (metadata.content_length != expected_size)
            return error.BackupArtifactIntegrityMismatch;
        const etag = metadata.etag orelse return error.RestoreArtifactIdentityMissing;
        var download = try VerifiedDownload.init(destination_io, destination_path, cancellation);
        defer download.deinit();
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        var stream: ObjectHasher = .{
            .store = self,
            .hasher = &hasher,
            .copy = .{ .io = destination_io, .file = download.staged.file },
            .cancellation = cancellation,
        };
        try stream.addObject(null, key, expected_size, etag, null);
        try stream.flush();
        try verifyCopyHash(&hasher, expected_sha256);
        try download.publish();
    }

    fn copySmallFileVerified(
        self: *RemoteBackupStore,
        destination_io: std.Io,
        key: []const u8,
        destination_path: []const u8,
        expected_size: usize,
        expected_sha256: []const u8,
        cancellation: CancellationToken,
    ) !void {
        // One more byte than expected shows that the object is too large.
        var object = self.client.getObject(self.bucket, key, .{
            .range = .{ .offset = 0, .length = expected_size + 1 },
            .skip_metadata_probe = true,
            .max_response_bytes = expected_size + 1,
            .cancellation = objectCancellationToken(cancellation),
        }) catch |err| switch (err) {
            // An empty object has no such range.
            error.InvalidRange => return error.BackupArtifactIntegrityMismatch,
            else => return err,
        };
        defer object.deinit(self.client.allocator);
        try cancellation.check();
        if (object.body.len != expected_size) return error.BackupArtifactIntegrityMismatch;
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hasher.update(object.body);
        try verifyCopyHash(&hasher, expected_sha256);
        var download = try VerifiedDownload.init(destination_io, destination_path, cancellation);
        defer download.deinit();
        try download.staged.file.writePositionalAll(destination_io, object.body, 0);
        try download.publish();
    }

    /// Both page methods return provider memory. Release the result with
    /// self.client.allocator even when the key prefix used request scratch.
    pub fn listObjectsPage(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        suffix: []const u8,
        recursive: bool,
        max_keys: u32,
        start_after: ?[]const u8,
        continuation_token: ?[]const u8,
    ) !object_storage.ListResult {
        var key_prefix = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key_prefix);
        if (!recursive and key_prefix.len > 0 and !std.mem.endsWith(u8, key_prefix, "/")) {
            const with_slash = try std.fmt.allocPrint(alloc, "{s}/", .{key_prefix});
            alloc.free(key_prefix);
            key_prefix = with_slash;
        }
        return try self.client.listObjects(self.bucket, .{
            .prefix = key_prefix,
            .recursive = recursive,
            .max_keys = max_keys,
            .start_after = start_after,
            .continuation_token = continuation_token,
        });
    }

    pub fn listTopLevelObjectsPage(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        start_after: ?[]const u8,
        continuation_token: ?[]const u8,
    ) !object_storage.ListResult {
        return try self.listObjectsPage(alloc, "", false, 1000, start_after, continuation_token);
    }

    pub fn uploadSource(self: *RemoteBackupStore, alloc: std.mem.Allocator, suffix: []const u8, source: UploadSource, content_type: []const u8, cancellation: CancellationToken) !void {
        try cancellation.check();
        try self.ensureBucketWithCancellation(cancellation);
        const key = try self.keyAlloc(alloc, suffix);
        defer alloc.free(key);
        var result = try self.client.putSource(self.bucket, key, source, .{
            .content_type = content_type,
            .cancellation = objectCancellationToken(cancellation),
        });
        defer result.deinit(self.client.allocator);
    }

    pub fn uploadDirectoryRecursive(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        source_io: std.Io,
        src_path: []const u8,
        dest_suffix: []const u8,
        cancellation: CancellationToken,
    ) !void {
        try cancellation.check();
        try self.ensureBucketWithCancellation(cancellation);

        const io = source_io;

        var src_dir = try std.Io.Dir.cwd().openDir(io, src_path, .{ .iterate = true });
        defer src_dir.close(io);

        var walker = try src_dir.walk(alloc);
        defer walker.deinit();

        var files: DirectoryTransfer = .{
            .store = self,
            .io = io,
            .direction = .upload,
            .owner = cancellation,
            .arena = .init(alloc),
        };
        defer files.arena.deinit();
        while (try walker.next(io)) |entry| {
            try cancellation.check();
            if (entry.kind != .file) {
                if (entry.kind == .directory) continue;
                return error.UnsupportedBackupArtifact;
            }

            const stat = try entry.dir.statFile(io, entry.basename, .{});
            const arena = try files.reserve(object_storage.transfer.uploadMemory(stat.size));
            try files.pending.append(arena, .{
                .path = try std.fmt.allocPrint(arena, "{s}/{s}", .{ src_path, entry.path }),
                .key = try self.keyAlloc(arena, try joinPathAlloc(arena, dest_suffix, entry.path)),
            });
        }
        try files.flush();
    }

    /// Transfers the files of one directory, several at a time, within the
    /// memory budget of a single large transfer.
    const DirectoryTransfer = struct {
        store: *RemoteBackupStore,
        /// Owns only the local files.
        io: std.Io,
        direction: enum { upload, download },
        /// Checkpoints run only before dispatch and after every worker drains.
        owner: CancellationToken,
        /// Holds the pending files.
        arena: std.heap.ArenaAllocator,
        pending: std.ArrayList(File) = .empty,
        memory: u64 = 0,

        const File = struct { path: []const u8, key: []const u8, size: u64 = 0, etag: ?[]const u8 = null };
        const max_pending = 256;

        /// Makes room for a file that needs this much memory, and returns the
        /// allocator for its entry.
        fn reserve(self: *DirectoryTransfer, memory: u64) !std.mem.Allocator {
            if (self.pending.items.len == max_pending or self.memory + memory > object_storage.transfer.memory_budget) try self.flush();
            self.memory += memory;
            return self.arena.allocator();
        }

        fn flush(self: *DirectoryTransfer) !void {
            try self.owner.check();
            try object_storage.parallel.forEach(self, .{
                .alloc = self.store.client.allocator,
                .io = self.store.client.fanOutIo(),
                .count = self.pending.items.len,
                .cancellation = objectCancellationToken(self.owner),
            });
            try self.owner.check();
            self.pending = .empty;
            self.memory = 0;
            _ = self.arena.reset(.retain_capacity);
        }

        pub fn run(self: *DirectoryTransfer, index: usize, _: []u8, cancellation: ?object_storage.CancellationToken) !void {
            const file = self.pending.items[index];
            const client = &self.store.client;
            if (cancellation) |token| try token.check();
            switch (self.direction) {
                .upload => {
                    var result = try client.putFileWithIo(self.io, self.store.bucket, file.key, file.path, .{
                        .content_type = "application/octet-stream",
                        .cancellation = cancellation,
                    });
                    result.deinit(client.allocator);
                },
                .download => if (file.etag) |etag|
                    try client.getFileVersionWithIo(self.io, self.store.bucket, file.key, file.path, file.size, etag, cancellation)
                else
                    try client.getFileWithIo(self.io, self.store.bucket, file.key, file.path, .{ .cancellation = cancellation }),
            }
        }
    };

    pub fn downloadDirectoryRecursive(self: *RemoteBackupStore, alloc: std.mem.Allocator, src_suffix: []const u8, dest_path: []const u8) !void {
        var io_impl = std.Io.Threaded.init(alloc, .{});
        defer io_impl.deinit();
        return try self.downloadDirectoryRecursiveWithPageSizeAndCancellation(alloc, io_impl.io(), src_suffix, dest_path, 1000, .none);
    }

    pub fn downloadDirectoryRecursiveWithCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        destination_io: std.Io,
        src_suffix: []const u8,
        dest_path: []const u8,
        cancellation: CancellationToken,
    ) !void {
        return try self.downloadDirectoryRecursiveWithPageSizeAndCancellation(
            alloc,
            destination_io,
            src_suffix,
            dest_path,
            1000,
            cancellation,
        );
    }

    pub fn downloadDirectoryRecursiveWithPageSize(self: *RemoteBackupStore, alloc: std.mem.Allocator, src_suffix: []const u8, dest_path: []const u8, page_size: u32) !void {
        var io_impl = std.Io.Threaded.init(alloc, .{});
        defer io_impl.deinit();
        return try self.downloadDirectoryRecursiveWithPageSizeAndCancellation(alloc, io_impl.io(), src_suffix, dest_path, page_size, .none);
    }

    pub fn downloadDirectoryRecursiveWithPageSizeAndCancellation(
        self: *RemoteBackupStore,
        alloc: std.mem.Allocator,
        destination_io: std.Io,
        src_suffix: []const u8,
        dest_path: []const u8,
        page_size: u32,
        cancellation: CancellationToken,
    ) !void {
        if (page_size == 0) return error.InvalidPageSize;
        try cancellation.check();
        const object_cancellation = objectCancellationToken(cancellation);
        const base_key = try self.keyAlloc(alloc, src_suffix);
        defer alloc.free(base_key);
        const key_prefix = if (base_key.len == 0)
            try alloc.alloc(u8, 0)
        else
            try std.fmt.allocPrint(alloc, "{s}/", .{base_key});
        defer alloc.free(key_prefix);

        // The native walker runs owner checks synchronously. Preserve a
        // fallible checkpoint even when the caller has no asynchronous probe.
        if (try self.client.getPrefixWithControl(destination_io, self.bucket, key_prefix, dest_path, .{
            .cancellation = object_cancellation,
            .owner = if (cancellation.check_fn != null) .{
                .ptr = &cancellation,
                .check_fn = struct {
                    fn check(raw: *const anyopaque) !void {
                        const token: *const CancellationToken = @ptrCast(@alignCast(raw));
                        try token.check();
                    }
                }.check,
            } else null,
        })) |downloaded| {
            if (downloaded == 0) return error.FileNotFound;
            return;
        }

        var files: DirectoryTransfer = .{
            .store = self,
            .io = destination_io,
            .direction = .download,
            .owner = cancellation,
            .arena = .init(alloc),
        };
        defer files.arena.deinit();
        var found = false;
        var continuation_token: ?[]u8 = null;
        defer if (continuation_token) |token| alloc.free(token);
        while (true) {
            try cancellation.check();
            var listed = try self.client.listObjects(self.bucket, .{
                .prefix = key_prefix,
                .recursive = true,
                .max_keys = page_size,
                .continuation_token = continuation_token,
                .cancellation = object_cancellation,
            });
            defer listed.deinit(self.client.allocator);
            try cancellation.check();
            var next_token = if (listed.next_continuation_token) |token| try alloc.dupe(u8, token) else null;
            errdefer if (next_token) |token| alloc.free(token);

            for (listed.entries) |entry| {
                try cancellation.check();
                if (!std.mem.startsWith(u8, entry.key, key_prefix)) return error.InvalidBackupArtifactPath;
                const rel = entry.key[key_prefix.len..];
                if (rel.len == 0) continue;
                try validateArtifactRelativePath(rel);
                const arena = try files.reserve(object_storage.transfer.downloadMemory(entry.size));
                try files.pending.append(arena, .{
                    .path = try std.fmt.allocPrint(arena, "{s}/{s}", .{ dest_path, rel }),
                    .key = entry.key,
                    .size = entry.size,
                    .etag = entry.etag,
                });
                found = true;
            }
            // Pending files borrow from this page.
            try files.flush();

            if (continuation_token != null and next_token != null and std.mem.eql(u8, continuation_token.?, next_token.?)) {
                return error.InvalidContinuationToken;
            }
            if (continuation_token) |token| alloc.free(token);
            continuation_token = next_token;
            next_token = null;
            if (continuation_token == null) break;
        }
        if (!found) return error.FileNotFound;
    }
};

pub fn gcsConfigForConnection(
    alloc: std.mem.Allocator,
    external: common_config.Config.ExternalIoConnectionConfig,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !object_storage.Gcs.JsonApiConfig {
    return object_storage.Gcs.clientConfigForCredentialsAlloc(
        alloc,
        external.gcs_credentials,
        external.project_id,
        external.endpoint,
        external.upload_endpoint,
        network_io,
        filesystem_io,
    );
}

pub fn azureConfigForConnection(
    alloc: std.mem.Allocator,
    external: common_config.Config.ExternalIoConnectionConfig,
    bucket: ?[]const u8,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !object_storage.Azure.Config {
    return object_storage.Azure.configAlloc(
        alloc,
        external.azure_credentials,
        external.account,
        external.endpoint,
        bucket,
        network_io,
        filesystem_io,
    );
}

pub const S3SecretOverrides = struct {
    endpoint: ?[]u8 = null,
    access_key_id: ?[]u8 = null,
    secret_access_key: ?[]u8 = null,
    session_token: ?[]u8 = null,
    region: ?[]u8 = null,

    pub fn deinit(self: *S3SecretOverrides, alloc: std.mem.Allocator) void {
        if (self.endpoint) |value| alloc.free(value);
        if (self.access_key_id) |value| alloc.free(value);
        if (self.secret_access_key) |value| alloc.free(value);
        if (self.session_token) |value| alloc.free(value);
        if (self.region) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub fn loadS3SecretOverrides(alloc: std.mem.Allocator, secret_store: ?*common_secrets.FileStore) !S3SecretOverrides {
    const store = secret_store orelse return .{};
    return .{
        .endpoint = try firstStoredSecretOwned(alloc, store, &.{ "aws.endpoint_url", "AWS_ENDPOINT_URL" }),
        .access_key_id = try firstStoredSecretOwned(alloc, store, &.{ "aws.access_key_id", "AWS_ACCESS_KEY_ID" }),
        .secret_access_key = try firstStoredSecretOwned(alloc, store, &.{ "aws.secret_access_key", "AWS_SECRET_ACCESS_KEY" }),
        .session_token = try firstStoredSecretOwned(alloc, store, &.{ "aws.session_token", "AWS_SESSION_TOKEN" }),
        .region = try firstStoredSecretOwned(alloc, store, &.{ "aws.region", "AWS_REGION" }),
    };
}

pub fn firstStoredSecretOwned(
    alloc: std.mem.Allocator,
    store: *common_secrets.FileStore,
    keys: []const []const u8,
) !?[]u8 {
    for (keys) |key| {
        if (try store.getOwned(alloc, key)) |value| return value;
    }
    return null;
}

pub const ClusterBackupReservationLease = struct {
    attempt_id: []const u8,
    expires_at_unix_ns: u64,
};

pub fn validateBackupLeaseOwner(owner: []const u8) !void {
    if (std.mem.startsWith(u8, owner, backup_cleanup_lease_owner_prefix)) {
        return validateBackupId(owner[backup_cleanup_lease_owner_prefix.len..]);
    }
    // Legacy cleanup owners used the public ID alphabet, so they are validated
    // as ordinary IDs. Special-casing that prefix would reject otherwise-valid
    // caller IDs such as the prefix itself and recreate the namespace bug this
    // compatibility path is intended to remove.
    return validateBackupId(owner);
}

pub fn reservationOwner(body: []const u8) []const u8 {
    const end = std.mem.indexOfScalar(u8, body, '\n') orelse body.len;
    return std.mem.trimEnd(u8, body[0..end], "\r");
}

pub fn parseClusterBackupReservationLease(body: []const u8) !ClusterBackupReservationLease {
    const newline = std.mem.indexOfScalar(u8, body, '\n') orelse
        return error.InvalidBackupRequest;
    const attempt_id = std.mem.trimEnd(u8, body[0..newline], "\r");
    try validateBackupLeaseOwner(attempt_id);
    const expiration_text = std.mem.trim(
        u8,
        body[newline + 1 ..],
        " \t\r\n",
    );
    if (expiration_text.len == 0) return error.InvalidBackupRequest;
    const expires_at_unix_ns = try std.fmt.parseInt(u64, expiration_text, 10);
    if (expires_at_unix_ns == 0) return error.InvalidBackupRequest;
    return .{
        .attempt_id = attempt_id,
        .expires_at_unix_ns = expires_at_unix_ns,
    };
}

pub fn clusterBackupLeaseReclaimable(
    expires_at_unix_ns: u64,
    now_unix_ns: u64,
) bool {
    const reclaim_after_unix_ns =
        expires_at_unix_ns +| backup_attempt_lease_clock_skew_allowance_ns;
    return now_unix_ns >= reclaim_after_unix_ns;
}

pub fn openBackupLocation(alloc: std.mem.Allocator, location: []const u8) !BackupLocation {
    return try openBackupLocationWithSecrets(alloc, location, null);
}

pub fn openBackupLocationWithSecrets(
    alloc: std.mem.Allocator,
    location: []const u8,
    secret_store: ?*common_secrets.FileStore,
) !BackupLocation {
    return try openBackupLocationWithOptions(alloc, location, .{ .secret_store = secret_store });
}

pub fn openBackupLocationWithOptions(
    alloc: std.mem.Allocator,
    location: []const u8,
    options: OpenOptions,
) !BackupLocation {
    if (std.mem.startsWith(u8, location, "file://")) {
        if (options.connection) |connection_id| {
            const external = try authorizedFilesystemConnection(
                options.node_config orelse return error.ConnectionConfigUnavailable,
                connection_id,
                options.required_capability,
            );
            return .{ .file = try resolveFilesystemLocationAlloc(alloc, external.root.?, location, options.filesystem_io) };
        }
        return .{ .file = try alloc.dupe(u8, try parseFileLocation(location)) };
    }
    if (std.mem.startsWith(u8, location, "s3://") or std.mem.startsWith(u8, location, "gs://") or std.mem.startsWith(u8, location, "gcs://") or remote_uri.azureLocation(location) != null) {
        return .{ .remote = try RemoteBackupStore.initRemoteUri(alloc, location, options) };
    }
    return error.UnsupportedBackupLocation;
}

pub fn parseFileLocation(location: []const u8) ![]const u8 {
    if (!std.mem.startsWith(u8, location, "file://")) return error.UnsupportedBackupLocation;
    const path = location["file://".len..];
    if (path.len == 0 or path[0] != '/') return error.InvalidBackupLocation;
    return path;
}

pub fn validateBackupId(value: []const u8) !void {
    if (value.len == 0 or value.len > 128) return error.InvalidBackupId;
    for (value) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.') return error.InvalidBackupId;
    }
    if (std.mem.eql(u8, value, ".") or std.mem.eql(u8, value, "..")) return error.InvalidBackupId;
}

pub fn ensureManifestSize(encoded: []const u8, max_bytes: usize) !void {
    if (encoded.len > max_bytes) return error.BackupManifestTooLarge;
}

pub const validateArtifactRelativePath = @import("backup_contract.zig").validateArtifactRelativePath;

pub fn resolveFilesystemLocationAlloc(alloc: std.mem.Allocator, configured_root: []const u8, location: []const u8, shared_io: ?std.Io) ![]u8 {
    const uri_path = try parseFileLocation(location);
    // file:// always names an absolute filesystem path, including for a
    // connection. The root constrains authority; it is not a URI prefix.
    const relative = std.mem.trimStart(u8, uri_path, "/");
    if (relative.len > 0) try validateArtifactRelativePath(relative);

    var io_impl: ?std.Io.Threaded = if (shared_io == null)
        threaded_io_limits.initService(alloc)
    else
        null;
    defer if (io_impl) |*owned| owned.deinit();
    const io = shared_io orelse io_impl.?.io();
    const canonical_root = try std.Io.Dir.realPathFileAbsoluteAlloc(io, configured_root, alloc);
    defer alloc.free(canonical_root);
    const candidate = try alloc.dupe(u8, uri_path);
    errdefer alloc.free(candidate);

    // Resolve the nearest existing ancestor. This rejects pre-existing symlinks
    // that leave the configured root while still allowing backup directories to
    // be created below it.
    var ancestor: []const u8 = candidate;
    // Preserve the sentinel in realPathFileAbsoluteAlloc's allocation shape;
    // erasing it to []u8 would free one byte less than was allocated.
    var canonical_ancestor: ?[:0]u8 = null;
    defer if (canonical_ancestor) |value| alloc.free(value);
    while (true) {
        const canonical = std.Io.Dir.realPathFileAbsoluteAlloc(io, ancestor, alloc) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => {
                ancestor = std.fs.path.dirname(ancestor) orelse return error.InvalidBackupLocation;
                continue;
            },
            else => return err,
        };
        if (!pathIsWithin(canonical_root, canonical)) {
            alloc.free(canonical);
            return error.ConnectionPrefixDenied;
        }
        canonical_ancestor = canonical;
        break;
    }

    // Authorization and later no-follow traversal must address the same
    // filesystem identity. `realPath` above may have accepted an in-scope
    // alias such as macOS `/var` -> `/private/var`; returning the lexical
    // candidate would then make the secure component walker reject that alias
    // as `NotDir`. Rebase only the not-yet-existing suffix onto the proven
    // canonical ancestor. Every subsequently created component is still
    // opened with no-follow semantics, so an attacker cannot redirect it.
    const suffix_start = if (ancestor.len == candidate.len)
        candidate.len
    else if (ancestor.len == 1 and ancestor[0] == std.fs.path.sep)
        1
    else
        ancestor.len + 1;
    const suffix = candidate[suffix_start..];
    const resolved = if (suffix.len == 0)
        try alloc.dupe(u8, canonical_ancestor.?)
    else
        try std.fs.path.join(alloc, &.{ canonical_ancestor.?, suffix });
    alloc.free(candidate);
    return resolved;
}

pub fn pathIsWithin(root: []const u8, candidate: []const u8) bool {
    if (std.mem.eql(u8, root, candidate)) return true;
    if (candidate.len <= root.len or !std.mem.startsWith(u8, candidate, root)) return false;

    // Canonical filesystem roots already end in the platform separator (for
    // example `/`). Requiring another separator after that root incorrectly
    // rejects every descendant of a root-scoped administrative connection.
    return root[root.len - 1] == std.fs.path.sep or candidate[root.len] == std.fs.path.sep;
}

pub fn createManifest(
    alloc: std.mem.Allocator,
    backup_id: []const u8,
    format: BackupFormat,
    table: *const metadata_table_manager.TableRecord,
    shards: []const ShardSnapshot,
) !TableBackupManifest {
    var proof_count: usize = 0;
    for (shards) |shard| {
        if (shard.accepted_generation_summary_digest) |digest| {
            if (format != .portable or
                !std.mem.eql(u8, &digest, &try @import("../storage/portable_backup.zig").sourceGenerationAdmissionSummaryDigest(shardAdmissionNamespace(table.table_id, shard), shard.accepted_generation_summary)))
                return error.BackupIntegrityFailure;
            proof_count += 1;
        } else if (shard.accepted_generation_summary.len != 0) return error.BackupIntegrityFailure;
    }
    if (proof_count != 0 and proof_count != shards.len) return error.BackupIntegrityFailure;
    const owned_shards = try alloc.alloc(ShardSnapshot, shards.len);
    var initialized: usize = 0;
    errdefer {
        for (owned_shards[0..initialized]) |shard| shard.deinit(alloc);
        alloc.free(owned_shards);
    }

    for (shards, 0..) |shard, i| {
        owned_shards[i] = .{
            .group_id = shard.group_id,
            .range_id = shard.range_id,
            .doc_identity_shard_id = shard.doc_identity_shard_id,
            .doc_identity_range_id = shard.doc_identity_range_id,
            .split_attempt_epoch = shard.split_attempt_epoch,
            .start_key = try alloc.dupe(u8, shard.start_key),
            .end_key = if (shard.end_key) |value| try alloc.dupe(u8, value) else null,
            .snapshot_path = try alloc.dupe(u8, shard.snapshot_path),
            .artifact_size_bytes = shard.artifact_size_bytes,
            .artifact_sha256 = if (shard.artifact_sha256.len > 0)
                try alloc.dupe(u8, shard.artifact_sha256)
            else
                "",
            .native_manifest_size_bytes = shard.native_manifest_size_bytes,
            .native_manifest_sha256 = if (shard.native_manifest_sha256.len > 0)
                try alloc.dupe(u8, shard.native_manifest_sha256)
            else
                "",
            .accepted_generation_summary_digest = shard.accepted_generation_summary_digest,
            .accepted_generation_summary = try cloneAcceptedGenerationSummary(alloc, shard.accepted_generation_summary),
        };
        initialized += 1;
    }

    const owned_backup_id = try alloc.dupe(u8, backup_id);
    errdefer alloc.free(owned_backup_id);
    const owned_table_name = try alloc.dupe(u8, table.name);
    errdefer alloc.free(owned_table_name);
    const owned_description = try alloc.dupe(u8, table.description);
    errdefer alloc.free(owned_description);
    const owned_schema_json = try alloc.dupe(u8, table.schema_json);
    errdefer alloc.free(owned_schema_json);
    const owned_read_schema_json = try alloc.dupe(u8, table.read_schema_json);
    errdefer alloc.free(owned_read_schema_json);
    const owned_indexes_json = try alloc.dupe(u8, table.indexes_json);
    errdefer alloc.free(owned_indexes_json);
    const owned_replication_sources_json = try alloc.dupe(u8, table.replication_sources_json);
    errdefer alloc.free(owned_replication_sources_json);

    const owned_sql_names = try alloc.dupe(u8, table.sql_native_indexes_json);
    errdefer alloc.free(owned_sql_names);
    const unlogged = if (table.sql_persistence) |native| native.kind == .unlogged else false;
    const schema_only = unlogged and format == .native;
    const native_vector_store = format == .native and !schema_only and table.storage.dense_embeddings == .vector_store;
    const manifest: TableBackupManifest = .{
        .sql_native_indexes_json = owned_sql_names,
        .format_version = if (native_vector_store) 4 else if (unlogged) 3 else format_version,
        .native_dense_embeddings = if (native_vector_store) .vector_store else null,
        .content_policy = if (schema_only) .schema_only else .complete,
        .persistence_kind = if (unlogged) .unlogged else null,
        .format = format,
        .backup_id = owned_backup_id,
        .table_name = owned_table_name,
        .table_id = table.table_id,
        .description = owned_description,
        .schema_json = owned_schema_json,
        .read_schema_json = owned_read_schema_json,
        .indexes_json = owned_indexes_json,
        .replication_sources_json = owned_replication_sources_json,
        .shards = owned_shards,
    };
    // Constructors produce only complete, publishable table generations.
    // Shard-artifact helpers may operate on partial sets while work is in
    // progress, but a manifest cannot escape until its ranges cover the whole
    // keyspace and every artifact has a declared identity.
    try validatePublishedTableManifest(alloc, &manifest, backup_id);
    return manifest;
}

pub fn writeManifest(
    alloc: std.mem.Allocator,
    backup_root: []const u8,
    manifest: *const TableBackupManifest,
) !void {
    try validatePublishedTableManifest(alloc, manifest, manifest.backup_id);
    const path = try metadataPath(alloc, backup_root, manifest.backup_id);
    defer alloc.free(path);
    try ensureDirPath(backup_root);

    const encoded = try stringifyJsonAlloc(alloc, manifest.*);
    defer alloc.free(encoded);
    try ensureManifestSize(encoded, max_backup_manifest_bytes);
    try writeFileAbsoluteIfAbsent(alloc, path, encoded);
}

pub fn readManifest(
    alloc: std.mem.Allocator,
    backup_root: []const u8,
    backup_id: []const u8,
) !TableBackupManifest {
    const path = try metadataPath(alloc, backup_root, backup_id);
    defer alloc.free(path);
    const body = try readFileAbsoluteAlloc(alloc, path, max_backup_manifest_bytes);
    defer alloc.free(body);

    return parseTableBackupManifest(alloc, body, backup_id);
}

pub fn writeManifestToLocation(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    manifest: *const TableBackupManifest,
) !void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return writeManifestToLocationWithIo(alloc, io_impl.io(), location, manifest);
}

pub fn writeManifestToLocationWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    location: *BackupLocation,
    manifest: *const TableBackupManifest,
) !void {
    return writeManifestToLocationWithIoAndCancellation(
        alloc,
        io,
        location,
        manifest,
        .none,
    );
}

pub fn writeManifestToLocationWithIoAndCancellation(
    alloc: std.mem.Allocator,
    io: std.Io,
    location: *BackupLocation,
    manifest: *const TableBackupManifest,
    cancellation: CancellationToken,
) !void {
    try writeTableManifest(alloc, io, location, manifest, cancellation, .{});
}

pub const TableManifestPublication = struct {
    digest: ?*TableManifestDigest = null,
    // Only a private, pinned staging operation may opt in. All ordinary
    // backups continue to reject a duplicate ID, even for identical bytes.
    replay_local: bool = false,
};

/// Pin the exact bytes given to the create-only publisher, without
/// reconstructing the JSON or racing a second read from the repository.
pub fn writeTableManifest(
    alloc: std.mem.Allocator,
    io: std.Io,
    location: *BackupLocation,
    manifest: *const TableBackupManifest,
    cancellation: CancellationToken,
    publication: TableManifestPublication,
) !void {
    try cancellation.check();
    try validatePublishedTableManifest(alloc, manifest, manifest.backup_id);
    const encoded = try stringifyJsonAlloc(alloc, manifest.*);
    defer alloc.free(encoded);
    try ensureManifestSize(encoded, max_backup_manifest_bytes);
    var digest: TableManifestDigest = undefined;
    if (publication.digest != null or publication.replay_local)
        std.crypto.hash.sha2.Sha256.hash(encoded, &digest, .{});
    switch (location.*) {
        .file => |backup_root| {
            const path = try metadataPath(alloc, backup_root, manifest.backup_id);
            defer alloc.free(path);
            try publishFileIfAbsent(
                alloc,
                io,
                path,
                encoded,
                cancellation,
                if (publication.replay_local) digest else null,
            );
        },
        .remote => |*store| {
            const suffix = try metadataPath(alloc, "", manifest.backup_id);
            defer alloc.free(suffix);
            try store.writeBytesIfAbsentWithCancellation(
                alloc,
                trimLeftSlash(suffix),
                encoded,
                "application/json",
                cancellation,
            );
        },
    }
    if (publication.digest) |out| out.* = digest;
}

pub fn readManifestFromLocation(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    backup_id: []const u8,
) !TableBackupManifest {
    return try readManifestFromLocationWithArtifactBackupId(
        alloc,
        location,
        backup_id,
        backup_id,
    );
}

pub fn readManifestFromLocationWithArtifactBackupId(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    backup_id: []const u8,
    artifact_backup_id: []const u8,
) !TableBackupManifest {
    return readManifestFromLocationWithDigest(alloc, location, backup_id, artifact_backup_id, null);
}

pub const TableManifestDigest = [std.crypto.hash.sha2.Sha256.digest_length]u8;

pub fn readManifestFromLocationWithDigest(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    digest: ?*TableManifestDigest,
) !TableBackupManifest {
    return readManifestFromLocationWithDigestAndCancellation(alloc, location, backup_id, artifact_backup_id, digest, .none);
}

pub fn readManifestFromLocationWithDigestAndCancellation(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    digest: ?*TableManifestDigest,
    cancellation: CancellationToken,
) !TableBackupManifest {
    try cancellation.check();
    try validateBackupId(artifact_backup_id);
    const body = switch (location.*) {
        .file => |backup_root| blk: {
            const path = try metadataPath(alloc, backup_root, backup_id);
            defer alloc.free(path);
            break :blk try readFileAbsoluteAlloc(alloc, path, max_backup_manifest_bytes);
        },
        .remote => |*store| blk: {
            const suffix = try metadataPath(alloc, "", backup_id);
            defer alloc.free(suffix);
            break :blk try store.readBytesAllocLimitedWithCancellation(alloc, trimLeftSlash(suffix), max_backup_manifest_bytes, cancellation);
        },
    };
    defer alloc.free(body);
    try cancellation.check();
    var manifest = try parseTableBackupManifestWithArtifactBackupId(alloc, body, backup_id, artifact_backup_id);
    errdefer manifest.deinit(alloc);
    try cancellation.check();
    manifest.restore_admission_fingerprint = null;
    if (digest) |out| std.crypto.hash.sha2.Sha256.hash(body, out, .{});
    return manifest;
}

pub fn parsePortableCompanion(allocator: std.mem.Allocator, bytes: []const u8) !TableBackupManifest {
    const Header = struct { backup_id: []const u8 };
    const header = try record_reader.parseFromSlice(Header, allocator, bytes, .{ .ignore_unknown_fields = true });
    defer header.deinit();
    var manifest = try parseTableBackupManifest(allocator, bytes, header.value.backup_id);
    errdefer manifest.deinit(allocator);
    if (manifest.format != .portable or manifest.shards.len != 1) return error.BackupArtifactFormatMismatch;
    return manifest;
}

pub fn verifyPortableCompanion(manifest: *const TableBackupManifest, size_bytes: u64, sha256: []const u8) !void {
    if (manifest.format != .portable or manifest.shards.len != 1) return error.BackupArtifactFormatMismatch;
    const shard = manifest.shards[0];
    if (shard.artifact_size_bytes != size_bytes or !std.mem.eql(u8, shard.artifact_sha256, sha256))
        return error.BackupArtifactIntegrityMismatch;
}

pub fn parseTableBackupManifest(
    alloc: std.mem.Allocator,
    body: []const u8,
    backup_id: []const u8,
) !TableBackupManifest {
    return try parseTableBackupManifestWithArtifactBackupId(
        alloc,
        body,
        backup_id,
        backup_id,
    );
}

pub fn parseTableBackupManifestWithArtifactBackupId(
    alloc: std.mem.Allocator,
    body: []const u8,
    backup_id: []const u8,
    artifact_backup_id: []const u8,
) !TableBackupManifest {
    var value = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer value.deinit();
    const root = switch (value.value) {
        .object => |object| object,
        else => return error.InvalidBackupRequest,
    };
    if (root.get("format_version") != null) {
        var parsed = try record_reader.parseFromSlice(TableBackupManifest, alloc, body, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        try validatePublishedTableManifest(alloc, &parsed.value, backup_id);
        var source_manifest = try cloneTableBackupManifest(alloc, parsed.value);
        source_manifest.restore_admission_fingerprint = null;
        return source_manifest;
    }
    return try parseGoPortableTableManifest(alloc, root, backup_id, artifact_backup_id);
}

pub fn validateTableManifest(
    alloc: std.mem.Allocator,
    manifest: *const TableBackupManifest,
    requested_backup_id: []const u8,
) !void {
    try validateTableContentPolicy(manifest);
    var sql_indexes = @import("../system_catalog/native_indexes.zig").read(alloc, manifest.sql_native_indexes_json, manifest.indexes_json) catch |err| return if (err == error.OutOfMemory) err else error.InvalidBackupRequest;
    defer sql_indexes.deinit();
    if (!std.mem.eql(u8, manifest.backup_id, requested_backup_id)) return error.InvalidBackupRequest;
    if (manifest.sql_column_identities_json.len != 0) {
        var identities = try @import("../system_catalog/column_identities.zig").State.decode(alloc, manifest.sql_column_identities_json);
        defer identities.deinit();
        const header = try record_reader.parseFromSlice(struct { version: u32 = 0 }, alloc, manifest.schema_json, .{ .ignore_unknown_fields = true });
        defer header.deinit();
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(manifest.schema_json, &digest, .{});
        if (identities.value.table_id != manifest.table_id or identities.value.epoch.version != header.value.version or !std.mem.eql(u8, &identities.value.epoch.digest, &digest)) return error.BackupIntegrityFailure;
    }
    var proof_count: usize = 0;
    for (manifest.shards) |shard| {
        if (shard.accepted_generation_summary_digest) |digest| {
            if (manifest.format != .portable or manifest.table_id == 0 or
                !std.mem.eql(u8, &digest, &try @import("../storage/portable_backup.zig").sourceGenerationAdmissionSummaryDigest(shardAdmissionNamespace(manifest.table_id, shard), shard.accepted_generation_summary)))
                return error.BackupIntegrityFailure;
            proof_count += 1;
        } else if (shard.accepted_generation_summary.len != 0) return error.BackupIntegrityFailure;
    }
    if (proof_count != 0 and proof_count != manifest.shards.len) return error.BackupIntegrityFailure;
    try validateManifestShards(alloc, manifest);
}

pub fn validatePublishedTableManifest(
    alloc: std.mem.Allocator,
    manifest: *const TableBackupManifest,
    requested_backup_id: []const u8,
) !void {
    try validateTableManifest(alloc, manifest, requested_backup_id);
    // Derivation is an in-memory bridge for the exact Go envelope, whose
    // format cannot carry integrity metadata. Never accept it as authority in
    // the current Zig manifest or a writer could publish a checksum-free
    // backup that merely hashes whatever bytes happen to be downloaded.
    if (manifest.artifact_integrity_mode != .declared)
        return error.BackupIntegrityMissing;
}

pub fn validateTableContentPolicy(manifest: *const TableBackupManifest) !void {
    if (manifest.native_dense_embeddings != null or manifest.format_version == 4) {
        if (manifest.format_version != 4 or manifest.native_dense_embeddings != .vector_store or manifest.format != .native or
            manifest.content_policy != .complete or manifest.persistence_kind != null or manifest.artifact_integrity_mode != .declared or manifest.shards.len != 1)
            return error.UnsupportedBackupFormat;
        return;
    }
    if (manifest.persistence_kind == null) {
        if (manifest.format_version != format_version or manifest.content_policy != .complete) return error.UnsupportedBackupFormat;
        return;
    }
    if (manifest.format_version != 3 or manifest.persistence_kind != .unlogged or manifest.table_id == 0 or manifest.artifact_integrity_mode != .declared) return error.UnsupportedBackupFormat;
    // PostgreSQL physical/base snapshots omit UNLOGGED data, while logical
    // dumps preserve it. Keep the public native/portable distinction exact.
    if ((manifest.format == .native) != (manifest.content_policy == .schema_only)) return error.UnsupportedBackupFormat;
}

pub fn validateManifestShards(
    alloc: std.mem.Allocator,
    manifest: *const TableBackupManifest,
) !void {
    if (manifest.shards.len == 0) return error.UnsupportedBackupFormat;
    var group_ids_seen = std.AutoHashMapUnmanaged(u64, void).empty;
    defer group_ids_seen.deinit(alloc);
    var paths_seen = std.StringHashMapUnmanaged(void).empty;
    defer paths_seen.deinit(alloc);

    try validateTableContentPolicy(manifest);
    for (manifest.shards) |shard| {
        if (manifest.content_policy == .complete) try validateArtifactRelativePath(shard.snapshot_path) else {
            if (manifest.shards.len != 1 or shard.group_id == 0 or shard.start_key.len != 0 or shard.end_key != null or shard.snapshot_path.len != 0 or shard.artifact_size_bytes != 0 or shard.artifact_sha256.len != 0 or shard.native_manifest_size_bytes != 0 or shard.native_manifest_sha256.len != 0 or shard.accepted_generation_summary.len != 0 or shard.accepted_generation_summary_digest != null) return error.InvalidBackupRequest;
            continue;
        }
        if (shard.end_key) |end_key| {
            if (end_key.len == 0 or std.mem.order(u8, shard.start_key, end_key) != .lt)
                return error.InvalidBackupRequest;
        }
        const group_entry = try group_ids_seen.getOrPut(alloc, shard.group_id);
        if (group_entry.found_existing) return error.InvalidBackupRequest;
        const path_entry = try paths_seen.getOrPut(alloc, shard.snapshot_path);
        if (path_entry.found_existing) return error.InvalidBackupRequest;

        const is_portable_path = std.mem.endsWith(u8, shard.snapshot_path, ".afb");
        if ((manifest.format == .portable) != is_portable_path)
            return error.BackupArtifactFormatMismatch;
        if (manifest.artifact_integrity_mode == .declared and
            !isLowerSha256Hex(shard.artifact_sha256))
        {
            return error.BackupIntegrityMissing;
        }
        const has_native_manifest_identity = shard.native_manifest_size_bytes != 0 or
            shard.native_manifest_sha256.len != 0;
        if (has_native_manifest_identity and
            (manifest.format != .native or shard.native_manifest_size_bytes == 0 or
                !isLowerSha256Hex(shard.native_manifest_sha256)))
        {
            return error.InvalidBackupRequest;
        }
        if (manifest.artifact_integrity_mode == .derive_after_materialization and
            (manifest.format != .portable or
                shard.artifact_size_bytes != 0 or
                shard.artifact_sha256.len != 0))
        {
            return error.InvalidBackupRequest;
        }
    }

    const ordered = try alloc.dupe(ShardSnapshot, manifest.shards);
    defer alloc.free(ordered);
    metadata_table_manager.sortKeyspaceRanges(ShardSnapshot, ordered);
    metadata_table_manager.validateCompleteKeyspaceRanges(ordered) catch
        return error.InvalidBackupRangeTopology;
}

pub fn isLowerSha256Hex(value: []const u8) bool {
    if (value.len != std.crypto.hash.sha2.Sha256.digest_length * 2) return false;
    for (value) |c| {
        if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return false;
    }
    return true;
}

pub const PortableShard = struct {
    group_id: u64,
    shard_id: []u8,
    start_key: []u8,
    end_key: ?[]u8,
    snapshot_path: []u8,
    artifact_size_bytes: u64,
    artifact_sha256: []u8,

    pub fn deinit(self: PortableShard, alloc: std.mem.Allocator) void {
        alloc.free(self.shard_id);
        alloc.free(self.start_key);
        if (self.end_key) |end| alloc.free(end);
        alloc.free(self.snapshot_path);
        alloc.free(self.artifact_sha256);
    }
};

pub const GoPortableArtifactIntegrity = struct {
    size_bytes: u64,
    sha256: []const u8,
};

pub fn parseGoPortableTableManifest(
    alloc: std.mem.Allocator,
    root: std.json.ObjectMap,
    backup_id: []const u8,
    artifact_backup_id: []const u8,
) !TableBackupManifest {
    const version = switch (root.get("version") orelse return error.InvalidBackupRequest) {
        .integer => |value| value,
        else => return error.InvalidBackupRequest,
    };
    if (version != 2) return error.UnsupportedBackupFormat;
    if (root.count() != 4) return error.InvalidBackupRequest;
    const format = switch (root.get("format") orelse return error.InvalidBackupRequest) {
        .string => |value| value,
        else => return error.InvalidBackupRequest,
    };
    if (!std.mem.eql(u8, format, "portable")) return error.UnsupportedBackupFormat;
    const artifact_values = switch (root.get("artifacts") orelse
        return error.InvalidBackupRequest) {
        .array => |value| value,
        else => return error.InvalidBackupRequest,
    };
    var artifacts = std.StringHashMapUnmanaged(GoPortableArtifactIntegrity).empty;
    defer artifacts.deinit(alloc);
    try artifacts.ensureTotalCapacity(alloc, @intCast(artifact_values.items.len));
    for (artifact_values.items) |artifact_value| {
        const artifact = switch (artifact_value) {
            .object => |value| value,
            else => return error.InvalidBackupRequest,
        };
        if (artifact.count() != 3) return error.InvalidBackupRequest;
        const name = switch (artifact.get("name") orelse return error.InvalidBackupRequest) {
            .string => |value| value,
            else => return error.InvalidBackupRequest,
        };
        try validateArtifactRelativePath(name);
        if (std.mem.indexOfAny(u8, name, "/\\") != null)
            return error.InvalidBackupRequest;
        const size_integer = switch (artifact.get("size_bytes") orelse
            return error.InvalidBackupRequest) {
            .integer => |value| value,
            else => return error.InvalidBackupRequest,
        };
        if (size_integer <= 0) return error.InvalidBackupRequest;
        const size_bytes = std.math.cast(u64, size_integer) orelse
            return error.InvalidBackupRequest;
        const sha256 = switch (artifact.get("sha256") orelse
            return error.InvalidBackupRequest) {
            .string => |value| value,
            else => return error.InvalidBackupRequest,
        };
        if (!isLowerSha256Hex(sha256)) return error.BackupIntegrityMissing;
        const entry = try artifacts.getOrPut(alloc, name);
        if (entry.found_existing) return error.InvalidBackupRequest;
        entry.value_ptr.* = .{
            .size_bytes = size_bytes,
            .sha256 = sha256,
        };
    }
    const table = switch (root.get("table") orelse return error.InvalidBackupRequest) {
        .object => |object| object,
        else => return error.InvalidBackupRequest,
    };
    const table_name = switch (table.get("name") orelse return error.InvalidBackupRequest) {
        .string => |value| value,
        else => return error.InvalidBackupRequest,
    };
    if (table_name.len == 0 or table_name.len > 4096) return error.InvalidBackupRequest;

    var manifest_owns_backing = false;
    const schema_json = try stringifyOptionalGoTableField(alloc, table.get("schema"), "{}");
    errdefer if (!manifest_owns_backing) alloc.free(schema_json);
    const read_schema_json = try stringifyOptionalGoTableField(alloc, table.get("read_schema"), "");
    errdefer if (!manifest_owns_backing) alloc.free(read_schema_json);
    const indexes_json = try normalizeGoPortableIndexesJson(alloc, table.get("indexes"));
    errdefer if (!manifest_owns_backing) alloc.free(indexes_json);
    const replication_sources_json = try stringifyOptionalGoTableField(
        alloc,
        table.get("replication_sources"),
        "[]",
    );
    errdefer if (!manifest_owns_backing) alloc.free(replication_sources_json);
    const description = if (table.get("description")) |value|
        switch (value) {
            .null => "",
            .string => |text| text,
            else => return error.InvalidBackupRequest,
        }
    else
        "";
    const shards_value = switch (table.get("shards") orelse return error.InvalidBackupRequest) {
        .object => |object| object,
        else => return error.InvalidBackupRequest,
    };

    var shards_list = std.ArrayListUnmanaged(PortableShard).empty;
    defer {
        for (shards_list.items) |shard| shard.deinit(alloc);
        shards_list.deinit(alloc);
    }
    var it = shards_value.iterator();
    while (it.next()) |entry| {
        const shard_object = switch (entry.value_ptr.*) {
            .object => |object| object,
            else => return error.InvalidBackupRequest,
        };
        const raw_group_id = try std.fmt.parseInt(u64, entry.key_ptr.*, 16);
        const byte_range = switch (shard_object.get("byte_range") orelse return error.InvalidBackupRequest) {
            .array => |array| array,
            else => return error.InvalidBackupRequest,
        };
        if (byte_range.items.len != 2) return error.InvalidBackupRequest;
        const start_encoded = switch (byte_range.items[0]) {
            .string => |value| value,
            else => return error.InvalidBackupRequest,
        };
        const end_encoded = switch (byte_range.items[1]) {
            .string => |value| value,
            else => return error.InvalidBackupRequest,
        };
        const start_key = try decodePortableByteRangeBoundary(alloc, start_encoded);
        errdefer alloc.free(start_key);
        const end_key = if (end_encoded.len > 0)
            try decodePortableByteRangeBoundary(alloc, end_encoded)
        else
            null;
        errdefer if (end_key) |value| alloc.free(value);
        const snapshot_path = try std.fmt.allocPrint(alloc, "{s}-{s}.afb", .{
            artifact_backup_id,
            entry.key_ptr.*,
        });
        errdefer alloc.free(snapshot_path);
        const artifact = artifacts.get(snapshot_path) orelse
            return error.BackupIntegrityMissing;
        _ = artifacts.remove(snapshot_path);
        const artifact_sha256 = try alloc.dupe(u8, artifact.sha256);
        errdefer alloc.free(artifact_sha256);
        const shard_id = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(shard_id);
        try shards_list.append(alloc, .{
            .group_id = group_ids.dataGroupIdFromHash(raw_group_id),
            .shard_id = shard_id,
            .start_key = start_key,
            .end_key = end_key,
            .snapshot_path = snapshot_path,
            .artifact_size_bytes = artifact.size_bytes,
            .artifact_sha256 = artifact_sha256,
        });
    }
    if (artifacts.count() != 0) return error.InvalidBackupRequest;
    stable_sort.sort(PortableShard, shards_list.items, {}, portableShardLessThan);

    const shards = try alloc.alloc(ShardSnapshot, shards_list.items.len);
    var initialized: usize = 0;
    errdefer {
        if (!manifest_owns_backing) {
            for (shards[0..initialized]) |shard| shard.deinit(alloc);
            alloc.free(shards);
        }
    }
    for (shards_list.items, 0..) |portable_shard, i| {
        const start_key = try alloc.dupe(u8, portable_shard.start_key);
        errdefer alloc.free(start_key);
        const end_key = if (portable_shard.end_key) |value|
            try alloc.dupe(u8, value)
        else
            null;
        errdefer if (end_key) |value| alloc.free(value);
        const snapshot_path = try alloc.dupe(u8, portable_shard.snapshot_path);
        errdefer alloc.free(snapshot_path);
        const artifact_sha256 = try alloc.dupe(u8, portable_shard.artifact_sha256);
        errdefer alloc.free(artifact_sha256);
        shards[i] = .{
            .group_id = portable_shard.group_id,
            .start_key = start_key,
            .end_key = end_key,
            .snapshot_path = snapshot_path,
            .artifact_size_bytes = portable_shard.artifact_size_bytes,
            .artifact_sha256 = artifact_sha256,
        };
        initialized += 1;
    }

    const identity = identity: {
        const owned_backup_id = try alloc.dupe(u8, backup_id);
        errdefer alloc.free(owned_backup_id);
        const owned_table_name = try alloc.dupe(u8, table_name);
        errdefer alloc.free(owned_table_name);
        const owned_description = try alloc.dupe(u8, description);
        errdefer alloc.free(owned_description);
        break :identity .{
            .backup_id = owned_backup_id,
            .table_name = owned_table_name,
            .description = owned_description,
        };
    };
    var manifest: TableBackupManifest = .{
        .format = .portable,
        .artifact_integrity_mode = .declared,
        .backup_id = identity.backup_id,
        .table_name = identity.table_name,
        .description = identity.description,
        .schema_json = schema_json,
        .read_schema_json = read_schema_json,
        .indexes_json = indexes_json,
        .replication_sources_json = replication_sources_json,
        .shards = shards,
    };
    manifest_owns_backing = true;
    errdefer manifest.deinit(alloc);
    try validateTableManifest(alloc, &manifest, backup_id);
    return manifest;
}

pub fn stringifyOptionalGoTableField(
    alloc: std.mem.Allocator,
    maybe_value: ?std.json.Value,
    absent: []const u8,
) ![]u8 {
    const value = maybe_value orelse return try alloc.dupe(u8, absent);
    if (value == .null) return try alloc.dupe(u8, absent);
    return try stringifyJsonAlloc(alloc, value);
}

pub fn normalizeGoPortableIndexesJson(alloc: std.mem.Allocator, maybe_indexes: ?std.json.Value) ![]u8 {
    const indexes = maybe_indexes orelse return try alloc.dupe(u8, "{}");
    if (indexes == .null) return try alloc.dupe(u8, "{}");
    const object = switch (indexes) {
        .object => |value| value,
        else => return error.InvalidBackupRequest,
    };
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var it = object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object) return error.InvalidBackupRequest;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        try appendGoPortableIndexConfigJson(alloc, &out, entry.key_ptr.*, entry.value_ptr.*);
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn appendGoPortableIndexConfigJson(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    index_name: []const u8,
    value: std.json.Value,
) !void {
    const object = switch (value) {
        .object => |item| item,
        else => return error.InvalidBackupRequest,
    };
    var has_non_empty_name = false;
    if (object.get("name")) |name_value| {
        has_non_empty_name = switch (name_value) {
            .string => |name| name.len > 0,
            else => false,
        };
    }
    try out.append(alloc, '{');
    var first = true;
    var it = object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "name") and !has_non_empty_name) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, out, entry.key_ptr.*);
        try out.append(alloc, ':');
        try appendGoPortableJsonValue(alloc, out, entry.key_ptr.*, entry.value_ptr.*);
    }
    if (!has_non_empty_name) {
        if (!first) try out.append(alloc, ',');
        try appendJsonString(alloc, out, "name");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, index_name);
    }
    try out.append(alloc, '}');
}

pub fn appendGoPortableJsonValue(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    field_name: []const u8,
    value: std.json.Value,
) !void {
    switch (value) {
        .object => |object| {
            try out.append(alloc, '{');
            var first = true;
            var it = object.iterator();
            while (it.next()) |entry| {
                if (!first) try out.append(alloc, ',');
                first = false;
                try appendJsonString(alloc, out, entry.key_ptr.*);
                try out.append(alloc, ':');
                try appendGoPortableJsonValue(alloc, out, entry.key_ptr.*, entry.value_ptr.*);
            }
            try out.append(alloc, '}');
        },
        .array => |array| {
            try out.append(alloc, '[');
            for (array.items, 0..) |item, i| {
                if (i > 0) try out.append(alloc, ',');
                try appendGoPortableJsonValue(alloc, out, field_name, item);
            }
            try out.append(alloc, ']');
        },
        .string => |text| {
            if (std.mem.eql(u8, field_name, "provider") and std.mem.eql(u8, text, "termite")) {
                try appendJsonString(alloc, out, "antfly");
            } else {
                try appendJsonString(alloc, out, text);
            }
        },
        else => {
            const encoded = try stringifyJsonAlloc(alloc, value);
            defer alloc.free(encoded);
            try out.appendSlice(alloc, encoded);
        },
    }
}

pub fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const encoded = try stringifyJsonAlloc(alloc, value);
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

pub fn portableShardLessThan(_: void, a: PortableShard, b: PortableShard) bool {
    const start_order = std.mem.order(u8, a.start_key, b.start_key);
    if (start_order != .eq) return start_order == .lt;
    return a.group_id < b.group_id;
}

pub fn decodePortableByteRangeBoundary(alloc: std.mem.Allocator, encoded: []const u8) ![]u8 {
    if (encoded.len == 0) return try alloc.dupe(u8, "");
    const size = try std.base64.standard.Decoder.calcSizeForSlice(encoded);
    const out = try alloc.alloc(u8, size);
    errdefer alloc.free(out);
    try std.base64.standard.Decoder.decode(out, encoded);
    return out;
}

pub fn metadataPath(alloc: std.mem.Allocator, backup_root: []const u8, backup_id: []const u8) ![]u8 {
    try validateBackupId(backup_id);
    return try std.fmt.allocPrint(alloc, "{s}/{s}-metadata.json", .{ backup_root, backup_id });
}

pub fn lockFileExclusiveWithCancellation(
    io: std.Io,
    file: std.Io.File,
    cancellation: CancellationToken,
) !void {
    if (cancellation.ptr == null)
        return file.lock(io, .exclusive);
    var backoff_ms: i64 = 1;
    while (true) {
        try cancellation.check();
        if (try file.tryLock(io, .exclusive)) {
            cancellation.check() catch |err| {
                file.unlock(io);
                return err;
            };
            return;
        }
        try io.sleep(.fromMilliseconds(backoff_ms), .awake);
        backoff_ms = @min(backoff_ms * 2, 10);
    }
}

pub fn shardSnapshotPath(alloc: std.mem.Allocator, backup_root: []const u8, backup_id: []const u8, group_id: u64) ![]u8 {
    try validateBackupId(backup_id);
    return try std.fmt.allocPrint(alloc, "{s}/{s}/groups/{d}", .{ backup_root, backup_id, group_id });
}

pub fn shardSnapshotRelPath(alloc: std.mem.Allocator, backup_id: []const u8, group_id: u64) ![]u8 {
    try validateBackupId(backup_id);
    return try std.fmt.allocPrint(alloc, "{s}/groups/{d}", .{ backup_id, group_id });
}

pub fn hashArtifactI128(hasher: *std.crypto.hash.sha2.Sha256, value: i128) void {
    var encoded: [@sizeOf(i128)]u8 = undefined;
    std.mem.writeInt(i128, &encoded, value, .little);
    hasher.update(&encoded);
}

pub fn hashLocalArtifactStat(
    hasher: *std.crypto.hash.sha2.Sha256,
    stat: std.Io.File.Stat,
) void {
    hashArtifactU64(hasher, @intCast(stat.inode));
    hashArtifactU64(hasher, stat.size);
    hashArtifactI128(hasher, stat.mtime.toNanoseconds());
    hashArtifactI128(hasher, stat.ctime.toNanoseconds());
}

pub const localArtifactStatsEqual = @import("../common/backup_generation.zig").localArtifactStatsEqual;

pub fn createTableRequestFromManifest(alloc: std.mem.Allocator, manifest: *const TableBackupManifest) !tables_api.CreateTableRequest {
    if (manifest.read_schema_json.len > 0) return error.UnsupportedBackupMigrationState;
    try validateTableContentPolicy(manifest);
    var request: tables_api.CreateTableRequest = .{ .storage = .{ .dense_embeddings = manifest.native_dense_embeddings orelse .primary_lsm } };
    errdefer request.deinit(alloc);
    // Restore policy/consumers but never source-owned privacy checkpoints.
    // The request takes ownership before any validation that may fail.
    const privacy_indexes = try @import("../privacy/catalog.zig").prepareRestore(alloc, manifest.indexes_json);
    defer alloc.free(privacy_indexes);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var nonce: [32]u8 = undefined;
    try @import("antfly_platform").entropy.fill(io_impl.io(), &nonce);
    request.indexes_json = try @import("index_aliases.zig").renewRestoreEpoch(alloc, privacy_indexes, &std.fmt.bytesToHex(nonce, .lower));
    try tables_api.validateStoredIndexesJson(alloc, request.indexes_json.?);
    var bindings = try @import("../system_catalog/native_indexes.zig").read(alloc, manifest.sql_native_indexes_json, request.indexes_json.?);
    defer bindings.deinit();
    if (manifest.description.len > 0) request.description = try alloc.dupe(u8, manifest.description);
    if (manifest.sql_native_indexes_json.len > 0) request.sql_native_indexes_json = try alloc.dupe(u8, manifest.sql_native_indexes_json);
    if (manifest.schema_json.len > 0) request.schema_json = try alloc.dupe(u8, manifest.schema_json);
    if (manifest.replication_sources_json.len > 0) request.replication_sources_json = try alloc.dupe(u8, manifest.replication_sources_json);
    return request;
}

pub fn deriveRestoreTableRecord(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    location_uri: []const u8,
    manifest: *const TableBackupManifest,
) !metadata_table_manager.TableRecord {
    _ = location_uri;
    var req = try createTableRequestFromManifest(alloc, manifest);
    defer req.deinit(alloc);
    var table = try metadata_table_manager.cloneTable(alloc, tables_api.deriveTableRecord(table_name, req));
    table.min_ranges = @intCast(@max(manifest.shards.len, 1));
    return table;
}

pub fn copyDirectoryToLocation(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    backup_id: []const u8,
    group_id: u64,
    src_path: []const u8,
) !void {
    return copyDirectoryToLocationWithCancellation(
        alloc,
        location,
        backup_id,
        group_id,
        src_path,
        .none,
    );
}

pub fn copyDirectoryToLocationWithCancellation(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    backup_id: []const u8,
    group_id: u64,
    src_path: []const u8,
    cancellation: CancellationToken,
) !void {
    return copyDirectoryToLocationUsingIoWithCancellation(
        alloc,
        null,
        location,
        backup_id,
        group_id,
        src_path,
        cancellation,
    );
}

pub fn copyDirectoryToLocationUsingIoWithCancellation(
    alloc: std.mem.Allocator,
    filesystem_io: ?std.Io,
    location: *BackupLocation,
    backup_id: []const u8,
    group_id: u64,
    src_path: []const u8,
    cancellation: CancellationToken,
) !void {
    // `filesystem_io` owns only the local source tree. Remote object clients
    // retain their configured transport I/O for repository requests.
    try cancellation.check();
    var io_impl: ?std.Io.Threaded = if (filesystem_io == null) std.Io.Threaded.init(alloc, .{}) else null;
    defer if (io_impl) |*owned| owned.deinit();
    const source_io = filesystem_io orelse io_impl.?.io();
    switch (location.*) {
        .file => |backup_root| {
            const dest_root = try shardSnapshotPath(alloc, backup_root, backup_id, group_id);
            defer alloc.free(dest_root);
            try copyDirectoryRecursiveWithIo(
                alloc,
                source_io,
                src_path,
                dest_root,
                .transient,
                cancellation,
            );
        },
        .remote => |*store| {
            const dest_suffix = try shardSnapshotRelPath(alloc, backup_id, group_id);
            defer alloc.free(dest_suffix);
            try store.uploadDirectoryRecursive(alloc, source_io, src_path, dest_suffix, cancellation);
        },
    }
}

pub fn copyDirectoryFromLocationUsingIoWithCancellation(
    alloc: std.mem.Allocator,
    filesystem_io: ?std.Io,
    location: *BackupLocation,
    snapshot_path: []const u8,
    dest_path: []const u8,
    cancellation: CancellationToken,
) !void {
    // `filesystem_io` owns only the local destination tree. Remote object
    // clients retain their configured transport I/O for repository requests.
    try cancellation.check();
    try validateArtifactRelativePath(snapshot_path);
    var io_impl: ?std.Io.Threaded = if (filesystem_io == null) std.Io.Threaded.init(alloc, .{}) else null;
    defer if (io_impl) |*owned| owned.deinit();
    const destination_io = filesystem_io orelse io_impl.?.io();
    switch (location.*) {
        .file => |backup_root| {
            const src_root = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ backup_root, snapshot_path });
            defer alloc.free(src_root);
            try copyDirectoryRecursiveWithIo(alloc, destination_io, src_root, dest_path, .transient, cancellation);
        },
        .remote => |*store| try store.downloadDirectoryRecursiveWithCancellation(
            alloc,
            destination_io,
            snapshot_path,
            dest_path,
            cancellation,
        ),
    }
}

/// The final name never points at partially verified restore bytes. The
/// owner keeps the staging file open until all range tasks drain.
const VerifiedDownload = struct {
    io: std.Io,
    staged: std.Io.File.Atomic,
    cancellation: CancellationToken,

    fn init(io: std.Io, path: []const u8, cancellation: CancellationToken) !VerifiedDownload {
        try cancellation.check();
        return .{
            .io = io,
            .staged = try object_storage.transfer.stageDownload(io, path, objectCancellationToken(cancellation)),
            .cancellation = cancellation,
        };
    }

    fn deinit(self: *VerifiedDownload) void {
        const previous = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(previous);
        self.staged.deinit(self.io);
    }

    fn publish(self: *VerifiedDownload) !void {
        try self.cancellation.check();
        try self.staged.file.sync(self.io);
        // A check-only lease must be sampled on the owner. Never turn a
        // completed rename into a cancellation that could cause a retry.
        try self.cancellation.check();
        try object_storage.transfer.publishDownload(&self.staged, self.io, objectCancellationToken(self.cancellation));
    }
};

fn verifyCopyHash(hasher: *std.crypto.hash.sha2.Sha256, expected_sha256: []const u8) !void {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    const actual = std.fmt.bytesToHex(digest, .lower);
    if (!std.mem.eql(u8, &actual, expected_sha256))
        return error.BackupArtifactIntegrityMismatch;
}

/// Bind a digest to the open source generation and optionally copy its
/// bytes into a private destination in the same bounded scan. The caller
/// publishes the destination only after verification and a final checkpoint.
pub fn verifyOpenFileContents(
    io: std.Io,
    source: std.Io.File,
    stat: std.Io.File.Stat,
    destination: ?std.Io.File,
    expected_sha256: []const u8,
    cancellation: CancellationToken,
) !void {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    try hashFileContentsStreaming(io, source, stat, &hasher, .{ .destination = destination }, cancellation);
    try verifyCopyHash(&hasher, expected_sha256);
}

pub fn copyFileFromLocationVerifiedUsingIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    location: *BackupLocation,
    relative_path: []const u8,
    destination_path: []const u8,
    expected_size: u64,
    expected_sha256: []const u8,
    cancellation: CancellationToken,
) !void {
    try cancellation.check();
    try validateArtifactRelativePath(relative_path);
    if (!isLowerSha256Hex(expected_sha256)) return error.BackupIntegrityMissing;
    switch (location.*) {
        .file => |backup_root| {
            const source_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ backup_root, relative_path });
            defer alloc.free(source_path);
            var source = if (std.fs.path.isAbsolute(source_path))
                try std.Io.Dir.openFileAbsolute(io, source_path, .{})
            else
                try std.Io.Dir.cwd().openFile(io, source_path, .{});
            defer source.close(io);
            const source_stat = try source.stat(io);
            if (source_stat.size != expected_size)
                return error.BackupArtifactIntegrityMismatch;
            var download = try VerifiedDownload.init(io, destination_path, cancellation);
            defer download.deinit();
            try verifyOpenFileContents(io, source, source_stat, download.staged.file, expected_sha256, cancellation);
            try download.publish();
        },
        .remote => |*store| try store.copyFileVerified(
            alloc,
            io,
            trimLeftSlash(relative_path),
            destination_path,
            expected_size,
            expected_sha256,
            cancellation,
        ),
    }
}

pub fn populateShardArtifactIntegrity(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
    shard: *ShardSnapshot,
) !void {
    var integrity = try artifactIntegrityAlloc(alloc, shared_io, format, artifact_path);
    if (shard.artifact_sha256.len > 0) alloc.free(@constCast(shard.artifact_sha256));
    shard.artifact_size_bytes = integrity.size_bytes;
    shard.artifact_sha256 = integrity.sha256;
    integrity = undefined;
}

pub fn verifyShardArtifactIntegrityWithCancellation(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
    shard: *const ShardSnapshot,
    cancellation: CancellationToken,
) !void {
    if (!isLowerSha256Hex(shard.artifact_sha256)) return error.BackupIntegrityMissing;
    var actual = try artifactIntegrityAllocWithCancellation(
        alloc,
        shared_io,
        format,
        artifact_path,
        cancellation,
    );
    defer actual.deinit(alloc);
    if (actual.size_bytes != shard.artifact_size_bytes or
        !std.mem.eql(u8, actual.sha256, shard.artifact_sha256))
    {
        return error.BackupArtifactIntegrityMismatch;
    }
}

/// Restore-only verification for native generations. A whole-tree mismatch
/// may represent a missing/corrupt generated projection. It is safe to defer
/// that classification to the native validator only when the separately
/// authenticated per-file generation manifest is still exact.
pub fn nativeGenerationManifestIntegrityAllocWithCancellation(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    artifact_path: []const u8,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    const manifest_path = try std.fmt.allocPrint(alloc, "{s}/native-generation.json", .{artifact_path});
    defer alloc.free(manifest_path);
    try cancellation.check();
    if (shared_io) |io|
        return try fileArtifactIntegrityAllocCancellable(alloc, io, manifest_path, cancellation);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return try fileArtifactIntegrityAllocCancellable(alloc, io_impl.io(), manifest_path, cancellation);
}

pub fn artifactIntegrityAlloc(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
) !ArtifactIntegrity {
    if (shared_io) |io| return try artifactIntegrityAllocWithIo(alloc, io, format, artifact_path);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return try artifactIntegrityAllocWithIo(alloc, io_impl.io(), format, artifact_path);
}

pub fn artifactIntegrityAllocWithCancellation(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    try cancellation.check();
    if (shared_io) |io|
        return try artifactIntegrityAllocCancellableWithIo(alloc, io, format, artifact_path, cancellation);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return try artifactIntegrityAllocCancellableWithIo(alloc, io_impl.io(), format, artifact_path, cancellation);
}

pub fn artifactIntegrityAllocCancellableWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    return switch (format) {
        .portable => try fileArtifactIntegrityAllocCancellable(alloc, io, artifact_path, cancellation),
        .native => try directoryArtifactIntegrityAllocCancellable(alloc, io, artifact_path, cancellation),
    };
}

pub fn portableBytesIntegrityAlloc(alloc: std.mem.Allocator, bytes: []const u8) !ArtifactIntegrity {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    return .{
        .size_bytes = @intCast(bytes.len),
        .sha256 = try alloc.dupe(u8, &hex),
    };
}

pub fn artifactIntegrityAllocWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
) !ArtifactIntegrity {
    return switch (format) {
        .portable => try fileArtifactIntegrityAlloc(alloc, io, artifact_path),
        .native => try directoryArtifactIntegrityAlloc(alloc, io, artifact_path),
    };
}

pub fn fileArtifactIntegrityAlloc(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
) !ArtifactIntegrity {
    return fileArtifactIntegrityAllocWithIdentity(alloc, io, path, null);
}

pub fn fileArtifactIntegrityAllocWithIdentity(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    identity_hasher: ?*std.crypto.hash.sha2.Sha256,
) !ArtifactIntegrity {
    return fileArtifactIntegrityAllocWithIdentityAndCancellation(alloc, io, path, identity_hasher, .none);
}

pub fn fileArtifactIntegrityAllocWithIdentityAndCancellation(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    identity_hasher: ?*std.crypto.hash.sha2.Sha256,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    try cancellation.check();
    var file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const initial_stat = try file.stat(io);
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    try hashFileContentsCancellable(io, file, initial_stat, &hasher, cancellation);
    const result = try finishLocalArtifactIntegrity(alloc, initial_stat.size, &hasher, cancellation);
    if (identity_hasher) |identity| hashLocalArtifactStat(identity, initial_stat);
    return result;
}

pub fn fileArtifactIntegrityAllocCancellable(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    return fileArtifactIntegrityAllocWithIdentityAndCancellation(alloc, io, path, null, cancellation);
}

fn finishLocalArtifactIntegrity(
    alloc: std.mem.Allocator,
    size: u64,
    hasher: *std.crypto.hash.sha2.Sha256,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    const hex = std.fmt.bytesToHex(hasher.finalResult(), .lower);
    const digest = try alloc.dupe(u8, &hex);
    errdefer alloc.free(digest);
    try cancellation.check();
    return .{ .size_bytes = size, .sha256 = digest };
}

pub const NativeArtifactFile = struct {
    path: []u8,
    stat: std.Io.File.Stat,

    pub fn deinit(self: NativeArtifactFile, alloc: std.mem.Allocator) void {
        alloc.free(self.path);
    }
};

pub fn directoryArtifactIntegrityAlloc(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
) !ArtifactIntegrity {
    return directoryArtifactIntegrityAllocWithIdentity(
        alloc,
        io,
        path,
        null,
    );
}

pub fn directoryArtifactIntegrityAllocWithIdentity(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    identity_hasher: ?*std.crypto.hash.sha2.Sha256,
) !ArtifactIntegrity {
    return directoryArtifactIntegrityAllocWithIdentityAndCancellation(alloc, io, path, identity_hasher, .none);
}

pub fn directoryArtifactIntegrityAllocWithIdentityAndCancellation(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    identity_hasher: ?*std.crypto.hash.sha2.Sha256,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    return directoryArtifactIntegrityCapturing(alloc, io, path, identity_hasher, null, null, cancellation);
}

pub fn directoryArtifactIntegrityAllocCancellable(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    return directoryArtifactIntegrityAllocWithIdentityAndCancellation(alloc, io, path, null, cancellation);
}

fn directoryArtifactIntegrityCapturing(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    identity_hasher: ?*std.crypto.hash.sha2.Sha256,
    capture: ?*NativeManifestCapture,
    sink: ?NativeTreeSink,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    try cancellation.check();
    var dir = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openDirAbsolute(io, path, .{ .iterate = true })
    else
        try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true });
    defer dir.close(io);

    var files = std.ArrayListUnmanaged(NativeArtifactFile).empty;
    defer {
        for (files.items) |entry| entry.deinit(alloc);
        files.deinit(alloc);
    }
    var walker = try dir.walk(alloc);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        try cancellation.check();
        switch (entry.kind) {
            .directory => {},
            .file => {
                if (files.items.len == backup_integrity_max_native_files)
                    return error.BackupArtifactTooLarge;
                const stat = try dir.statFile(io, entry.path, .{});
                const normalized = try alloc.dupe(u8, entry.path);
                errdefer alloc.free(normalized);
                if (std.fs.path.sep != '/') {
                    for (normalized) |*c| {
                        if (c.* == std.fs.path.sep) c.* = '/';
                    }
                }
                try files.append(alloc, .{ .path = normalized, .stat = stat });
            },
            else => return error.UnsupportedBackupArtifact,
        }
    }
    try cancellation.check();
    if (files.items.len == 0) return error.BackupArtifactMissing;
    stable_sort.sort(NativeArtifactFile, files.items, {}, nativeArtifactFileLessThan);

    var total_size: u64 = 0;
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly-native-backup-tree-v1");
    hashArtifactU64(&hasher, @intCast(files.items.len));
    var pending_identity = if (identity_hasher) |identity| identity.* else undefined;
    if (identity_hasher != null) hashArtifactU64(&pending_identity, @intCast(files.items.len));
    for (files.items) |entry| {
        try cancellation.check();
        total_size = std.math.add(u64, total_size, entry.stat.size) catch
            return error.BackupArtifactTooLarge;
        hashArtifactBytes(&hasher, entry.path);
        hashArtifactU64(&hasher, entry.stat.size);
        if (identity_hasher != null) {
            hashArtifactBytes(&pending_identity, entry.path);
            hashLocalArtifactStat(&pending_identity, entry.stat);
        }
        var file = try dir.openFile(io, entry.path, .{});
        defer file.close(io);
        const initial_stat = try file.stat(io);
        if (!localArtifactStatsEqual(initial_stat, entry.stat))
            return error.SourceFileChanged;
        const captured = if (capture) |witness| try witness.reserve(alloc, entry.path, initial_stat.size) else null;
        const file_part: ?NativeTreePart = if (sink) |target| .{ .sink = target, .path = entry.path, .size = initial_stat.size } else null;
        try hashFileContentsStreaming(io, file, initial_stat, &hasher, .{ .part = file_part, .capture = captured }, cancellation);
    }
    hashArtifactU64(&hasher, total_size);
    const result = try finishLocalArtifactIntegrity(alloc, total_size, &hasher, cancellation);
    if (identity_hasher) |identity| identity.* = pending_identity;
    return result;
}

/// A consumer sees the bytes as they enter the whole-tree checksum. Its
/// output must stay unpublished until verification returns successfully.
pub const NativeTreeSink = struct {
    ptr: *anyopaque,
    write: *const fn (*anyopaque, []const u8, u64, u64, []const u8) anyerror!void,
};

const NativeTreePart = struct {
    sink: NativeTreeSink,
    path: []const u8,
    size: u64,

    fn write(self: NativeTreePart, offset: u64, bytes: []const u8) !void {
        try self.sink.write(self.sink.ptr, self.path, self.size, offset, bytes);
    }
};

pub fn verifyNativeTreeStreaming(alloc: std.mem.Allocator, io: std.Io, location: *BackupLocation, shard: *const ShardSnapshot, sink: NativeTreeSink, cancellation: CancellationToken) !void {
    try validateArtifactRelativePath(shard.snapshot_path);
    if (!isLowerSha256Hex(shard.artifact_sha256)) return error.BackupIntegrityMissing;
    switch (location.*) {
        .file => |root| {
            const path = try std.fs.path.join(alloc, &.{ root, shard.snapshot_path });
            defer alloc.free(path);
            var actual = try directoryArtifactIntegrityCapturing(alloc, io, path, null, null, sink, cancellation);
            defer actual.deinit(alloc);
            if (actual.size_bytes != shard.artifact_size_bytes or !std.mem.eql(u8, actual.sha256, shard.artifact_sha256))
                return error.BackupArtifactIntegrityMismatch;
        },
        .remote => |*store| try store.verifyNativeArtifactCapturing(alloc, shard, null, null, sink, cancellation),
    }
}

const native_seal = @import("../storage/db/native_backup_seal.zig");

const NativeManifestCapture = struct {
    bytes: ?[]u8 = null,
    inventory: std.crypto.hash.sha2.Sha256 = std.crypto.hash.sha2.Sha256.init(.{}),
    receipt_size: u64 = 0,
    capture_receipt: bool = false,
    receipt: ?[]u8 = null,

    fn reserve(self: *NativeManifestCapture, alloc: std.mem.Allocator, relative_path: []const u8, size: u64) !?[]u8 {
        if (std.mem.eql(u8, relative_path, native_seal.export_receipt_name)) {
            self.receipt_size = size;
            if (!self.capture_receipt or size > native_seal.max_export_receipt_bytes) return null;
            if (self.receipt != null) return error.InvalidNativeBackupManifest;
            const bytes = try alloc.alloc(u8, @intCast(size));
            self.receipt = bytes;
            return bytes;
        }
        if (!std.mem.eql(u8, relative_path, native_backup.manifest_file_name)) {
            hashArtifactBytes(&self.inventory, relative_path);
            hashArtifactU64(&self.inventory, size);
            return null;
        }
        if (size > native_backup.max_manifest_bytes) return error.NativeBackupManifestTooLarge;
        if (self.bytes != null) return error.InvalidNativeBackupManifest;
        const bytes = try alloc.alloc(u8, @intCast(size));
        self.bytes = bytes;
        return bytes;
    }
};

/// The captured manifest is the same byte sequence included in the accepted
/// whole-tree digest. Callers can pin it in a new restore plan and then fetch
/// only the primary files declared in that manifest.
pub fn verifiedLegacyNativeCheckpointIdentity(
    alloc: std.mem.Allocator,
    io: ?std.Io,
    location: *BackupLocation,
    shard: *const ShardSnapshot,
    require_namespace: bool,
    cancellation: CancellationToken,
) !?ArtifactIntegrity {
    return verifyLegacyNativeManifestIdentity(alloc, io, location, shard, require_namespace, null, false, cancellation);
}

/// Also validates the exact receipt bytes from the hashed tree when the
/// caller has an expected cohort handle.
pub fn verifiedLegacyNativeManifestIdentity(
    alloc: std.mem.Allocator,
    io: ?std.Io,
    location: *BackupLocation,
    shard: *const ShardSnapshot,
    require_namespace: bool,
    cohort_seal: ?native_seal.Handle,
    cancellation: CancellationToken,
) !?ArtifactIntegrity {
    return verifyLegacyNativeManifestIdentity(alloc, io, location, shard, require_namespace, cohort_seal, true, cancellation);
}

fn verifyLegacyNativeManifestIdentity(
    alloc: std.mem.Allocator,
    io: ?std.Io,
    location: *BackupLocation,
    shard: *const ShardSnapshot,
    require_namespace: bool,
    cohort_seal: ?native_seal.Handle,
    encrypted_vector_staging: bool,
    cancellation: CancellationToken,
) !?ArtifactIntegrity {
    try cancellation.check();
    try validateArtifactRelativePath(shard.snapshot_path);
    if (!isLowerSha256Hex(shard.artifact_sha256)) return error.BackupIntegrityMissing;
    var capture: NativeManifestCapture = .{ .capture_receipt = cohort_seal != null };
    defer if (capture.bytes) |bytes| alloc.free(bytes);
    defer if (capture.receipt) |bytes| alloc.free(bytes);
    switch (location.*) {
        .file => |root| {
            const filesystem = io orelse return error.BackendRuntimeIoUnavailable;
            const path = try std.fs.path.join(alloc, &.{ root, shard.snapshot_path });
            defer alloc.free(path);
            const manifest_path = try std.fs.path.join(alloc, &.{ path, native_backup.manifest_file_name });
            defer alloc.free(manifest_path);
            _ = std.Io.Dir.cwd().statFile(filesystem, manifest_path, .{}) catch |err| switch (err) {
                error.FileNotFound => return null,
                else => return err,
            };
            var actual = try directoryArtifactIntegrityCapturing(alloc, filesystem, path, null, &capture, null, cancellation);
            defer actual.deinit(alloc);
            if (actual.size_bytes != shard.artifact_size_bytes or !std.mem.eql(u8, actual.sha256, shard.artifact_sha256))
                return error.BackupArtifactIntegrityMismatch;
        },
        .remote => |*store| {
            const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ shard.snapshot_path, native_backup.manifest_file_name });
            defer alloc.free(path);
            const key = try store.keyAlloc(alloc, path);
            defer alloc.free(key);
            var metadata = store.client.statObjectWithOptions(store.bucket, key, .{
                .cancellation = objectCancellationToken(cancellation),
            }) catch |err| switch (err) {
                error.FileNotFound => return null,
                else => return err,
            };
            defer metadata.deinit(store.client.allocator);
            try store.verifyNativeArtifactCapturing(alloc, shard, null, &capture, null, cancellation);
        },
    }
    const raw = capture.bytes orelse return null;
    var manifest = try native_backup.parseManifestBytes(alloc, raw);
    defer manifest.deinit();
    if (capture.receipt_size > native_seal.max_export_receipt_bytes) return null;
    if (native_backup.isLogical(manifest.value()) and !encrypted_vector_staging and native_backup.hasSourceVectors(manifest.value())) return null;
    if (require_namespace) {
        const origin = manifest.value().primary.origin orelse return null;
        if (origin.namespace == null) return null;
    }
    var declared = std.crypto.hash.sha2.Sha256.init(.{});
    for (manifest.value().artifacts) |artifact| {
        try cancellation.check();
        hashArtifactBytes(&declared, artifact.path);
        hashArtifactU64(&declared, artifact.size_bytes);
    }
    // An inventory mismatch goes through the historical restore and repair
    // path, which validates the complete staged tree.
    if (!std.mem.eql(u8, &declared.finalResult(), &capture.inventory.finalResult())) return null;
    if (cohort_seal) |seal| {
        const receipt = capture.receipt orelse return error.FileNotFound;
        _ = try native_seal.exportedBytesFromReceipt(alloc, receipt, seal);
    }
    var result = try portableBytesIntegrityAlloc(alloc, raw);
    errdefer result.deinit(alloc);
    try cancellation.check();
    return result;
}

pub fn nativeArtifactFileLessThan(_: void, lhs: NativeArtifactFile, rhs: NativeArtifactFile) bool {
    return std.mem.order(u8, lhs.path, rhs.path) == .lt;
}

pub fn hashFileContents(
    io: std.Io,
    file: std.Io.File,
    initial_stat: std.Io.File.Stat,
    hasher: *std.crypto.hash.sha2.Sha256,
) !void {
    return hashFileContentsCancellable(io, file, initial_stat, hasher, .none);
}

pub fn hashFileContentsCancellable(
    io: std.Io,
    file: std.Io.File,
    initial_stat: std.Io.File.Stat,
    hasher: *std.crypto.hash.sha2.Sha256,
    cancellation: CancellationToken,
) !void {
    return hashFileContentsStreaming(io, file, initial_stat, hasher, .{}, cancellation);
}

fn hashFileContentsStreaming(
    io: std.Io,
    file: std.Io.File,
    initial_stat: std.Io.File.Stat,
    hasher: *std.crypto.hash.sha2.Sha256,
    output: struct {
        part: ?NativeTreePart = null,
        capture: ?[]u8 = null,
        destination: ?std.Io.File = null,
    },
    cancellation: CancellationToken,
) !void {
    if (initial_stat.size == 0) if (output.part) |active| {
        try cancellation.check();
        try active.write(0, &.{});
    };
    var buf: [256 * 1024]u8 = undefined;
    defer if (output.capture == null) std.crypto.secureZero(u8, buf[0..@min(buf.len, initial_stat.size)]);
    var offset: u64 = 0;
    while (offset < initial_stat.size) {
        try cancellation.check();
        const wanted: usize = @intCast(@min(initial_stat.size - offset, buf.len));
        const chunk = if (output.capture) |bytes| bytes[@intCast(offset)..][0..wanted] else buf[0..wanted];
        const n = try file.readPositionalAll(io, chunk, offset);
        if (n != wanted) return error.SourceFileChanged;
        hasher.update(chunk);
        if (output.part) |active| try active.write(offset, chunk);
        if (output.destination) |file_copy| {
            try cancellation.check();
            try file_copy.writePositionalAll(io, chunk, offset);
        }
        offset += n;
    }
    try cancellation.check();
    var extra: [1]u8 = undefined;
    if (try file.readPositionalAll(io, &extra, offset) != 0) return error.SourceFileChanged;
    const final_stat = try file.stat(io);
    if (!localArtifactStatsEqual(final_stat, initial_stat))
        return error.SourceFileChanged;
    try cancellation.check();
}

pub fn hashArtifactU64(hasher: *std.crypto.hash.sha2.Sha256, value: u64) void {
    var encoded: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded, value, .little);
    hasher.update(&encoded);
}

pub fn hashArtifactBytes(hasher: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    hashArtifactU64(hasher, @intCast(value.len));
    hasher.update(value);
}

pub fn writeFileToLocation(
    alloc: std.mem.Allocator,
    location: *BackupLocation,
    snapshot_path: []const u8,
    body: []const u8,
    content_type: []const u8,
) !void {
    if (!@import("builtin").is_test) @compileError("use a backup publication context outside fixtures");
    try validateArtifactRelativePath(snapshot_path);
    switch (location.*) {
        .file => |backup_root| {
            const dest_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ backup_root, snapshot_path });
            defer alloc.free(dest_path);
            try writeFileAbsolute(dest_path, body);
        },
        .remote => |*store| try store.writeBytes(alloc, trimLeftSlash(snapshot_path), body, content_type),
    }
}

pub fn cloneTableBackupManifest(alloc: std.mem.Allocator, manifest: TableBackupManifest) !TableBackupManifest {
    const owned_sql_names = try alloc.dupe(u8, manifest.sql_native_indexes_json);
    errdefer alloc.free(owned_sql_names);
    const owned_columns = try alloc.dupe(u8, manifest.sql_column_identities_json);
    errdefer alloc.free(owned_columns);
    const shards = try alloc.alloc(ShardSnapshot, manifest.shards.len);
    var initialized_shards: usize = 0;
    errdefer {
        for (shards[0..initialized_shards]) |shard| shard.deinit(alloc);
        alloc.free(shards);
    }
    for (manifest.shards, 0..) |shard, i| {
        shards[i] = .{
            .group_id = shard.group_id,
            .range_id = shard.range_id,
            .doc_identity_shard_id = shard.doc_identity_shard_id,
            .doc_identity_range_id = shard.doc_identity_range_id,
            .split_attempt_epoch = shard.split_attempt_epoch,
            .start_key = try alloc.dupe(u8, shard.start_key),
            .end_key = if (shard.end_key) |value| try alloc.dupe(u8, value) else null,
            .snapshot_path = try alloc.dupe(u8, shard.snapshot_path),
            .artifact_size_bytes = shard.artifact_size_bytes,
            .artifact_sha256 = if (shard.artifact_sha256.len > 0)
                try alloc.dupe(u8, shard.artifact_sha256)
            else
                "",
            .native_manifest_size_bytes = shard.native_manifest_size_bytes,
            .native_manifest_sha256 = if (shard.native_manifest_sha256.len > 0)
                try alloc.dupe(u8, shard.native_manifest_sha256)
            else
                "",
            .accepted_generation_summary_digest = shard.accepted_generation_summary_digest,
            .accepted_generation_summary = try cloneAcceptedGenerationSummary(alloc, shard.accepted_generation_summary),
        };
        initialized_shards += 1;
    }

    return .{
        .sql_native_indexes_json = owned_sql_names,
        .sql_column_identities_json = owned_columns,
        .format_version = manifest.format_version,
        .native_dense_embeddings = manifest.native_dense_embeddings,
        .format = manifest.format,
        .artifact_integrity_mode = manifest.artifact_integrity_mode,
        .content_policy = manifest.content_policy,
        .persistence_kind = manifest.persistence_kind,
        .backup_id = try alloc.dupe(u8, manifest.backup_id),
        .table_name = try alloc.dupe(u8, manifest.table_name),
        .table_id = manifest.table_id,
        .restore_admission_fingerprint = manifest.restore_admission_fingerprint,
        .description = try alloc.dupe(u8, manifest.description),
        .schema_json = try alloc.dupe(u8, manifest.schema_json),
        .read_schema_json = try alloc.dupe(u8, manifest.read_schema_json),
        .indexes_json = try alloc.dupe(u8, manifest.indexes_json),
        .replication_sources_json = try alloc.dupe(u8, manifest.replication_sources_json),
        .shards = shards,
    };
}

/// Derive the mutable restore envelope for a destination table without
/// changing the immutable source manifest that authenticated the backup.
/// Native bundle extraction uses this after verifying the sealed AFB2 source;
/// the resulting table manifest is the target-scoped intent consumed by the
/// ordinary restore API.
pub fn deriveRestoreManifestForTargetTable(
    alloc: std.mem.Allocator,
    source: TableBackupManifest,
    target_table_name: []const u8,
) !TableBackupManifest {
    if (target_table_name.len == 0) return error.InvalidBackupRequest;
    var target = try cloneTableBackupManifest(alloc, source);
    errdefer target.deinit(alloc);
    const owned_target_name = try alloc.dupe(u8, target_table_name);
    alloc.free(@constCast(target.table_name));
    target.table_name = owned_target_name;
    return target;
}

pub fn joinPathAlloc(alloc: std.mem.Allocator, left: []const u8, right: []const u8) ![]u8 {
    if (left.len == 0) return try alloc.dupe(u8, trimLeftSlash(right));
    if (right.len == 0) return try alloc.dupe(u8, left);
    return try std.fmt.allocPrint(alloc, "{s}/{s}", .{ trimRightSlash(left), trimLeftSlash(right) });
}

pub fn normalizeRemoteLocationAlloc(alloc: std.mem.Allocator, location: []const u8) ![]u8 {
    if (std.mem.startsWith(u8, location, "gcs://")) {
        return try std.fmt.allocPrint(alloc, "gs://{s}", .{location["gcs://".len..]});
    }
    return try alloc.dupe(u8, location);
}

pub fn trimLeftSlash(value: []const u8) []const u8 {
    var idx: usize = 0;
    while (idx < value.len and value[idx] == '/') : (idx += 1) {}
    return value[idx..];
}

pub fn trimRightSlash(value: []const u8) []const u8 {
    var end = value.len;
    while (end > 0 and value[end - 1] == '/') : (end -= 1) {}
    return value[0..end];
}

pub fn copyDirectoryRecursive(alloc: std.mem.Allocator, src_path: []const u8, dest_path: []const u8) !void {
    return try copyDirectoryRecursiveUsingIo(alloc, null, src_path, dest_path);
}

pub fn copyDirectoryRecursiveUsingIo(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    src_path: []const u8,
    dest_path: []const u8,
) !void {
    return copyDirectoryRecursiveUsingIoWithCancellation(alloc, shared_io, src_path, dest_path, .none);
}

pub fn copyDirectoryRecursiveUsingIoWithCancellation(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    src_path: []const u8,
    dest_path: []const u8,
    cancellation: CancellationToken,
) !void {
    try cancellation.check();
    if (shared_io) |io| return try copyDirectoryRecursiveWithIo(alloc, io, src_path, dest_path, .durable, cancellation);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    return copyDirectoryRecursiveWithIo(alloc, io_impl.io(), src_path, dest_path, .durable, cancellation);
}

/// Copies a native artifact and computes the canonical tree digest from the
/// exact bytes written. This avoids a second corpus-sized read after local
/// materialization and binds the advertised integrity to the destination.
pub fn copyNativeDirectoryWithIntegrityUsingIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    src_path: []const u8,
    dest_path: []const u8,
    cancellation: CancellationToken,
) !ArtifactIntegrity {
    try cancellation.check();
    try ensureDirPathWithIo(io, dest_path);
    var src_dir = if (std.fs.path.isAbsolute(src_path))
        try std.Io.Dir.openDirAbsolute(io, src_path, .{ .iterate = true })
    else
        try std.Io.Dir.cwd().openDir(io, src_path, .{ .iterate = true });
    defer src_dir.close(io);

    var files = std.ArrayListUnmanaged(NativeArtifactFile).empty;
    defer {
        for (files.items) |entry| entry.deinit(alloc);
        files.deinit(alloc);
    }
    var durable_dirs = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (durable_dirs.items) |path| alloc.free(path);
        durable_dirs.deinit(alloc);
    }
    {
        const root = try alloc.dupe(u8, dest_path);
        errdefer alloc.free(root);
        try durable_dirs.append(alloc, root);
    }

    var walker = try src_dir.walk(alloc);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        try cancellation.check();
        switch (entry.kind) {
            .directory => {
                const destination = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ dest_path, entry.path });
                errdefer alloc.free(destination);
                try ensureDirPathWithIo(io, destination);
                try durable_dirs.append(alloc, destination);
            },
            .file => {
                if (files.items.len == backup_integrity_max_native_files)
                    return error.BackupArtifactTooLarge;
                const normalized = try alloc.dupe(u8, entry.path);
                errdefer alloc.free(normalized);
                if (std.fs.path.sep != '/') {
                    for (normalized) |*c| {
                        if (c.* == std.fs.path.sep) c.* = '/';
                    }
                }
                try files.append(alloc, .{
                    .path = normalized,
                    .stat = try src_dir.statFile(io, entry.path, .{}),
                });
            },
            else => return error.UnsupportedBackupArtifact,
        }
    }
    if (files.items.len == 0) return error.BackupArtifactMissing;
    stable_sort.sort(NativeArtifactFile, files.items, {}, nativeArtifactFileLessThan);

    var total_size: u64 = 0;
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly-native-backup-tree-v1");
    hashArtifactU64(&hasher, @intCast(files.items.len));
    for (files.items) |entry| {
        try cancellation.check();
        total_size = std.math.add(u64, total_size, entry.stat.size) catch
            return error.BackupArtifactTooLarge;
        hashArtifactBytes(&hasher, entry.path);
        hashArtifactU64(&hasher, entry.stat.size);
        const source = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ src_path, entry.path });
        defer alloc.free(source);
        const destination = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ dest_path, entry.path });
        defer alloc.free(destination);
        try copyFileAndHashCancellable(io, source, destination, entry.stat, &hasher, cancellation);
    }
    hashArtifactU64(&hasher, total_size);

    try syncBackupDirectories(io, durable_dirs.items, dest_path, cancellation);
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    const hex = std.fmt.bytesToHex(digest, .lower);
    return .{
        .size_bytes = total_size,
        .sha256 = try alloc.dupe(u8, &hex),
    };
}

fn copyFileAndHashCancellable(
    io: std.Io,
    source_path: []const u8,
    destination_path: []const u8,
    initial_stat: std.Io.File.Stat,
    hasher: *std.crypto.hash.sha2.Sha256,
    cancellation: CancellationToken,
) !void {
    try cancellation.check();
    if (std.fs.path.dirname(destination_path)) |parent| try ensureDirPathWithIo(io, parent);
    var source = if (std.fs.path.isAbsolute(source_path))
        try std.Io.Dir.openFileAbsolute(io, source_path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, source_path, .{});
    defer source.close(io);
    if (!localArtifactStatsEqual(try source.stat(io), initial_stat)) return error.SourceFileChanged;
    var destination = try Publication.createPrivate(io, std.Io.Dir.cwd(), destination_path, .{ .truncate = true });
    defer destination.close(io);
    try hashFileContentsStreaming(io, source, initial_stat, hasher, .{ .destination = destination }, cancellation);
    try destination.sync(io);
    try cancellation.check();
}

pub const CopyDurability = enum {
    transient,
    durable,
};

pub fn copyDirectoryRecursiveWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    src_path: []const u8,
    dest_path: []const u8,
    durability: CopyDurability,
    cancellation: CancellationToken,
) !void {
    try cancellation.check();
    try ensureDirPathWithIo(io, dest_path);

    var durable_dirs = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (durable_dirs.items) |path| alloc.free(path);
        durable_dirs.deinit(alloc);
    }
    if (durability == .durable) {
        const owned_dest_path = try alloc.dupe(u8, dest_path);
        durable_dirs.append(alloc, owned_dest_path) catch |err| {
            alloc.free(owned_dest_path);
            return err;
        };
    }

    var src_dir = try std.Io.Dir.cwd().openDir(io, src_path, .{ .iterate = true });
    defer src_dir.close(io);

    var walker = try src_dir.walk(alloc);
    defer walker.deinit();

    while (try walker.next(io)) |entry| {
        try cancellation.check();
        const src_entry_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ src_path, entry.path });
        defer alloc.free(src_entry_path);
        const dest_entry_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ dest_path, entry.path });
        defer alloc.free(dest_entry_path);

        switch (entry.kind) {
            .directory => {
                try ensureDirPathWithIo(io, dest_entry_path);
                if (durability == .durable) {
                    const owned_dir_path = try alloc.dupe(u8, dest_entry_path);
                    durable_dirs.append(alloc, owned_dir_path) catch |err| {
                        alloc.free(owned_dir_path);
                        return err;
                    };
                }
            },
            .file => try copyFileAbsoluteWithIoOptionsCancellable(io, src_entry_path, dest_entry_path, durability, cancellation),
            else => return error.UnsupportedBackupArtifact,
        }
    }

    if (durability == .transient) return cancellation.check();
    try syncBackupDirectories(io, durable_dirs.items, dest_path, cancellation);
}

fn syncBackupDirectories(io: std.Io, directories: [][]u8, dest_path: []const u8, cancellation: CancellationToken) !void {
    try cancellation.check();
    stable_sort.sort([]u8, directories, {}, struct {
        pub fn lessThan(_: void, lhs: []u8, rhs: []u8) bool {
            if (lhs.len != rhs.len) return lhs.len > rhs.len;
            return std.mem.order(u8, lhs, rhs) == .gt;
        }
    }.lessThan);
    for (directories) |dir_path| {
        try cancellation.check();
        try fs_paths.syncDirPortable(io, dir_path);
    }
    try syncPathAncestorsCancellable(io, std.fs.path.dirname(dest_path) orelse ".", cancellation);
}

pub fn writeFileAbsolute(path: []const u8, data: []const u8) !void {
    if (!@import("builtin").is_test) @compileError("raw backup replacement is reserved for fixtures");
    if (std.fs.path.dirname(path)) |dir_name| try ensureDirPath(dir_name);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var file = try Publication.createPrivate(io, std.Io.Dir.cwd(), path, .{ .truncate = true });
    defer file.close(io);

    try Publication.writeAndSync(io, file, data, .none);
    try syncPathAncestorsWithIo(io, std.fs.path.dirname(path) orelse ".");
}

pub fn writeFileAbsoluteIfAbsent(alloc: std.mem.Allocator, path: []const u8, data: []const u8) !void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return writeFileAbsoluteIfAbsentWithIo(alloc, io_impl.io(), path, data);
}

pub fn writeFileAbsoluteIfAbsentWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    data: []const u8,
) !void {
    return writeFileAbsoluteIfAbsentWithIoAndCancellation(alloc, io, path, data, .none);
}

pub fn writeFileAbsoluteIfAbsentWithIoAndCancellation(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    data: []const u8,
    cancellation: CancellationToken,
) !void {
    return publishFileIfAbsent(alloc, io, path, data, cancellation, null);
}

fn publishFileIfAbsent(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    data: []const u8,
    cancellation: CancellationToken,
    replay_digest: ?TableManifestDigest,
) !void {
    try cancellation.check();
    if (std.fs.path.dirname(path)) |dir_name| try ensureDirPathWithIo(io, dir_name);

    const lock_path = try std.fmt.allocPrint(alloc, "{s}.publish.lock", .{path});
    defer alloc.free(lock_path);
    const directory = std.fs.path.dirname(path) orelse ".";
    const parent = try std.Io.Dir.cwd().openDir(io, directory, .{});
    defer parent.close(io);
    // Keep coordinating with older writers. The commit itself also refuses
    // to overwrite a destination created by a writer outside this lock.
    var lock_file = try Publication.createPrivate(io, parent, std.fs.path.basename(lock_path), .{
        .truncate = false,
    });
    defer lock_file.close(io);
    try lockFileExclusiveWithCancellation(io, lock_file, cancellation);
    defer lock_file.unlock(io);
    const basename = std.fs.path.basename(path);
    if (parent.statFile(io, basename, .{ .follow_symlinks = false })) |initial| {
        const expected = replay_digest orelse return error.BackupAlreadyExists;
        if (initial.kind != .file or initial.size != data.len) return error.BackupAlreadyExists;
        // A crash may have persisted the manifest without returning its
        // receipt. Reconcile under the publisher lock, with bounded memory.
        const existing = try parent.openFile(io, basename, .{ .follow_symlinks = false, .allow_directory = false });
        defer existing.close(io);
        if (!localArtifactStatsEqual(initial, try existing.stat(io))) return error.SourceFileChanged;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        try hashFileContentsCancellable(io, existing, initial, &hash, cancellation);
        if (!std.mem.eql(u8, &hash.finalResult(), &expected)) return error.BackupAlreadyExists;
        if (!localArtifactStatsEqual(initial, try parent.statFile(io, basename, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
        try syncPathAncestorsWithIo(io, directory);
        return;
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
    if (!try Publication.writeIfAbsent(io, parent, basename, data, cancellation))
        return error.BackupAlreadyExists;
    // The commit synced the open directory itself.
    if (std.fs.path.dirname(directory)) |ancestor|
        try syncPathAncestorsWithIo(io, ancestor);
}

pub fn readFileAbsoluteAlloc(alloc: std.mem.Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return readFileAbsoluteAllocWithIo(alloc, io_impl.io(), path, max_bytes);
}

pub fn readFileAbsoluteAllocWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    max_bytes: usize,
) ![]u8 {
    var file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const stat = try file.stat(io);
    var reader: std.Io.File.Reader = .initSize(file, io, &.{}, stat.size);
    return try reader.interface.allocRemaining(alloc, .limited(max_bytes));
}

pub fn copyFileAbsoluteWithIoOptions(
    io: std.Io,
    src_path: []const u8,
    dest_path: []const u8,
    durability: CopyDurability,
) !void {
    if (std.fs.path.dirname(dest_path)) |dir_name| try ensureDirPathWithIo(io, dir_name);

    var src = if (std.fs.path.isAbsolute(src_path))
        try std.Io.Dir.openFileAbsolute(io, src_path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, src_path, .{});
    defer src.close(io);
    const src_stat = try src.stat(io);

    var dest = try Publication.createPrivate(io, std.Io.Dir.cwd(), dest_path, .{ .truncate = true });
    defer dest.close(io);
    var writer_buf: [1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &writer_buf);
    var writer = dest.writer(io, &writer_buf);
    var src_reader: std.Io.File.Reader = .initSize(src, io, &.{}, src_stat.size);
    _ = writer.interface.sendFileAll(&src_reader, .unlimited) catch |err| switch (err) {
        error.ReadFailed => return src_reader.err.?,
        error.WriteFailed => return writer.err.?,
    };
    try writer.end();
    const final_src_stat = try src.stat(io);
    if (final_src_stat.size != src_stat.size or !std.meta.eql(final_src_stat.mtime, src_stat.mtime))
        return error.SourceFileChanged;
    if (durability == .durable) try dest.sync(io);
}

pub fn copyFileAbsoluteWithIoOptionsCancellable(
    io: std.Io,
    src_path: []const u8,
    dest_path: []const u8,
    durability: CopyDurability,
    cancellation: CancellationToken,
) !void {
    try cancellation.check();
    if (cancellation.ptr == null)
        return copyFileAbsoluteWithIoOptions(io, src_path, dest_path, durability);
    if (std.fs.path.dirname(dest_path)) |dir_name| try ensureDirPathWithIo(io, dir_name);

    var src = if (std.fs.path.isAbsolute(src_path))
        try std.Io.Dir.openFileAbsolute(io, src_path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, src_path, .{});
    defer src.close(io);
    const src_stat = try src.stat(io);

    var dest = try Publication.createPrivate(io, std.Io.Dir.cwd(), dest_path, .{ .truncate = true });
    defer dest.close(io);

    var buffer: [256 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, buffer[0..@min(buffer.len, src_stat.size)]);
    var offset: u64 = 0;
    while (offset < src_stat.size) {
        try cancellation.check();
        const wanted: usize = @intCast(@min(src_stat.size - offset, buffer.len));
        const read = try src.readPositionalAll(io, buffer[0..wanted], offset);
        if (read != wanted) return error.SourceFileChanged;
        try cancellation.check();
        try dest.writePositionalAll(io, buffer[0..read], offset);
        offset += read;
    }
    const final_src_stat = try src.stat(io);
    if (final_src_stat.size != src_stat.size or !std.meta.eql(final_src_stat.mtime, src_stat.mtime))
        return error.SourceFileChanged;
    if (durability == .durable) {
        try cancellation.check();
        try dest.sync(io);
    }
    try cancellation.check();
}

pub fn ensureDirPath(path: []const u8) !void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return ensureDirPathWithIo(io_impl.io(), path);
}

pub fn ensureDirPathWithIo(io: std.Io, path: []const u8) !void {
    try fs_paths.createDirPathPortable(io, path);
}

pub fn syncPathAncestorsWithIo(io: std.Io, start_path: []const u8) !void {
    return syncPathAncestorsCancellable(io, start_path, .none);
}

fn syncPathAncestorsCancellable(io: std.Io, start_path: []const u8, cancellation: CancellationToken) !void {
    var current = start_path;
    while (true) {
        try cancellation.check();
        try fs_paths.syncDirPortable(io, if (current.len == 0) "." else current);
        const parent = std.fs.path.dirname(current) orelse break;
        if (std.mem.eql(u8, parent, current)) break;
        current = parent;
    }
    try cancellation.check();
}

pub fn stringifyJsonAlloc(alloc: std.mem.Allocator, value: anytype) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, value, .{ .emit_null_optional_fields = false });
}

pub const max_restore_source_identity_bytes: usize = 4096;

/// Produces the bounded, canonical identity persisted with a restored
/// generation. Canonicalization makes equivalent accepted spellings (such as
/// gcs:// and gs://, redundant file path components, or trailing object-store
/// separators) share one idempotency key.
const publication_identity_prefix = "antfly-restore-job/v1/";

/// Bind a physical publication receipt to one durable admission incarnation.
/// The archive URI remains independent and is still used for source access.
pub fn restorePublicationIdentityAlloc(alloc: std.mem.Allocator, job_id: u64, admission_nonce: []const u8, location: []const u8) ![]u8 {
    if (job_id == 0 or admission_nonce.len != 32 or std.mem.startsWith(u8, location, publication_identity_prefix)) return error.InvalidBackupRequest;
    for (admission_nonce) |byte| {
        if (!std.ascii.isDigit(byte) and !(byte >= 'a' and byte <= 'f')) return error.InvalidBackupRequest;
    }
    const canonical = try canonicalRestoreSourceIdentityAlloc(alloc, location);
    defer alloc.free(canonical);
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(canonical, &hash, .{});
    return std.fmt.allocPrint(alloc, "{s}{x:0>16}/{s}/{s}", .{ publication_identity_prefix, job_id, admission_nonce, std.fmt.bytesToHex(hash, .lower) });
}

pub fn canonicalRestoreSourceIdentityAlloc(alloc: std.mem.Allocator, raw: []const u8) ![]u8 {
    if (raw.len == 0 or raw.len > max_restore_source_identity_bytes)
        return error.InvalidBackupRequest;
    for (raw) |byte| {
        if (byte < 0x20 or byte == 0x7f) return error.InvalidBackupRequest;
    }
    if (std.mem.indexOfAny(u8, raw, "?#") != null) return error.InvalidBackupRequest;

    if (std.mem.startsWith(u8, raw, publication_identity_prefix)) {
        const suffix = raw[publication_identity_prefix.len..];
        if (suffix.len != 114 or suffix[16] != '/' or suffix[49] != '/') return error.InvalidBackupRequest;
        for (suffix, 0..) |byte, index| {
            if (index == 16 or index == 49) continue;
            if (!std.ascii.isDigit(byte) and !(byte >= 'a' and byte <= 'f')) return error.InvalidBackupRequest;
        }
        const job = std.fmt.parseInt(u64, suffix[0..16], 16) catch return error.InvalidBackupRequest;
        if (job == 0) return error.InvalidBackupRequest;
        return alloc.dupe(u8, raw);
    }

    const normalized = normalizeRemoteLocationAlloc(alloc, raw) catch |err| switch (err) {
        error.OutOfMemory => return err,
    };
    defer alloc.free(normalized);
    _ = std.Uri.parse(normalized) catch return error.InvalidBackupRequest;

    var parsed = remote_uri.parseAlloc(alloc, normalized) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidBackupRequest,
    };
    defer switch (parsed) {
        .file => |path| alloc.free(path),
        .gcs => |*value| value.deinit(alloc),
        .s3, .azure => |*value| value.deinit(alloc),
    };
    return switch (parsed) {
        .file => |path| blk: {
            if (!std.fs.path.isAbsolute(path)) return error.InvalidBackupRequest;
            const canonical_path = std.fs.path.resolve(alloc, &.{path}) catch |err| switch (err) {
                error.OutOfMemory => return err,
            };
            defer alloc.free(canonical_path);
            break :blk std.fmt.allocPrint(alloc, "file://{s}", .{canonical_path});
        },
        .gcs => |value| canonicalObjectStoreLocationAlloc(alloc, "gs", value),
        .s3 => |value| canonicalObjectStoreLocationAlloc(alloc, "s3", value),
        .azure => |value| canonicalObjectStoreLocationAlloc(alloc, if (std.mem.indexOfScalar(u8, value.bucket, '@') == null) "az" else "abfss", value),
    };
}

pub fn canonicalObjectStoreLocationAlloc(
    alloc: std.mem.Allocator,
    scheme: []const u8,
    location: remote_uri.BucketPath,
) ![]u8 {
    const prefix = trimRightSlash(location.prefix);
    if (prefix.len == 0) return try std.fmt.allocPrint(alloc, "{s}://{s}", .{ scheme, location.bucket });
    return try std.fmt.allocPrint(alloc, "{s}://{s}/{s}", .{ scheme, location.bucket, prefix });
}

pub fn validateCanonicalRestoreSourceIdentity(
    alloc: std.mem.Allocator,
    identity: []const u8,
) !void {
    const canonical = try canonicalRestoreSourceIdentityAlloc(alloc, identity);
    defer alloc.free(canonical);
    if (!std.mem.eql(u8, identity, canonical)) return error.InvalidBackupRequest;
}

pub fn validateRestoreManifest(
    alloc: std.mem.Allocator,
    manifest: *const TableBackupManifest,
    requested_backup_id: []const u8,
) !void {
    return try validateTableManifest(alloc, manifest, requested_backup_id);
}

pub fn findShardSnapshot(manifest: *const TableBackupManifest, group_id: u64) ?*const ShardSnapshot {
    for (manifest.shards) |*shard| {
        if (shard.group_id == group_id) return shard;
    }
    return null;
}

pub fn findShardSnapshotByPath(
    manifest: *const TableBackupManifest,
    snapshot_path: []const u8,
) ?*const ShardSnapshot {
    for (manifest.shards) |*shard| {
        if (std.mem.eql(u8, shard.snapshot_path, snapshot_path)) return shard;
    }
    return null;
}

pub fn copyFileFromLocationUsingIo(
    alloc: std.mem.Allocator,
    filesystem_io: ?std.Io,
    location: *BackupLocation,
    snapshot_path: []const u8,
    dest_path: []const u8,
) !void {
    return copyFileFromLocationUsingIoWithCancellation(alloc, filesystem_io, location, snapshot_path, dest_path, .none);
}

pub fn copyFileFromLocationUsingIoWithCancellation(
    alloc: std.mem.Allocator,
    filesystem_io: ?std.Io,
    location: *BackupLocation,
    snapshot_path: []const u8,
    dest_path: []const u8,
    cancellation: CancellationToken,
) !void {
    // The explicit I/O authority is for the local destination, not transport.
    try cancellation.check();
    try validateArtifactRelativePath(snapshot_path);
    var io_impl: ?std.Io.Threaded = if (filesystem_io == null) std.Io.Threaded.init(alloc, .{}) else null;
    defer if (io_impl) |*owned| owned.deinit();
    const destination_io = filesystem_io orelse io_impl.?.io();
    switch (location.*) {
        .file => |backup_root| {
            const src_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ backup_root, snapshot_path });
            defer alloc.free(src_path);
            try copyFileAbsoluteWithIoOptionsCancellable(destination_io, src_path, dest_path, .transient, cancellation);
        },
        .remote => |*store| {
            try store.readFileWithCancellation(alloc, destination_io, trimLeftSlash(snapshot_path), dest_path, cancellation);
        },
    }
}

/// Reads one authenticated control file without enumerating or buffering the
/// artifact generation that contains it. Restore uses this for the native
/// generation manifest before admitting any corpus-sized bytes.
pub fn readFileFromLocationUsingIoLimited(
    alloc: std.mem.Allocator,
    io: std.Io,
    location: *BackupLocation,
    relative_path: []const u8,
    max_bytes: usize,
) ![]u8 {
    try validateArtifactRelativePath(relative_path);
    return switch (location.*) {
        .file => |backup_root| blk: {
            const source_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ backup_root, relative_path });
            defer alloc.free(source_path);
            if (max_bytes == std.math.maxInt(usize)) return error.InvalidBackupManifestLimit;
            var source = if (std.fs.path.isAbsolute(source_path))
                try std.Io.Dir.openFileAbsolute(io, source_path, .{})
            else
                try std.Io.Dir.cwd().openFile(io, source_path, .{});
            defer source.close(io);
            const stat = try source.stat(io);
            if (stat.size > max_bytes) return error.BackupManifestTooLarge;
            break :blk try readFileAbsoluteAllocWithIo(alloc, io, source_path, max_bytes + 1);
        },
        .remote => |*store| try store.readBytesAllocLimited(
            alloc,
            trimLeftSlash(relative_path),
            max_bytes,
        ),
    };
}

/// Copies exactly one manifest-declared artifact directly into an unpublished
/// generation. Size and digest are checked against the bytes written, and a
/// remote object's immutable identity is pinned across bounded range reads.
/// A bounded transfer primitive shared by restartable materializers. The
/// caller owns the returned bytes and pins the final file digest from the
/// authenticated manifest; provider ETags additionally fence each range read.
pub fn verifyShardArtifactIntegrity(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
    shard: *const ShardSnapshot,
) !void {
    if (!isLowerSha256Hex(shard.artifact_sha256)) return error.BackupIntegrityMissing;
    var actual = try artifactIntegrityAlloc(alloc, shared_io, format, artifact_path);
    defer actual.deinit(alloc);
    if (actual.size_bytes != shard.artifact_size_bytes or
        !std.mem.eql(u8, actual.sha256, shard.artifact_sha256))
    {
        return error.BackupArtifactIntegrityMismatch;
    }
}

pub fn verifyRestorableShardArtifactIntegrityWithCancellation(
    alloc: std.mem.Allocator,
    shared_io: ?std.Io,
    format: BackupFormat,
    artifact_path: []const u8,
    shard: *const ShardSnapshot,
    cancellation: CancellationToken,
) !void {
    verifyShardArtifactIntegrityWithCancellation(
        alloc,
        shared_io,
        format,
        artifact_path,
        shard,
        cancellation,
    ) catch |err| switch (err) {
        error.BackupArtifactIntegrityMismatch => {
            if (format != .native or shard.native_manifest_size_bytes == 0 or
                !isLowerSha256Hex(shard.native_manifest_sha256))
            {
                return err;
            }
            var manifest_integrity = try nativeGenerationManifestIntegrityAllocWithCancellation(
                alloc,
                shared_io,
                artifact_path,
                cancellation,
            );
            defer manifest_integrity.deinit(alloc);
            if (manifest_integrity.size_bytes != shard.native_manifest_size_bytes or
                !std.mem.eql(u8, manifest_integrity.sha256, shard.native_manifest_sha256))
            {
                return error.BackupArtifactIntegrityMismatch;
            }
            std.log.warn("native backup tree integrity differs; authenticated generation manifest will classify projection repair", .{});
        },
        else => return err,
    };
}

pub fn validateRestorableManifestLayout(manifest: *const TableBackupManifest) !void {
    if (manifest.shards.len == 0) return error.UnsupportedBackupFormat;
}

pub fn validateSingleRangeRestoreManifestLayout(manifest: *const TableBackupManifest) !void {
    try validateRestorableManifestLayout(manifest);
    if (manifest.shards.len != 1) return error.UnsupportedMultiRangeTable;
}

pub fn cloneAcceptedGenerationSummary(alloc: std.mem.Allocator, entries: []const TableBackupManifest.AcceptedGeneration) ![]const TableBackupManifest.AcceptedGeneration {
    if (entries.len == 0) return &.{};
    const owned = try alloc.alloc(TableBackupManifest.AcceptedGeneration, entries.len);
    var initialized: usize = 0;
    errdefer {
        for (owned[0..initialized]) |entry| {
            alloc.free(entry.child_table_name);
            alloc.free(entry.constraint_name);
        }
        alloc.free(owned);
    }
    for (entries, owned) |entry, *target| {
        const child_name = try alloc.dupe(u8, entry.child_table_name);
        errdefer alloc.free(child_name);
        target.* = .{
            .child_table_id = entry.child_table_id,
            .child_table_name = child_name,
            .constraint_name = try alloc.dupe(u8, entry.constraint_name),
            .active_generation = entry.active_generation,
            .source_scope_digest = entry.source_scope_digest,
        };
        initialized += 1;
    }
    return owned;
}

pub fn shardAdmissionNamespace(table_id: u64, shard: ShardSnapshot) @import("../storage/db/doc_identity_namespace.zig").Namespace {
    return .{
        .table_id = table_id,
        .shard_id = if (shard.doc_identity_shard_id != 0) shard.doc_identity_shard_id else shard.group_id,
        .range_id = if (shard.doc_identity_range_id != 0) shard.doc_identity_range_id else if (shard.range_id != 0) shard.range_id else shard.group_id,
    };
}

test "native dense vector storage authority survives capture clone and restore admission" {
    const a = std.testing.allocator;
    const source: metadata_table_manager.TableRecord = .{ .table_id = 9, .name = "docs", .schema_json = "{}", .indexes_json = "{}", .storage = .{ .dense_embeddings = .vector_store } };
    const shard: ShardSnapshot = .{ .group_id = 8, .start_key = "", .snapshot_path = "daily/groups/8", .artifact_size_bytes = 12, .artifact_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" };
    var original = try createManifest(a, "daily", .native, &source, &.{shard});
    defer original.deinit(a);
    const encoded = try std.json.Stringify.valueAlloc(a, original, .{});
    defer a.free(encoded);
    var restored = try parseTableBackupManifest(a, encoded, "daily");
    defer restored.deinit(a);
    var request = try createTableRequestFromManifest(a, &restored);
    defer request.deinit(a);
    try std.testing.expectEqual(.vector_store, request.storage.?.dense_embeddings);
    try std.testing.expectEqual(@as(u32, 4), restored.format_version);
    restored.format_version = 2;
    try std.testing.expectError(error.UnsupportedBackupFormat, validateTableContentPolicy(&restored));
    restored.native_dense_embeddings = null;
    var historical = try createTableRequestFromManifest(a, &restored);
    defer historical.deinit(a);
    try std.testing.expectEqual(.primary_lsm, historical.storage.?.dense_embeddings);
}

test "external lake restore retains index rebuild obligations without retired publication authority" {
    const alloc = std.testing.allocator;
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","base_source":{"kind":"external","table_id":"lake","format":"parquet","uri":"file:///lake","schema_fingerprint":"schema"},"relational_indexes":[{"name":"amount_idx","keys":[{"column":"amount"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"amount":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const manifest: TableBackupManifest = .{ .format = .portable, .backup_id = "daily", .table_name = "lake", .table_id = 4, .description = "", .schema_json = schema, .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{} };
    const restored = try deriveRestoreTableRecord(alloc, "lake_restored", "file:///backups", &manifest);
    defer metadata_table_manager.freeTable(alloc, restored);
    try std.testing.expectEqualStrings(schema, restored.schema_json);
    try std.testing.expectEqual(@as(usize, 0), restored.lake_index_catalog_json.len);
    try std.testing.expectEqual(@as(usize, 0), restored.read_schema_json.len);
}

test "UNLOGGED schema only snapshot manifest explicitly omits volatile data and rejects invented artifact authority" {
    const a = std.testing.allocator;
    var manifest: TableBackupManifest = .{ .format_version = 3, .content_policy = .schema_only, .persistence_kind = .unlogged, .format = .native, .backup_id = "daily", .table_name = "scratch", .table_id = 9, .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{.{ .group_id = 301, .start_key = "", .snapshot_path = "" }} };
    try validatePublishedTableManifest(a, &manifest, "daily");
    const encoded = try std.json.Stringify.valueAlloc(a, manifest, .{});
    defer a.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"content_policy\":\"schema_only\"") != null);
    var parsed = try std.json.parseFromSlice(TableBackupManifest, a, encoded, .{});
    defer parsed.deinit();
    try validatePublishedTableManifest(a, &parsed.value, "daily");
    manifest.format_version = 2;
    try std.testing.expectError(error.UnsupportedBackupFormat, validatePublishedTableManifest(a, &manifest, "daily"));
    manifest.format_version = 3;
    manifest.persistence_kind = null;
    try std.testing.expectError(error.UnsupportedBackupFormat, validatePublishedTableManifest(a, &manifest, "daily"));
    manifest.persistence_kind = .unlogged;
    manifest.shards = &.{.{ .group_id = 301, .start_key = "", .snapshot_path = "invented/snapshot", .artifact_sha256 = "0123456789012345678901234567890123456789012345678901234567890123" }};
    try std.testing.expectError(error.InvalidBackupRequest, validatePublishedTableManifest(a, &manifest, "daily"));
    var ordinary = manifest;
    ordinary.format_version = 2;
    ordinary.content_policy = .complete;
    ordinary.persistence_kind = null;
    const legacy = try std.json.Stringify.valueAlloc(a, ordinary, .{});
    defer a.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "content_policy") == null);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "persistence_kind") == null);
}

test "UNLOGGED portable logical manifest preserves artifact content and explicitly retains persistence" {
    const a = std.testing.allocator;
    var logical: TableBackupManifest = .{ .format_version = 3, .format = .portable, .content_policy = .complete, .persistence_kind = .unlogged, .backup_id = "daily", .table_name = "scratch", .table_id = 9, .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{.{ .group_id = 301, .start_key = "", .snapshot_path = "daily/301.afb", .artifact_size_bytes = 17, .artifact_sha256 = "0123456789012345678901234567890123456789012345678901234567890123" }} };
    try validatePublishedTableManifest(a, &logical, "daily");
    const encoded = try std.json.Stringify.valueAlloc(a, logical, .{});
    defer a.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"content_policy\":\"complete\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"persistence_kind\":\"unlogged\"") != null);
    logical.content_policy = .schema_only;
    try std.testing.expectError(error.UnsupportedBackupFormat, validatePublishedTableManifest(a, &logical, "daily"));
}

test "privacy restore sanitizes source progress while retaining SQL native index authority" {
    const a = std.testing.allocator;
    const privacy = @import("../privacy/catalog.zig");
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const scratch = region.allocator();
    var resource = try privacy.next(scratch, null, .{ .mode = .monitor, .fields = &.{"status"}, .execution = .{ .batch_items = 1, .max_attempts = 5 } }, null);
    _ = try privacy.startScan(scratch, &resource, "source-cursor", "upper", 1);
    resource.checkpoint_encoding = 1;
    resource.coverage.cursor = "source-census";
    const indexes = try privacy.install(scratch, "{\"status_fts\":{\"type\":\"full_text\",\"field\":\"status\",\"_index_incarnation\":19}}", resource);
    const manifest: TableBackupManifest = .{ .format = .native, .backup_id = "snapshot", .table_name = "rows", .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = indexes, .sql_native_indexes_json = "{\"version\":1,\"names\":[\"status_fts\"]}", .replication_sources_json = "[]", .shards = &.{} };
    var request = try createTableRequestFromManifest(a, &manifest);
    defer request.deinit(a);
    try std.testing.expectEqualStrings(manifest.sql_native_indexes_json, request.sql_native_indexes_json.?);
    var tree = try std.json.parseFromSlice(std.json.Value, a, request.indexes_json.?, .{});
    defer tree.deinit();
    var restored = (try privacy.current(a, tree.value)).?;
    defer restored.deinit();
    try std.testing.expectEqual(resource.policy_version, restored.value.policy_version);
    try std.testing.expectEqual(resource.generation, restored.value.generation);
    try std.testing.expectEqual(@as(u8, 0), restored.value.checkpoint_encoding);
    try std.testing.expect(restored.value.coverage.cursor == null);
    try std.testing.expectEqual(@as(usize, 1), restored.value.scans.len);
    try std.testing.expectEqualStrings("", restored.value.scans[0].from_key);
    try std.testing.expect(tree.value.object.get("status_fts") != null);
}
