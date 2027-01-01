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

//! Native Azure Blob Storage provider over the Blob REST API.
//!
//! Buckets map to containers. A bucket may be a bare container name or the
//! authority of an ADLS URI (`container@account.dfs.core.windows.net`); the
//! latter is accepted only when it names this client's storage account, so a
//! table manifest cannot silently redirect reads to another account.
//!
//! ETags change on every write and conditional headers are enforced atomically
//! for Put Blob, Put Block List and Delete Blob, so they are write revisions.

const std = @import("std");
const platform = @import("antfly_platform");
const httpx = @import("httpx");
const client_mod = @import("client.zig");
const test_support = @import("test_support.zig");
const types = @import("types.zig");
const parallel = @import("parallel.zig");
const transfer = @import("transfer.zig");
const retention_time = @import("retention_time.zig");
pub const auth = @import("azure_auth.zig");

const Allocator = std.mem.Allocator;
const HmacSha256 = std.crypto.auth.hmac.sha2.HmacSha256;

/// First stable version family with inclusive `startFrom` listing.
const api_version = "2023-11-03";
const control_response_limit = 1024 * 1024;
const listing_response_limit = 64 * 1024 * 1024;
const max_list_results: u32 = 5000;

const block_upload_threshold: u64 = transfer.upload_part_bytes;
const min_block_bytes: u64 = 16 * 1024 * 1024;
const max_block_bytes: u64 = 4000 * 1024 * 1024;
const block_alignment: u64 = 1024 * 1024;
const max_blocks: u64 = 50_000;

pub const CredentialSource = enum { default, shared_key, sas, client_secret, workload_identity, managed_identity };

pub const Credentials = struct {
    source: CredentialSource = .default,
    account_key: ?[]u8 = null,
    sas_token: ?[]u8 = null,
    tenant_id: ?[]u8 = null,
    client_id: ?[]u8 = null,
    client_secret: ?[]u8 = null,
    token_file: ?[]u8 = null,
    authority_host: ?[]u8 = null,

    pub fn deinit(self: *Credentials, alloc: Allocator) void {
        inline for (@typeInfo(Credentials).@"struct".field_names) |field| if (comptime !std.mem.eql(u8, field, "source")) {
            if (@field(self, field)) |value| alloc.free(value);
        };
        self.* = undefined;
    }

    /// Reject fields that the selected source would silently ignore.
    pub fn validate(self: Credentials) !void {
        const keyed = self.account_key != null;
        const signed = self.sas_token != null;
        const secret = self.client_secret != null;
        const file = self.token_file != null;
        const tenant = self.tenant_id != null;
        const client = self.client_id != null;
        const authority = self.authority_host != null;
        const valid = switch (self.source) {
            .default => !(keyed or signed or secret or file or tenant or client or authority),
            .shared_key => keyed and !(signed or secret or file or tenant or client or authority),
            .sas => signed and !(keyed or secret or file or tenant or client or authority),
            .client_secret => secret and tenant and client and !(keyed or signed or file),
            // AKS injects the tenant, client, token file and authority.
            .workload_identity => !(keyed or signed or secret),
            .managed_identity => !(keyed or signed or secret or file or tenant or authority),
        };
        if (!valid) return error.InvalidConnectionCredentials;
    }
};

pub const Auth = union(enum) {
    /// Public containers only.
    none,
    /// Decoded account key.
    shared_key: []u8,
    /// Query string without a leading `?`.
    sas: []u8,
    token_source: *auth.TokenSource,

    pub fn deinit(self: *Auth, alloc: Allocator) void {
        switch (self.*) {
            .none => {},
            .shared_key, .sas => |value| {
                std.crypto.secureZero(u8, value);
                alloc.free(value);
            },
            .token_source => |source| source.destroy(),
        }
        self.* = undefined;
    }
};

pub const Config = struct {
    account: []u8,
    /// Blob service endpoint without a trailing slash. Emulators and private
    /// gateways may include a base path such as `/devstoreaccount1`.
    endpoint: []u8,
    auth: Auth = .none,
    request_timeout_ms: ?u64 = null,
    request_deadline_ns: ?u64 = null,
    http_client_config: ?httpx.ClientConfig = null,
    /// Optional borrowed application runtime.
    io: ?std.Io = null,

    pub fn deinit(self: *Config, alloc: Allocator) void {
        alloc.free(self.account);
        alloc.free(self.endpoint);
        self.auth.deinit(alloc);
        self.* = undefined;
    }

    /// Stable digest of the account, endpoint and credential identity. Lets
    /// callers scope caches to a credential without serializing secrets.
    pub fn credentialDigest(self: *const Config) [32]u8 {
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        auth.updateField(&hasher, self.account);
        auth.updateField(&hasher, self.endpoint);
        auth.updateField(&hasher, @tagName(self.auth));
        switch (self.auth) {
            .none => {},
            .shared_key, .sas => |value| auth.updateField(&hasher, value),
            .token_source => |source| source.identity.updateHash(&hasher),
        }
        return hasher.finalResult();
    }
};

const cloud_suffixes = [_][]const u8{ "core.windows.net", "core.usgovcloudapi.net", "core.chinacloudapi.cn" };

/// A parsed bucket. Slices borrow the input.
pub const Location = struct {
    container: []const u8,
    account: ?[]const u8 = null,
    cloud_suffix: ?[]const u8 = null,

    pub fn parse(bucket: []const u8) !Location {
        const at = std.mem.indexOfScalar(u8, bucket, '@') orelse {
            try validateContainer(bucket);
            return .{ .container = bucket };
        };
        const container = bucket[0..at];
        try validateContainer(container);
        const host = bucket[at + 1 ..];
        const dot = std.mem.indexOfScalar(u8, host, '.') orelse return error.InvalidAzureLocation;
        const account = host[0..dot];
        try validateAccount(account);
        const service = host[dot + 1 ..];
        // Never send credentials to an arbitrary host named by a URI.
        for (cloud_suffixes) |suffix| {
            if (!std.mem.endsWith(u8, service, suffix)) continue;
            const kind = service[0 .. service.len - suffix.len];
            if (std.mem.eql(u8, kind, "dfs.") or std.mem.eql(u8, kind, "blob."))
                return .{ .container = container, .account = account, .cloud_suffix = suffix };
        }
        return error.InvalidAzureLocation;
    }

    pub fn endpointAlloc(self: Location, alloc: Allocator) !?[]u8 {
        return try accountEndpointAlloc(alloc, self.account orelse return null, self.cloud_suffix.?);
    }

    /// The same account name in another cloud is a different account. Custom
    /// endpoints (emulators, private gateways) do not identify a cloud.
    fn check(self: Location, account: []const u8, endpoint: []const u8) !void {
        if (!std.mem.eql(u8, self.account orelse return, account)) return error.AzureAccountMismatch;
        const actual = endpointAuthority(endpoint) orelse return;
        if (!std.mem.eql(u8, actual.cloud_suffix, self.cloud_suffix.?)) return error.AzureAccountMismatch;
    }
};

/// Container component used for allowlists; invalid buckets are returned
/// unchanged and rejected later by the client.
pub fn containerName(bucket: []const u8) []const u8 {
    return bucket[0 .. std.mem.indexOfScalar(u8, bucket, '@') orelse bucket.len];
}

/// Account and cloud named by a `https://<account>.blob.<suffix>` endpoint.
fn endpointAuthority(endpoint: []const u8) ?struct { account: []const u8, cloud_suffix: []const u8 } {
    const uri = std.Uri.parse(endpoint) catch return null;
    const host = (uri.host orelse return null).percent_encoded;
    const dot = std.mem.indexOfScalar(u8, host, '.') orelse return null;
    validateAccount(host[0..dot]) catch return null;
    for (cloud_suffixes) |suffix| {
        const service = host[dot + 1 ..];
        if (service.len == "blob.".len + suffix.len and std.mem.startsWith(u8, service, "blob.") and std.mem.endsWith(u8, service, suffix))
            return .{ .account = host[0..dot], .cloud_suffix = suffix };
    }
    return null;
}

fn accountEndpointAlloc(alloc: Allocator, account: []const u8, suffix: []const u8) ![]u8 {
    return std.fmt.allocPrint(alloc, "https://{s}.blob.{s}", .{ account, suffix });
}

pub fn validateAccount(value: []const u8) !void {
    if (value.len < 3 or value.len > 24) return error.InvalidAzureAccount;
    for (value) |byte| if (!std.ascii.isLower(byte) and !std.ascii.isDigit(byte)) return error.InvalidAzureAccount;
}

pub fn validateContainer(value: []const u8) !void {
    if (std.mem.eql(u8, value, "$root") or std.mem.eql(u8, value, "$web")) return;
    if (value.len < 3 or value.len > 63) return error.InvalidAzureContainer;
    for (value, 0..) |byte, index| switch (byte) {
        'a'...'z', '0'...'9' => {},
        '-' => if (index == 0 or index == value.len - 1 or value[index - 1] == '-') return error.InvalidAzureContainer,
        else => return error.InvalidAzureContainer,
    };
}

/// Shared authentication/transport construction for every Azure connection.
/// `account` and `endpoint` override environment defaults. `bucket`, when it
/// carries an account authority, supplies whichever of them is missing and must
/// agree with the rest.
pub fn configAlloc(
    alloc: Allocator,
    credentials: Credentials,
    account_override: ?[]const u8,
    endpoint_override: ?[]const u8,
    bucket: ?[]const u8,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !Config {
    var env = if (credentials.source == .default) try Environment.load(alloc) else Environment{};
    defer env.deinit(alloc);
    return configWithEnvironmentAlloc(alloc, credentials, account_override, endpoint_override, bucket, network_io, filesystem_io, &env);
}

fn configWithEnvironmentAlloc(
    alloc: Allocator,
    credentials: Credentials,
    account_override: ?[]const u8,
    endpoint_override: ?[]const u8,
    bucket: ?[]const u8,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
    env: *const Environment,
) !Config {
    try credentials.validate();
    const location: ?Location = if (bucket) |value| try Location.parse(value) else null;

    const selected = account_override orelse
        (if (location) |value| value.account else null) orelse
        env.account orelse return error.MissingAzureAccount;
    try validateAccount(selected);
    // Static environment credentials belong to one account. Do not offer them
    // to a different account named by the connection or URI, and refuse to
    // guess when nothing says which account they belong to.
    if (env.account == null and (env.account_key != null or env.sas_token != null or (env.endpoint != null and endpoint_override == null)))
        return error.MissingAzureAccount;
    const env_applies = if (env.account) |value| std.mem.eql(u8, value, selected) else false;

    const account = try alloc.dupe(u8, selected);
    errdefer alloc.free(account);
    const endpoint = if (endpoint_override orelse if (env_applies) env.endpoint else null) |value|
        try normalizedEndpointAlloc(alloc, value)
    else if (location) |value|
        (try value.endpointAlloc(alloc)) orelse try accountEndpointAlloc(alloc, selected, cloud_suffixes[0])
    else
        try accountEndpointAlloc(alloc, selected, cloud_suffixes[0]);
    errdefer alloc.free(endpoint);
    if (location) |value| try value.check(selected, endpoint);

    const resolved: Auth = switch (credentials.source) {
        .default => if (env_applies and env.account_key != null)
            .{ .shared_key = try decodeAccountKeyAlloc(alloc, env.account_key.?) }
        else if (env_applies and env.sas_token != null)
            .{ .sas = try normalizedSasAlloc(alloc, env.sas_token.?) }
        else
            .{ .token_source = try tokenSourceAlloc(alloc, try defaultIdentityAlloc(alloc), network_io, filesystem_io) },
        .shared_key => .{ .shared_key = try decodeAccountKeyAlloc(alloc, credentials.account_key.?) },
        .sas => .{ .sas = try normalizedSasAlloc(alloc, credentials.sas_token.?) },
        .client_secret => .{ .token_source = try tokenSourceAlloc(alloc, try auth.Identity.clientSecretAlloc(
            alloc,
            credentials.tenant_id.?,
            credentials.client_id.?,
            credentials.client_secret.?,
            credentials.authority_host,
        ), network_io, filesystem_io) },
        .workload_identity => .{ .token_source = try tokenSourceAlloc(alloc, try workloadIdentityAlloc(alloc, credentials), network_io, filesystem_io) },
        .managed_identity => .{ .token_source = try tokenSourceAlloc(alloc, try auth.Identity.managedIdentityAlloc(alloc, credentials.client_id), network_io, filesystem_io) },
    };
    return .{ .account = account, .endpoint = endpoint, .auth = resolved, .io = network_io };
}

pub fn configFromEnvAlloc(alloc: Allocator, bucket: ?[]const u8, network_io: ?std.Io, filesystem_io: ?std.Io) !Config {
    return configAlloc(alloc, .{}, null, null, bucket, network_io, filesystem_io);
}

fn tokenSourceAlloc(alloc: Allocator, identity: auth.Identity, network_io: ?std.Io, filesystem_io: ?std.Io) !*auth.TokenSource {
    var owned = identity;
    return auth.TokenSource.create(alloc, owned, network_io, filesystem_io) catch |err| {
        owned.deinit(alloc);
        return err;
    };
}

/// Client secret, then AKS workload identity, then managed identity.
fn defaultIdentityAlloc(alloc: Allocator) !auth.Identity {
    const tenant = envValue("AZURE_TENANT_ID");
    const client = envValue("AZURE_CLIENT_ID");
    const authority = envValue("AZURE_AUTHORITY_HOST");
    if (tenant != null and client != null) {
        if (envValue("AZURE_CLIENT_SECRET")) |secret| return auth.Identity.clientSecretAlloc(alloc, tenant.?, client.?, secret, authority);
        if (envValue("AZURE_FEDERATED_TOKEN_FILE")) |file| return auth.Identity.workloadIdentityAlloc(alloc, tenant.?, client.?, file, authority);
    }
    return auth.Identity.managedIdentityAlloc(alloc, client);
}

fn workloadIdentityAlloc(alloc: Allocator, credentials: Credentials) !auth.Identity {
    return auth.Identity.workloadIdentityAlloc(
        alloc,
        credentials.tenant_id orelse envValue("AZURE_TENANT_ID") orelse return error.MissingAzureWorkloadIdentity,
        credentials.client_id orelse envValue("AZURE_CLIENT_ID") orelse return error.MissingAzureWorkloadIdentity,
        credentials.token_file orelse envValue("AZURE_FEDERATED_TOKEN_FILE") orelse return error.MissingAzureWorkloadIdentity,
        credentials.authority_host orelse envValue("AZURE_AUTHORITY_HOST"),
    );
}

const Environment = struct {
    account: ?[]u8 = null,
    account_key: ?[]u8 = null,
    sas_token: ?[]u8 = null,
    endpoint: ?[]u8 = null,

    fn load(alloc: Allocator) !Environment {
        var self: Environment = if (envValue("AZURE_STORAGE_CONNECTION_STRING")) |value| try parseConnectionStringAlloc(alloc, value) else .{};
        errdefer self.deinit(alloc);
        try self.deriveAccount(alloc);
        if (self.account == null) if (envValue("AZURE_STORAGE_ACCOUNT") orelse envValue("AZURE_STORAGE_ACCOUNT_NAME")) |value| {
            self.account = try alloc.dupe(u8, value);
        };
        if (self.account_key == null and self.sas_token == null) {
            if (envValue("AZURE_STORAGE_KEY") orelse envValue("AZURE_STORAGE_ACCOUNT_KEY")) |value| {
                self.account_key = try alloc.dupe(u8, value);
            } else if (envValue("AZURE_STORAGE_SAS_TOKEN")) |value| self.sas_token = try alloc.dupe(u8, value);
        }
        if (self.endpoint == null) if (envValue("AZURE_STORAGE_BLOB_ENDPOINT")) |value| {
            self.endpoint = try alloc.dupe(u8, value);
        };
        try self.deriveAccount(alloc);
        return self;
    }

    /// SAS connection strings from the portal name the account only in BlobEndpoint.
    fn deriveAccount(self: *Environment, alloc: Allocator) !void {
        if (self.account != null) return;
        const authority = endpointAuthority(self.endpoint orelse return) orelse return;
        self.account = try alloc.dupe(u8, authority.account);
    }

    fn deinit(self: *Environment, alloc: Allocator) void {
        inline for (@typeInfo(Environment).@"struct".field_names) |field| if (@field(self, field)) |value| alloc.free(value);
        self.* = undefined;
    }
};

fn parseConnectionStringAlloc(alloc: Allocator, value: []const u8) !Environment {
    var self: Environment = .{};
    errdefer self.deinit(alloc);
    var scheme: []const u8 = "https";
    var suffix: []const u8 = cloud_suffixes[0];
    var parts = std.mem.splitScalar(u8, value, ';');
    while (parts.next()) |part| {
        if (part.len == 0) continue;
        const eq = std.mem.indexOfScalar(u8, part, '=') orelse return error.InvalidAzureConnectionString;
        const name = part[0..eq];
        const setting = part[eq + 1 ..];
        const slot: *?[]u8 = if (std.ascii.eqlIgnoreCase(name, "AccountName"))
            &self.account
        else if (std.ascii.eqlIgnoreCase(name, "AccountKey"))
            &self.account_key
        else if (std.ascii.eqlIgnoreCase(name, "SharedAccessSignature"))
            &self.sas_token
        else if (std.ascii.eqlIgnoreCase(name, "BlobEndpoint"))
            &self.endpoint
        else {
            if (std.ascii.eqlIgnoreCase(name, "DefaultEndpointsProtocol")) scheme = setting;
            if (std.ascii.eqlIgnoreCase(name, "EndpointSuffix")) suffix = setting;
            continue;
        };
        if (slot.* != null) return error.InvalidAzureConnectionString;
        slot.* = try alloc.dupe(u8, setting);
    }
    if (self.endpoint == null) if (self.account) |account| {
        self.endpoint = try std.fmt.allocPrint(alloc, "{s}://{s}.blob.{s}", .{ scheme, account, suffix });
    };
    return self;
}

fn envValue(comptime name: []const u8) ?[]const u8 {
    const value: []const u8 = platform.env.getenv(name ++ "\x00") orelse return null;
    return if (value.len == 0) null else value;
}

fn normalizedEndpointAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    const trimmed = std.mem.trimEnd(u8, value, "/");
    const parsed = std.Uri.parse(trimmed) catch return error.InvalidAzureEndpoint;
    if (!std.mem.eql(u8, parsed.scheme, "https") and !std.mem.eql(u8, parsed.scheme, "http")) return error.InvalidAzureEndpoint;
    if (parsed.host == null or parsed.user != null or parsed.password != null or parsed.query != null or parsed.fragment != null) return error.InvalidAzureEndpoint;
    return alloc.dupe(u8, trimmed);
}

fn normalizedSasAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    const trimmed = std.mem.trimStart(u8, std.mem.trim(u8, value, &std.ascii.whitespace), "?");
    if (trimmed.len == 0 or std.mem.indexOf(u8, trimmed, "sig=") == null) return error.InvalidAzureCredentials;
    for (trimmed) |byte| if (byte <= 0x20 or byte >= 0x7f or byte == '#') return error.InvalidAzureCredentials;
    return alloc.dupe(u8, trimmed);
}

fn decodeAccountKeyAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    const trimmed = std.mem.trim(u8, value, &std.ascii.whitespace);
    const size = std.base64.standard.Decoder.calcSizeForSlice(trimmed) catch return error.InvalidAzureCredentials;
    if (size == 0) return error.InvalidAzureCredentials;
    const key = try alloc.alloc(u8, size);
    errdefer alloc.free(key);
    std.base64.standard.Decoder.decode(key, trimmed) catch return error.InvalidAzureCredentials;
    return key;
}

pub const HttpMethod = enum { GET, HEAD, PUT, DELETE };
pub const HeaderPair = [2][]const u8;
const QueryPair = [2][]const u8;

pub const TransportResponse = struct {
    status: u16,
    body: []u8,
    etag: ?[]u8 = null,
    version_id: ?[]u8 = null,
    content_type: ?[]u8 = null,
    /// MD5 of the whole blob, never of a range.
    content_md5: ?[]u8 = null,
    error_code: ?[]u8 = null,
    last_modified: ?[]u8 = null,
    server_date: ?[]u8 = null,
    content_length: ?u64 = null,
    content_range: ?types.ContentRange = null,
    /// Only account and Data Lake file system properties report this.
    hierarchical_namespace: ?bool = null,

    pub fn deinit(self: *TransportResponse, alloc: Allocator) void {
        alloc.free(self.body);
        inline for (.{ "etag", "version_id", "content_type", "content_md5", "error_code", "last_modified", "server_date" }) |name| {
            if (@field(self, name)) |value| alloc.free(value);
        }
        self.* = undefined;
    }

    fn hasCode(self: *const TransportResponse, code: []const u8) bool {
        return std.mem.eql(u8, self.error_code orelse return false, code);
    }
};

pub const TransportRequest = struct {
    method: HttpMethod,
    url: []const u8,
    headers: []const HeaderPair,
    body: ?[]const u8 = null,
    max_response_size: ?usize = null,
    deadline_ns: ?u64 = null,
    cancellation: ?types.CancellationToken = null,
};
const RequestFn = *const fn (?*anyopaque, Allocator, TransportRequest) anyerror!TransportResponse;

const HttpxTransport = struct {
    alloc: Allocator,
    io_impl: ?*std.Io.Threaded,
    client: httpx.Client,

    fn init(alloc: Allocator, cfg: Config) !HttpxTransport {
        var client_config = try @import("storage_tls.zig").forEndpoints("AZURE_BLOB", cfg.http_client_config, &.{cfg.endpoint});
        const io_impl: ?*std.Io.Threaded = if (cfg.io == null) blk: {
            const owned = try alloc.create(std.Io.Threaded);
            owned.* = std.Io.Threaded.init(alloc, .{});
            break :blk owned;
        } else null;
        if (cfg.request_timeout_ms) |timeout_ms| client_config.timeouts = .{
            .connect_ms = timeout_ms,
            .read_ms = timeout_ms,
            .write_ms = timeout_ms,
            .request_ms = timeout_ms,
        };
        client_config.max_error_response_size = 4096;
        client_config.redirect_policy = .noFollow();
        client_config.cookies_enabled = false;
        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .client = httpx.Client.initWithConfig(alloc, cfg.io orelse io_impl.?.io(), client_config),
        };
    }

    pub fn deinit(self: *HttpxTransport) void {
        self.client.deinit();
        if (self.io_impl) |io_impl| {
            io_impl.deinit();
            self.alloc.destroy(io_impl);
        }
        self.* = undefined;
    }

    fn request(raw: ?*anyopaque, alloc: Allocator, req: TransportRequest) !TransportResponse {
        const self: *HttpxTransport = @ptrCast(@alignCast(raw.?));
        const control = auth.RequestControl{ .deadline_ns = req.deadline_ns };
        var response = self.client.request(switch (req.method) {
            .GET => .GET,
            .HEAD => .HEAD,
            .PUT => .PUT,
            .DELETE => .DELETE,
        }, req.url, .{
            .headers = req.headers,
            // Synchronous execution joins every attempt before returning.
            .borrowed_body = req.body,
            .timeout_ms = try control.remainingTimeoutMs(),
            .max_response_size = req.max_response_size,
            .cancellation = httpxToken(req.cancellation),
        }) catch |err| return if (err == error.Cancelled) error.Canceled else err;
        defer response.deinit();

        var result = TransportResponse{ .status = response.status.code, .body = try response.takeBodyAlloc(alloc) };
        errdefer result.deinit(alloc);
        const partial = response.status.code == 206;
        inline for (.{
            .{ "etag", "ETag" },
            .{ "version_id", "x-ms-version-id" },
            .{ "content_type", "Content-Type" },
            .{ "error_code", "x-ms-error-code" },
            .{ "last_modified", "Last-Modified" },
            .{ "server_date", "Date" },
        }) |entry| if (response.headers.get(entry[1])) |value| {
            @field(result, entry[0]) = try alloc.dupe(u8, value);
        };
        if (response.headers.get(if (partial) "x-ms-blob-content-md5" else "Content-MD5")) |value| result.content_md5 = try alloc.dupe(u8, value);
        if (response.headers.get("Content-Length")) |value| result.content_length = std.fmt.parseInt(u64, value, 10) catch null;
        for ([_][]const u8{ "x-ms-namespace-enabled", "x-ms-is-hns-enabled" }) |name| if (response.headers.get(name)) |value| {
            if (std.ascii.eqlIgnoreCase(value, "true")) result.hierarchical_namespace = true;
            if (std.ascii.eqlIgnoreCase(value, "false")) result.hierarchical_namespace = false;
        };
        if (partial) if (response.headers.get("Content-Range")) |value| {
            result.content_range = try types.ContentRange.parse(value);
        };
        return result;
    }
};

fn httpxToken(cancellation: ?types.CancellationToken) ?httpx.CancellationToken {
    const token = cancellation orelse return null;
    return httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn);
}

const Request = struct {
    method: HttpMethod,
    bucket: []const u8,
    key: ?[]const u8 = null,
    query: []const QueryPair = &.{},
    headers: []const HeaderPair = &.{},
    body: ?[]const u8 = null,
    content_type: ?[]const u8 = null,
    limit: ?usize = control_response_limit,
    cancellation: ?types.CancellationToken = null,
    /// Another service of the same account, with the same base path.
    endpoint: ?[]const u8 = null,
};

pub const Client = struct {
    alloc: Allocator,
    cfg: Config,
    request_ctx: ?*anyopaque,
    request_fn: RequestFn,
    owned_httpx: ?*HttpxTransport,

    /// Takes ownership of `cfg` only on success.
    pub fn init(alloc: Allocator, cfg: Config) !Client {
        const transport = try alloc.create(HttpxTransport);
        errdefer alloc.destroy(transport);
        transport.* = try HttpxTransport.init(alloc, cfg);
        return .{ .alloc = alloc, .cfg = cfg, .request_ctx = transport, .request_fn = HttpxTransport.request, .owned_httpx = transport };
    }

    pub fn initWithRequestFn(alloc: Allocator, cfg: Config, request_ctx: ?*anyopaque, request_fn: RequestFn) Client {
        return .{ .alloc = alloc, .cfg = cfg, .request_ctx = request_ctx, .request_fn = request_fn, .owned_httpx = null };
    }

    /// Bound the next operation of a client kept across operations. Requires an
    /// owned transport with no request in flight.
    pub fn rearm(self: *Client, timeout_ms: u64, deadline_ns: ?u64, body_allocator: ?Allocator) void {
        self.cfg.request_timeout_ms = timeout_ms;
        self.cfg.request_deadline_ns = deadline_ns;
        const transport = self.owned_httpx.?;
        transport.client.config.http1_response_body_allocator = body_allocator;
        transport.client.config.timeouts = .{
            .connect_ms = timeout_ms,
            .read_ms = timeout_ms,
            .write_ms = timeout_ms,
            .request_ms = timeout_ms,
        };
    }

    pub fn deinit(self: *Client) void {
        if (self.owned_httpx) |transport| {
            transport.deinit();
            self.alloc.destroy(transport);
        }
        self.cfg.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn client(self: *Client) client_mod.Client {
        return .{ .allocator = self.alloc, .ptr = self, .vtable = if (self.owned_httpx != null) &parallel_vtable else &vtable };
    }

    fn containerFor(self: *const Client, bucket: []const u8) ![]const u8 {
        const location = try Location.parse(bucket);
        try location.check(self.cfg.account, self.cfg.endpoint);
        return location.container;
    }

    fn perform(self: *Client, alloc: Allocator, req: Request) !TransportResponse {
        if (req.cancellation) |token| try token.check();
        const control = auth.RequestControl{
            .deadline_ns = self.cfg.request_deadline_ns orelse if (self.cfg.request_timeout_ms) |ms|
                (if (ms == 0) null else platform.time.monotonicNs() +| (ms *| std.time.ns_per_ms))
            else
                null,
            .cancellation = httpxToken(req.cancellation),
        };
        var arena_state = std.heap.ArenaAllocator.init(alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        const container = try self.containerFor(req.bucket);
        const path = if (req.key) |key|
            try std.fmt.allocPrint(arena, "/{s}/{s}", .{ container, try percentEncodeAlloc(arena, key, true) })
        else
            try std.fmt.allocPrint(arena, "/{s}", .{container});
        var url: std.ArrayList(u8) = .empty;
        try url.print(arena, "{s}{s}", .{ req.endpoint orelse self.cfg.endpoint, path });
        for (req.query, 0..) |pair, index| try url.print(arena, "{c}{s}={s}", .{ @as(u8, if (index == 0) '?' else '&'), pair[0], try percentEncodeAlloc(arena, pair[1], false) });

        var headers: std.ArrayList(HeaderPair) = .empty;
        try headers.append(arena, .{ "x-ms-version", api_version });
        try headers.appendSlice(arena, req.headers);
        if (req.content_type) |value| try headers.append(arena, .{ "Content-Type", value });
        var bearer: ?[]u8 = null;
        defer if (bearer) |value| std.crypto.secureZero(u8, value);
        switch (self.cfg.auth) {
            .none => {},
            .sas => |token| try url.print(arena, "{c}{s}", .{ @as(u8, if (req.query.len == 0) '?' else '&'), token }),
            .token_source => |source| {
                const token = source.accessTokenAlloc(arena, control) catch |err| return if (err == error.Cancelled) error.Canceled else err;
                defer std.crypto.secureZero(u8, token);
                bearer = try std.fmt.allocPrint(arena, "Bearer {s}", .{token});
                try headers.append(arena, .{ "Authorization", bearer.? });
            },
            .shared_key => |key| {
                const now: u64 = @intCast(@divTrunc(platform.time.realtimeNs(), std.time.ns_per_s));
                try headers.append(arena, .{ "x-ms-date", try httpDateAlloc(arena, now) });
                const to_sign = try stringToSignAlloc(arena, self.cfg.account, self.cfg.endpoint, path, req, headers.items);
                var mac: [HmacSha256.mac_length]u8 = undefined;
                HmacSha256.create(&mac, to_sign, key);
                var encoded: [std.base64.standard.Encoder.calcSize(mac.len)]u8 = undefined;
                try headers.append(arena, .{ "Authorization", try std.fmt.allocPrint(arena, "SharedKey {s}:{s}", .{ self.cfg.account, std.base64.standard.Encoder.encode(&encoded, &mac) }) });
            },
        }
        try control.check();
        return self.request_fn(self.request_ctx, alloc, .{
            .method = req.method,
            .url = url.items,
            .headers = headers.items,
            .body = req.body,
            .max_response_size = req.limit,
            .deadline_ns = control.deadline_ns,
            .cancellation = req.cancellation,
        });
    }

    fn bucketExists(self: *Client, bucket: []const u8, opts: types.BucketOptions) !bool {
        var response = try self.perform(self.alloc, .{ .method = .HEAD, .bucket = bucket, .query = &.{.{ "restype", "container" }}, .cancellation = opts.cancellation });
        defer response.deinit(self.alloc);
        switch (response.status) {
            200 => return true,
            404 => return false,
            // A container-scoped SAS cannot read container properties, but a
            // usable one can list. Other denials stay authorization failures.
            403 => if (self.cfg.auth != .sas) return statusError(&response),
            else => return statusError(&response),
        }
        var listed = try self.perform(self.alloc, .{
            .method = .GET,
            .bucket = bucket,
            .query = &.{ .{ "restype", "container" }, .{ "comp", "list" }, .{ "maxresults", "1" } },
            .cancellation = opts.cancellation,
        });
        defer listed.deinit(self.alloc);
        return switch (listed.status) {
            200 => true,
            404 => false,
            else => statusError(&listed),
        };
    }

    fn makeBucket(self: *Client, bucket: []const u8, opts: types.BucketOptions) !void {
        var response = try self.perform(self.alloc, .{ .method = .PUT, .bucket = bucket, .query = &.{.{ "restype", "container" }}, .body = "", .cancellation = opts.cancellation });
        defer response.deinit(self.alloc);
        if (response.status == 201 or response.hasCode("ContainerAlreadyExists")) return;
        return statusError(&response);
    }

    /// Shared by Put Blob and Put Block List, which enforce the same
    /// preconditions atomically at publication.
    fn publishHeaders(arena: Allocator, opts: types.PutOptions) !std.ArrayList(HeaderPair) {
        if (opts.if_match_etag != null and opts.if_none_match) return error.InvalidArgument;
        var headers: std.ArrayList(HeaderPair) = .empty;
        if (opts.if_match_etag) |etag| try headers.append(arena, .{ "If-Match", try quotedEtagAlloc(arena, etag) });
        if (opts.if_none_match) try headers.append(arena, .{ "If-None-Match", "*" });
        // Informational only: Azure does not verify custom metadata.
        if (opts.checksum_sha256_hex) |checksum| {
            if (checksum.len != 64) return error.InvalidChecksum;
            for (checksum) |byte| if (!std.ascii.isHex(byte)) return error.InvalidChecksum;
            try headers.append(arena, .{ "x-ms-meta-antfly_sha256", checksum });
        }
        return headers;
    }

    fn publishResult(alloc: Allocator, response: *const TransportResponse, opts: types.PutOptions) !types.PutResult {
        if (response.status != 201) {
            // Creates against an existing blob report 409 as well as 412.
            if (opts.if_none_match and response.hasCode("BlobAlreadyExists")) return error.PreconditionFailed;
            return statusError(response);
        }
        const etag = if (response.etag) |value| try alloc.dupe(u8, stripQuotes(value)) else null;
        errdefer if (etag) |value| alloc.free(value);
        return .{ .etag = etag, .version_id = if (response.version_id) |value| try alloc.dupe(u8, value) else null };
    }

    fn putObject(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, opts: types.PutOptions) !types.PutResult {
        try validateKey(key);
        var arena_state = std.heap.ArenaAllocator.init(alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var headers = try publishHeaders(arena, opts);
        try headers.append(arena, .{ "x-ms-blob-type", "BlockBlob" });
        var response = try self.perform(alloc, .{
            .method = .PUT,
            .bucket = bucket,
            .key = key,
            .headers = headers.items,
            .body = body,
            .content_type = opts.content_type orelse "application/octet-stream",
            .cancellation = opts.cancellation,
        });
        defer response.deinit(alloc);
        return publishResult(alloc, &response, opts);
    }

    const BlockUpload = struct {
        client: *Client,
        alloc: Allocator,
        io: std.Io,
        source: types.UploadSource,
        source_mutex: *std.Io.Mutex,
        bucket: []const u8,
        key: []const u8,
        block_bytes: u64,
        nonce: [8]u8,

        const Id = [std.base64.standard.Encoder.calcSize(12)]u8;

        /// Azure requires every block ID of one blob to have the same length.
        fn blockId(self: *const BlockUpload, index: usize, buffer: *Id) []const u8 {
            var raw: [12]u8 = undefined;
            @memcpy(raw[0..8], &self.nonce);
            std.mem.writeInt(u32, raw[8..], @intCast(index), .big);
            return std.base64.standard.Encoder.encode(buffer, &raw);
        }

        pub fn run(self: *const BlockUpload, index: usize, buffer: []u8, cancellation: ?types.CancellationToken) !void {
            const offset = index * self.block_bytes;
            const block = buffer[0..@intCast(@min(self.source.size - offset, self.block_bytes))];
            try self.source.readPart(self.io, self.source_mutex, offset, block, cancellation);
            var id: Id = undefined;
            var response = try self.client.perform(self.alloc, .{
                .method = .PUT,
                .bucket = self.bucket,
                .key = self.key,
                .query = &.{ .{ "comp", "block" }, .{ "blockid", self.blockId(index, &id) } },
                .body = block,
                .cancellation = cancellation,
            });
            defer response.deinit(self.alloc);
            if (response.status != 201) return statusError(&response);
        }
    };

    fn putFileWithThreshold(
        self: *Client,
        alloc: Allocator,
        io: std.Io,
        bucket: []const u8,
        key: []const u8,
        src_path: []const u8,
        opts: types.PutOptions,
        threshold: u64,
        minimum_block: u64,
    ) !types.PutResult {
        try validateKey(key);
        if (opts.cancellation) |token| try token.check();
        const source = if (std.fs.path.isAbsolute(src_path))
            try std.Io.Dir.openFileAbsolute(io, src_path, .{})
        else
            try std.Io.Dir.cwd().openFile(io, src_path, .{});
        defer source.close(io);
        var pinned = try types.FileUploadSource.init(io, source);
        return self.putSourceWithThreshold(alloc, bucket, key, pinned.source(), opts, threshold, minimum_block);
    }

    fn putSourceWithThreshold(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8, source: types.UploadSource, opts: types.PutOptions, threshold: u64, minimum_block: u64) !types.PutResult {
        try validateKey(key);
        if (opts.cancellation) |token| try token.check();
        if (source.size <= threshold) {
            const body = try alloc.alloc(u8, @intCast(source.size));
            defer alloc.free(body);
            defer std.crypto.secureZero(u8, body);
            try source.readExact(0, body, opts.cancellation);
            try source.verifyEnd(opts.cancellation);
            return self.putObject(alloc, bucket, key, body, opts);
        }

        const required = ((source.size - 1) / max_blocks) + 1;
        const block_bytes = @max(minimum_block, std.mem.alignForward(u64, required, block_alignment));
        if (block_bytes > max_block_bytes) return error.ObjectTooLarge;

        var arena_state = std.heap.ArenaAllocator.init(alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var headers = try publishHeaders(arena, opts);
        try headers.append(arena, .{ "x-ms-blob-content-type", opts.content_type orelse "application/octet-stream" });

        // Uncommitted blocks share one namespace per blob name. A nonce keeps
        // concurrent uploads from mixing bytes. Azure discards uncommitted
        // blocks after a week, so failures need no cleanup request.
        var nonce: [8]u8 = undefined;
        var fallback: std.Io.Threaded = undefined;
        const supplied = erasedRequestIo(self) orelse self.cfg.io;
        const io = supplied orelse blk: {
            fallback = std.Io.Threaded.init(alloc, .{});
            break :blk fallback.io();
        };
        defer if (supplied == null) fallback.deinit();
        io.random(&nonce);
        var source_mutex: std.Io.Mutex = .init;
        const upload: BlockUpload = .{
            .client = self,
            .alloc = alloc,
            .io = io,
            .source = source,
            .source_mutex = &source_mutex,
            .bucket = bucket,
            .key = key,
            .block_bytes = block_bytes,
            .nonce = nonce,
        };
        const block_count: u32 = @intCast(((source.size - 1) / block_bytes) + 1);
        try parallel.forEach(&upload, .{
            .alloc = alloc,
            .io = if (self.owned_httpx) |transport| transport.client.io else null,
            .workers = transfer.partWorkers(block_bytes),
            .count = block_count,
            .buffer_bytes = @intCast(@min(block_bytes, source.size)),
            .cancellation = opts.cancellation,
        });
        try source.verifyEnd(opts.cancellation);
        var commit: std.ArrayList(u8) = .empty;
        try commit.appendSlice(arena, "<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
        for (0..block_count) |index| {
            var id: BlockUpload.Id = undefined;
            try commit.print(arena, "<Uncommitted>{s}</Uncommitted>", .{upload.blockId(index, &id)});
        }
        try commit.appendSlice(arena, "</BlockList>");
        var response = try self.perform(alloc, .{
            .method = .PUT,
            .bucket = bucket,
            .key = key,
            .query = &.{.{ "comp", "blocklist" }},
            .headers = headers.items,
            .body = commit.items,
            .content_type = "application/xml",
            .cancellation = opts.cancellation,
        });
        defer response.deinit(alloc);
        // Another commit to the same name discards this upload's blocks.
        if (response.hasCode("InvalidBlockList")) {
            if (try self.lostPrecondition(alloc, bucket, key, opts)) return error.PreconditionFailed;
            return error.Conflict;
        }
        return publishResult(alloc, &response, opts);
    }

    /// Whether the blob's current state already rules out a conditional publish.
    fn lostPrecondition(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.PutOptions) !bool {
        if (!opts.if_none_match and opts.if_match_etag == null) return false;
        var current = self.statObject(alloc, bucket, key, .{ .cancellation = opts.cancellation }) catch |err| switch (err) {
            error.FileNotFound => return !opts.if_none_match,
            else => return err,
        };
        defer current.deinit(alloc);
        const expected = opts.if_match_etag orelse return true;
        return !std.mem.eql(u8, stripQuotes(expected), current.etag orelse return true);
    }

    fn getObject(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.GetOptions) !types.GetResult {
        try validateKey(key);
        if (opts.part_number) |part_number| if (part_number != 1) return error.InvalidPartNumber;
        var arena_state = std.heap.ArenaAllocator.init(alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var headers: std.ArrayList(HeaderPair) = .empty;
        if (opts.if_match_etag) |etag| try headers.append(arena, .{ "If-Match", try quotedEtagAlloc(arena, etag) });
        if (opts.range) |range| try headers.append(arena, .{ "Range", if (range.length) |length|
            (if (length == 0) return error.InvalidRange else try std.fmt.allocPrint(arena, "bytes={d}-{d}", .{ range.offset, range.offset +| (length - 1) }))
        else
            try std.fmt.allocPrint(arena, "bytes={d}-", .{range.offset}) });

        // Get Blob returns body and properties of one version atomically, so
        // no separate metadata probe is needed.
        var response = try self.perform(alloc, .{
            .method = .GET,
            .bucket = bucket,
            .key = key,
            .query = if (opts.version_id) |version| &.{.{ "versionid", version }} else &.{},
            .headers = headers.items,
            .limit = opts.max_response_bytes,
            .cancellation = opts.cancellation,
        });
        defer response.deinit(alloc);
        if (response.status != 200 and response.status != 206) return statusError(&response);
        if (opts.if_match_etag) |expected| {
            if (!types.sameEntityTag(expected, response.etag)) return error.PreconditionFailed;
        }
        var metadata = try metadataAlloc(alloc, bucket, key, opts.version_id, &response, response.body.len);
        errdefer metadata.deinit(alloc);
        const body = response.body;
        response.body = &.{};
        return .{
            .conditional_etag_verified = opts.if_match_etag != null,
            .body = body,
            .metadata = metadata,
            .response_status = response.status,
            .response_etag_strong = types.isStrongEtag(response.etag),
            .response_range = response.content_range,
        };
    }

    fn metadataAlloc(alloc: Allocator, bucket: []const u8, key: []const u8, requested_version: ?[]const u8, response: *const TransportResponse, content_length: u64) !types.ObjectMetadata {
        // A server that ignores `versionid` answers with the current blob, so a
        // pinned read needs the response to name its version.
        if (requested_version) |expected| {
            const actual = response.version_id orelse return error.InvalidAzureResponse;
            if (!std.mem.eql(u8, expected, actual)) return error.PreconditionFailed;
        }
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        const owned_key = try alloc.dupe(u8, key);
        errdefer alloc.free(owned_key);
        const etag = if (response.etag) |value| try alloc.dupe(u8, stripQuotes(value)) else null;
        errdefer if (etag) |value| alloc.free(value);
        const version_id = if (response.version_id) |value| try alloc.dupe(u8, value) else null;
        errdefer if (version_id) |value| alloc.free(value);
        const content_type = if (response.content_type) |value| try alloc.dupe(u8, value) else null;
        errdefer if (content_type) |value| alloc.free(value);
        const modified: ?u64 = if (response.last_modified) |value| retention_time.httpDate(value) else null;
        return .{
            .bucket = owned_bucket,
            .key = owned_key,
            .etag = etag,
            .version_id = version_id,
            .checksum = if (response.content_md5) |value| .{ .algorithm = .md5_base64, .value = try alloc.dupe(u8, value) } else null,
            .content_length = content_length,
            .content_type = content_type,
            .last_modified_unix_ms = if (modified) |value| std.math.cast(i64, value) else null,
        };
    }

    fn statObject(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        try validateKey(key);
        var response = try self.perform(alloc, .{
            .method = .HEAD,
            .bucket = bucket,
            .key = key,
            .query = if (opts.version_id) |version| &.{.{ "versionid", version }} else &.{},
            .cancellation = opts.cancellation,
        });
        defer response.deinit(alloc);
        if (response.status != 200) return statusError(&response);
        return metadataAlloc(alloc, bucket, key, opts.version_id, &response, response.content_length orelse return error.InvalidAzureResponse);
    }

    fn getObjectAttributes(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectAttributes {
        var metadata = try self.statObject(alloc, bucket, key, .{});
        errdefer metadata.deinit(alloc);
        const parts = try alloc.alloc(types.ObjectPart, 1);
        errdefer alloc.free(parts);
        parts[0] = .{ .part_number = 1, .size = metadata.content_length, .etag = if (metadata.etag) |value| try alloc.dupe(u8, value) else null };
        alloc.free(metadata.bucket);
        alloc.free(metadata.key);
        if (metadata.checksum) |*checksum| checksum.deinit(alloc);
        return .{ .etag = metadata.etag, .version_id = metadata.version_id, .content_length = metadata.content_length, .content_type = metadata.content_type, .parts = parts };
    }

    fn deleteObject(self: *Client, bucket: []const u8, key: []const u8, opts: types.DeleteOptions) !void {
        try validateKey(key);
        const etag = if (opts.if_match_etag) |value| try quotedEtagAlloc(self.alloc, value) else null;
        defer if (etag) |value| self.alloc.free(value);
        var response = try self.perform(self.alloc, .{
            .method = .DELETE,
            .bucket = bucket,
            .key = key,
            .query = if (opts.version_id) |version| &.{.{ "versionid", version }} else &.{},
            .headers = if (etag) |value| &.{.{ "If-Match", value }} else &.{},
            .cancellation = opts.cancellation,
        });
        defer response.deinit(self.alloc);
        if (response.status != 202) return statusError(&response);
    }

    fn listObjects(self: *Client, alloc: Allocator, bucket: []const u8, opts: types.ListOptions) !types.ListResult {
        var marker: ?[]u8 = if (opts.continuation_token) |value| try alloc.dupe(u8, value) else null;
        defer if (marker) |value| alloc.free(value);
        while (true) {
            var page = try self.listPage(alloc, bucket, opts, marker);
            errdefer page.deinit(alloc);
            // `startFrom` is inclusive, and emulators ignore it.
            if (opts.start_after) |start_after| try dropThrough(alloc, &page, start_after);
            // Azure may return an empty page with more to follow, and the
            // filters here can empty one. Callers read an empty page as the end.
            const next = page.next_continuation_token orelse return page;
            if (page.entries.len != 0 or page.common_prefixes.len != 0) return page;
            if (marker) |previous| {
                if (std.mem.eql(u8, previous, next)) return error.InvalidContinuationToken;
                alloc.free(previous);
            }
            marker = next;
            page.next_continuation_token = null;
            page.deinit(alloc);
        }
    }

    fn listPage(self: *Client, alloc: Allocator, bucket: []const u8, opts: types.ListOptions, marker: ?[]const u8) !types.ListResult {
        var buffer: [7]QueryPair = undefined;
        var query: std.ArrayList(QueryPair) = .initBuffer(&buffer);
        query.appendSliceAssumeCapacity(&.{ .{ "restype", "container" }, .{ "comp", "list" } });
        var limit_buffer: [16]u8 = undefined;
        query.appendAssumeCapacity(.{ "maxresults", try std.fmt.bufPrint(&limit_buffer, "{d}", .{@min(opts.max_keys, max_list_results)}) });
        if (opts.prefix.len != 0) query.appendAssumeCapacity(.{ "prefix", opts.prefix });
        const delimited = !opts.recursive and opts.delimiter.len != 0;
        if (delimited) query.appendAssumeCapacity(.{ "delimiter", opts.delimiter });
        if (marker) |value| {
            query.appendAssumeCapacity(.{ "marker", value });
        } else if (opts.start_after) |value| {
            // Only an optimization, and only defined inside a flat prefix range.
            if (!delimited and value.len != 0 and std.mem.startsWith(u8, value, opts.prefix)) query.appendAssumeCapacity(.{ "startFrom", value });
        }
        var response = try self.perform(alloc, .{ .method = .GET, .bucket = bucket, .query = query.items, .limit = listing_response_limit, .cancellation = opts.cancellation });
        defer response.deinit(alloc);
        return switch (response.status) {
            200 => parseListAlloc(alloc, response.body),
            404 => .{ .entries = try alloc.alloc(types.ListEntry, 0) },
            else => statusError(&response),
        };
    }

    /// The cursor's first byte is the listing phase: versions and snapshots,
    /// snapshots alone where versioning does not exist, then paths which a
    /// hierarchical namespace soft-deleted, which only `showonly` reports.
    /// Azure keeps listing retained copies after soft delete is disabled.
    fn listStoredCopies(self: *Client, alloc: Allocator, bucket: []const u8, opts: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
        var phase: u8 = 'v';
        var marker: []const u8 = "";
        if (opts.continuation_token) |token| {
            if (token.len == 0) return error.InvalidContinuationToken;
            phase = token[0];
            marker = token[1..];
        }
        while (true) {
            var buffer: [6]QueryPair = undefined;
            var query: std.ArrayList(QueryPair) = .initBuffer(&buffer);
            var limit_buffer: [16]u8 = undefined;
            query.appendSliceAssumeCapacity(&.{
                .{ "restype", "container" },
                .{ "comp", "list" },
                .{ "maxresults", try std.fmt.bufPrint(&limit_buffer, "{d}", .{@min(opts.max_keys, max_list_results)}) },
                switch (phase) {
                    'v' => .{ "include", "snapshots,versions,deleted" },
                    'h' => .{ "include", "snapshots" },
                    's', 'd' => .{ "showonly", "deleted" },
                    else => return error.InvalidContinuationToken,
                },
            });
            if (opts.prefix.len != 0) query.appendAssumeCapacity(.{ "prefix", opts.prefix });
            if (marker.len != 0) query.appendAssumeCapacity(.{ "marker", marker });
            var response = try self.perform(alloc, .{ .method = .GET, .bucket = bucket, .query = query.items, .limit = listing_response_limit, .cancellation = opts.cancellation });
            defer response.deinit(alloc);
            if (response.status != 200) {
                if (phase == 'v' and marker.len == 0 and (response.status == 400 or response.status == 409) and
                    (response.hasCode("FeatureNotYetSupportedForHierarchicalNamespaceAccounts") or try self.hierarchicalNamespace(alloc, bucket, opts.cancellation)))
                {
                    phase = 'h';
                    marker = "";
                    continue;
                }
                // A hierarchical account has no other listing of deleted paths.
                if (phase == 'd' and marker.len == 0 and (response.status == 400 or response.status == 409))
                    return error.AzureDeletedListingUnavailable;
                // Flat accounts reject `showonly`; `deleted` above covered them.
                if (phase == 's' and marker.len == 0 and (response.status == 400 or response.status == 409))
                    return .{ .entries = try alloc.alloc(types.StoredCopy, 0) };
                return statusError(&response);
            }
            return parseStoredCopiesAlloc(alloc, response.body, phase);
        }
    }

    /// The Data Lake endpoint answers with ordinary container read access.
    /// Account properties need a permission that data roles lack, but also work
    /// where only the Blob endpoint is reachable.
    fn hierarchicalNamespace(self: *Client, alloc: Allocator, bucket: []const u8, cancellation: ?types.CancellationToken) !bool {
        if (endpointAuthority(self.cfg.endpoint)) |authority| {
            const endpoint = try std.fmt.allocPrint(alloc, "https://{s}.dfs.{s}", .{ authority.account, authority.cloud_suffix });
            defer alloc.free(endpoint);
            if (self.perform(alloc, .{ .method = .HEAD, .bucket = bucket, .query = &.{.{ "resource", "filesystem" }}, .endpoint = endpoint, .cancellation = cancellation })) |value| {
                var response = value;
                defer response.deinit(alloc);
                if (response.status == 200) if (response.hierarchical_namespace) |enabled| return enabled;
            } else |err| switch (err) {
                error.Canceled, error.OutOfMemory => return err,
                // A private network may expose the Blob endpoint only.
                else => {},
            }
        }
        var response = try self.perform(alloc, .{ .method = .HEAD, .bucket = bucket, .query = &.{ .{ "restype", "account" }, .{ "comp", "properties" } }, .cancellation = cancellation });
        defer response.deinit(alloc);
        if (response.status == 200) if (response.hierarchical_namespace) |enabled| return enabled;
        return error.AzureNamespaceKindUnavailable;
    }

    fn deleteStoredCopy(self: *Client, bucket: []const u8, copy: types.StoredCopy, cancellation: ?types.CancellationToken) !void {
        try validateKey(copy.key);
        if (copy.kind != .current and copy.id.len == 0) return error.InvalidArgument;
        var response = try self.perform(self.alloc, .{
            .method = .DELETE,
            .bucket = bucket,
            .key = copy.key,
            // Azure does not delete a current version by its ID.
            .query = switch (copy.kind) {
                .current => &.{},
                .version => &.{.{ "versionid", copy.id }},
                .snapshot => &.{.{ "snapshot", copy.id }},
                .delete_marker, .retained => return error.InvalidArgument,
            },
            .headers = if (copy.kind == .current) &.{.{ "x-ms-delete-snapshots", "include" }} else &.{},
            .cancellation = cancellation,
        });
        defer response.deinit(self.alloc);
        if (response.status != 202) return statusError(&response);
    }

    fn providerTime(self: *Client, alloc: Allocator, bucket: []const u8, cancellation: ?types.CancellationToken) !?u64 {
        var response = try self.perform(alloc, .{ .method = .HEAD, .bucket = bucket, .query = &.{.{ "restype", "container" }}, .cancellation = cancellation });
        defer response.deinit(alloc);
        if (response.status != 200) return null;
        return retention_time.providerDateUpperBound(response.server_date orelse return null);
    }

    fn erasedRequestIo(raw: *anyopaque) ?std.Io {
        const self: *Client = @ptrCast(@alignCast(raw));
        const transport = self.owned_httpx orelse return null;
        return transport.client.io;
    }

    const parallel_vtable: client_mod.Client.VTable = blk: {
        var result = vtable;
        result.supports_concurrent_requests = true;
        result.request_io = erasedRequestIo;
        break :blk result;
    };
    // Object-version inventory is deliberately unsupported: Azure refuses to
    // delete the current version by ID, so the shared contract's exact-version
    // physical deletion cannot be honored. Collectors delete current names and
    // the account's lifecycle policy expires previous versions. Callers which
    // must empty a prefix use `list_stored_copies` and `delete_stored_copy`.
    const vtable: client_mod.Client.VTable = .{
        .provider_time = erasedProviderTime,
        .deinit = erasedDeinit,
        .bucket_exists = erasedBucketExists,
        .make_bucket = erasedMakeBucket,
        .put_object = erasedPutObject,
        .put_source = erasedPutSource,
        .get_object = erasedGetObject,
        .get_object_attributes = erasedGetObjectAttributes,
        .stat_object = erasedStatObject,
        .stat_object_with_options = erasedStatObjectWithOptions,
        .delete_object = erasedDeleteObject,
        .list_objects = erasedListObjects,
        .list_stored_copies = erasedListStoredCopies,
        .delete_stored_copy = erasedDeleteStoredCopy,
    };

    fn from(ptr: *anyopaque) *Client {
        return @ptrCast(@alignCast(ptr));
    }
    fn erasedDeinit(_: Allocator, ptr: *anyopaque) void {
        from(ptr).deinit();
    }
    fn erasedProviderTime(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, token: ?types.CancellationToken) !?u64 {
        return from(ptr).providerTime(alloc, bucket, token);
    }
    fn erasedBucketExists(ptr: *anyopaque, bucket: []const u8, opts: types.BucketOptions) !bool {
        return from(ptr).bucketExists(bucket, opts);
    }
    fn erasedMakeBucket(ptr: *anyopaque, bucket: []const u8, opts: types.BucketOptions) !void {
        return from(ptr).makeBucket(bucket, opts);
    }
    fn erasedPutObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, opts: types.PutOptions) !types.PutResult {
        return from(ptr).putObject(alloc, bucket, key, body, opts);
    }
    fn erasedPutSource(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, source: types.UploadSource, opts: types.PutOptions) !types.PutResult {
        return from(ptr).putSourceWithThreshold(alloc, bucket, key, source, opts, block_upload_threshold, min_block_bytes);
    }

    fn erasedGetObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.GetOptions) !types.GetResult {
        return from(ptr).getObject(alloc, bucket, key, opts);
    }
    fn erasedGetObjectAttributes(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectAttributes {
        return from(ptr).getObjectAttributes(alloc, bucket, key);
    }
    fn erasedStatObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectMetadata {
        return from(ptr).statObject(alloc, bucket, key, .{});
    }
    fn erasedStatObjectWithOptions(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        return from(ptr).statObject(alloc, bucket, key, opts);
    }
    fn erasedDeleteObject(ptr: *anyopaque, bucket: []const u8, key: []const u8, opts: types.DeleteOptions) !void {
        return from(ptr).deleteObject(bucket, key, opts);
    }
    fn erasedListStoredCopies(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
        return from(ptr).listStoredCopies(alloc, bucket, opts);
    }
    fn erasedDeleteStoredCopy(ptr: *anyopaque, bucket: []const u8, copy: types.StoredCopy, cancellation: ?types.CancellationToken) !void {
        return from(ptr).deleteStoredCopy(bucket, copy, cancellation);
    }
    fn erasedListObjects(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: types.ListOptions) !types.ListResult {
        return from(ptr).listObjects(alloc, bucket, opts);
    }
};

fn validateKey(key: []const u8) !void {
    // Azure blob names are limited to 1,024 characters (not bytes).
    if (key.len == 0) return error.InvalidObjectKey;
    if ((std.unicode.utf8CountCodepoints(key) catch return error.InvalidObjectKey) > 1024) return error.InvalidObjectKey;
}

/// https://learn.microsoft.com/rest/api/storageservices/authorize-with-shared-key
fn stringToSignAlloc(arena: Allocator, account: []const u8, endpoint: []const u8, path: []const u8, req: Request, headers: []const HeaderPair) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.print(arena, "{s}\n\n\n", .{@tagName(req.method)});
    // An empty body signs as an empty Content-Length.
    if (req.body) |body| if (body.len != 0) try out.print(arena, "{d}", .{body.len});
    try out.append(arena, '\n');
    // Date stays empty because x-ms-date is always sent.
    inline for (.{ "Content-MD5", "Content-Type", "Date", "If-Modified-Since", "If-Match", "If-None-Match", "If-Unmodified-Since", "Range" }) |name| {
        for (headers) |pair| if (std.ascii.eqlIgnoreCase(pair[0], name)) try out.appendSlice(arena, pair[1]);
        try out.append(arena, '\n');
    }
    var canonical: std.ArrayList(HeaderPair) = .empty;
    for (headers) |pair| if (std.ascii.startsWithIgnoreCase(pair[0], "x-ms-")) {
        try canonical.append(arena, .{ try std.ascii.allocLowerString(arena, pair[0]), std.mem.trim(u8, pair[1], " \t") });
    };
    std.mem.sort(HeaderPair, canonical.items, {}, lessPair);
    for (canonical.items) |pair| try out.print(arena, "{s}:{s}\n", .{ pair[0], pair[1] });

    // The encoded request path includes any emulator base path.
    const authority = std.mem.indexOf(u8, endpoint, "://").? + 3;
    const base = if (std.mem.indexOfScalarPos(u8, endpoint, authority, '/')) |slash| endpoint[slash..] else "";
    try out.print(arena, "/{s}{s}{s}", .{ account, base, path });
    const query = try arena.alloc(QueryPair, req.query.len);
    for (req.query, query) |pair, *entry| entry.* = .{ try std.ascii.allocLowerString(arena, pair[0]), pair[1] };
    std.mem.sort(QueryPair, query, {}, lessPair);
    for (query) |pair| try out.print(arena, "\n{s}:{s}", .{ pair[0], pair[1] });
    return out.items;
}

fn lessPair(_: void, a: [2][]const u8, b: [2][]const u8) bool {
    return std.mem.order(u8, a[0], b[0]) == .lt;
}

fn httpDateAlloc(alloc: Allocator, unix_seconds: u64) ![]u8 {
    const epoch = std.time.epoch.EpochSeconds{ .secs = unix_seconds };
    const day = epoch.getEpochDay();
    const year_day = day.calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const time = epoch.getDaySeconds();
    const weekdays = [_][]const u8{ "Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed" };
    const months = [_][]const u8{ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };
    return std.fmt.allocPrint(alloc, "{s}, {d:0>2} {s} {d:0>4} {d:0>2}:{d:0>2}:{d:0>2} GMT", .{
        weekdays[day.day % 7],
        month_day.day_index + 1,
        months[month_day.month.numeric() - 1],
        year_day.year,
        time.getHoursIntoDay(),
        time.getMinutesIntoHour(),
        time.getSecondsIntoMinute(),
    });
}

fn statusError(response: *const TransportResponse) anyerror {
    return switch (response.status) {
        304 => error.PreconditionFailed,
        400 => error.InvalidRequest,
        401 => error.Unauthorized,
        403 => error.AccessDenied,
        404 => error.FileNotFound,
        409 => error.Conflict,
        // Lease failures share 412 with preconditions, but rereading and
        // retrying a compare-and-swap can never clear them.
        412 => if (response.error_code) |code|
            (if (std.mem.startsWith(u8, code, "Lease")) error.Conflict else error.PreconditionFailed)
        else
            error.PreconditionFailed,
        416 => error.InvalidRange,
        429 => error.RateLimited,
        500, 502, 503, 504 => error.RemoteUnavailable,
        507 => error.InsufficientStorage,
        else => error.UnexpectedHttpStatus,
    };
}

/// ETags are exposed unquoted, matching both S3 and Azure's list format.
fn stripQuotes(value: []const u8) []const u8 {
    if (value.len >= 2 and value[0] == '"' and value[value.len - 1] == '"') return value[1 .. value.len - 1];
    return value;
}

fn quotedEtagAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    const bare = stripQuotes(value);
    // `*` would turn a strict comparison into an existence check.
    if (bare.len == 0 or bare[0] == '*') return error.InvalidArgument;
    for (bare) |byte| if (byte <= 0x20 or byte == '"' or byte >= 0x7f) return error.InvalidArgument;
    return std.fmt.allocPrint(alloc, "\"{s}\"", .{bare});
}

fn percentEncodeAlloc(alloc: Allocator, value: []const u8, keep_slash: bool) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(alloc);
    for (value) |byte| {
        if (std.ascii.isAlphanumeric(byte) or byte == '-' or byte == '_' or byte == '.' or byte == '~' or (keep_slash and byte == '/')) {
            try out.append(alloc, byte);
        } else try out.print(alloc, "%{X:0>2}", .{byte});
    }
    return out.toOwnedSlice(alloc);
}

fn dropThrough(alloc: Allocator, page: *types.ListResult, start_after: []const u8) !void {
    var kept: usize = 0;
    for (page.entries) |*entry| {
        if (std.mem.order(u8, entry.key, start_after) == .gt) {
            std.mem.swap(types.ListEntry, &page.entries[kept], entry);
            kept += 1;
        }
    }
    const entries = try alloc.dupe(types.ListEntry, page.entries[0..kept]);
    for (page.entries[kept..]) |*entry| entry.deinit(alloc);
    alloc.free(page.entries);
    page.entries = entries;

    kept = 0;
    for (page.common_prefixes) |*prefix| {
        if (std.mem.order(u8, prefix.*, start_after) == .gt) {
            std.mem.swap([]u8, &page.common_prefixes[kept], prefix);
            kept += 1;
        }
    }
    const prefixes = try alloc.dupe([]u8, page.common_prefixes[0..kept]);
    for (page.common_prefixes[kept..]) |prefix| alloc.free(prefix);
    alloc.free(page.common_prefixes);
    page.common_prefixes = prefixes;
}

const Element = struct { attributes: []const u8, inner: []const u8, end: usize };

/// Find `<tag ...>inner</tag>`. Values never contain raw `<`, and the elements
/// read here do not nest under their own name.
fn findElement(xml: []const u8, comptime tag: []const u8, from: usize) !?Element {
    var search = from;
    while (std.mem.indexOfPos(u8, xml, search, "<" ++ tag)) |open| {
        const after = open + tag.len + 1;
        if (after >= xml.len) return error.InvalidAzureResponse;
        // `<Blob` is also a prefix of `<BlobPrefix`.
        if (xml[after] != '>' and xml[after] != ' ' and xml[after] != '/') {
            search = after;
            continue;
        }
        const close = std.mem.indexOfScalarPos(u8, xml, after, '>') orelse return error.InvalidAzureResponse;
        if (xml[close - 1] == '/') return .{ .attributes = xml[after .. close - 1], .inner = "", .end = close + 1 };
        const finish = std.mem.indexOfPos(u8, xml, close + 1, "</" ++ tag ++ ">") orelse return error.InvalidAzureResponse;
        return .{ .attributes = xml[after..close], .inner = xml[close + 1 .. finish], .end = finish + tag.len + 3 };
    }
    return null;
}

fn nameAlloc(alloc: Allocator, xml: []const u8) ![]u8 {
    const element = try findElement(xml, "Name", 0) orelse return error.InvalidAzureResponse;
    const text = try xmlTextAlloc(alloc, element.inner);
    if (std.mem.indexOf(u8, element.attributes, "Encoded=\"true\"") == null) return text;
    defer alloc.free(text);
    return alloc.dupe(u8, std.Uri.percentDecodeInPlace(text));
}

fn xmlTextAlloc(alloc: Allocator, raw: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(alloc);
    var index: usize = 0;
    while (index < raw.len) {
        if (raw[index] != '&') {
            try out.append(alloc, raw[index]);
            index += 1;
            continue;
        }
        const end = std.mem.indexOfScalarPos(u8, raw, index, ';') orelse return error.InvalidAzureResponse;
        const entity = raw[index + 1 .. end];
        const named = [_]struct { []const u8, u8 }{ .{ "amp", '&' }, .{ "lt", '<' }, .{ "gt", '>' }, .{ "quot", '"' }, .{ "apos", '\'' } };
        for (named) |entry| {
            if (std.mem.eql(u8, entity, entry[0])) {
                try out.append(alloc, entry[1]);
                break;
            }
        } else {
            if (entity.len < 2 or entity[0] != '#') return error.InvalidAzureResponse;
            const code = (if (entity[1] == 'x') std.fmt.parseInt(u21, entity[2..], 16) else std.fmt.parseInt(u21, entity[1..], 10)) catch return error.InvalidAzureResponse;
            var utf8: [4]u8 = undefined;
            const length = std.unicode.utf8Encode(code, &utf8) catch return error.InvalidAzureResponse;
            try out.appendSlice(alloc, utf8[0..length]);
        }
        index = end + 1;
    }
    return out.toOwnedSlice(alloc);
}

fn parseListAlloc(alloc: Allocator, xml: []const u8) !types.ListResult {
    if (std.mem.indexOf(u8, xml, "</EnumerationResults>") == null) return error.InvalidAzureResponse;
    var entries: std.ArrayList(types.ListEntry) = .empty;
    errdefer {
        for (entries.items) |*entry| entry.deinit(alloc);
        entries.deinit(alloc);
    }
    var cursor: usize = 0;
    while (try findElement(xml, "Blob", cursor)) |blob| {
        cursor = blob.end;
        // Hierarchical-namespace accounts list directories as empty blobs.
        if (try findElement(blob.inner, "ResourceType", 0)) |kind| if (std.mem.eql(u8, kind.inner, "directory")) continue;
        const size = try findElement(blob.inner, "Content-Length", 0) orelse return error.InvalidAzureResponse;
        const modified: ?u64 = if (try findElement(blob.inner, "Last-Modified", 0)) |value| retention_time.httpDate(value.inner) else null;
        const etag = try findElement(blob.inner, "Etag", 0);
        var entry: types.ListEntry = .{
            .key = try nameAlloc(alloc, blob.inner),
            .size = std.fmt.parseUnsigned(u64, size.inner, 10) catch 0,
            .last_modified_unix_ms = if (modified) |value| std.math.cast(i64, value) else null,
        };
        errdefer entry.deinit(alloc);
        if (etag) |value| {
            const text = try xmlTextAlloc(alloc, value.inner);
            defer alloc.free(text);
            entry.etag = try alloc.dupe(u8, stripQuotes(text));
        }
        try entries.append(alloc, entry);
    }
    var prefixes: std.ArrayList([]u8) = .empty;
    errdefer {
        for (prefixes.items) |prefix| alloc.free(prefix);
        prefixes.deinit(alloc);
    }
    cursor = 0;
    while (try findElement(xml, "BlobPrefix", cursor)) |block| {
        cursor = block.end;
        const prefix = try nameAlloc(alloc, block.inner);
        errdefer alloc.free(prefix);
        try prefixes.append(alloc, prefix);
    }
    const next: ?[]u8 = if (try findElement(xml, "NextMarker", 0)) |marker| (if (marker.inner.len == 0) null else try xmlTextAlloc(alloc, marker.inner)) else null;
    errdefer if (next) |value| alloc.free(value);
    const owned_entries = try entries.toOwnedSlice(alloc);
    errdefer {
        for (owned_entries) |*entry| entry.deinit(alloc);
        alloc.free(owned_entries);
    }
    return .{ .entries = owned_entries, .common_prefixes = try prefixes.toOwnedSlice(alloc), .next_continuation_token = next };
}

fn parseStoredCopiesAlloc(alloc: Allocator, xml: []const u8, phase: u8) !types.ListStoredCopiesResult {
    if (std.mem.indexOf(u8, xml, "</EnumerationResults>") == null) return error.InvalidAzureResponse;
    var entries: std.ArrayList(types.StoredCopy) = .empty;
    errdefer {
        for (entries.items) |*entry| entry.deinit(alloc);
        entries.deinit(alloc);
    }
    var cursor: usize = 0;
    // Directories count: they keep a hierarchical prefix from being empty.
    while (try findElement(xml, "Blob", cursor)) |blob| {
        cursor = blob.end;
        const snapshot = try findElement(blob.inner, "Snapshot", 0);
        const version = try findElement(blob.inner, "VersionId", 0);
        const kind: types.StoredCopy.Kind = if (phase == 's' or phase == 'd' or try elementIsTrue(blob.inner, "Deleted"))
            .retained
        else if (snapshot != null)
            .snapshot
        else if (version == null or try elementIsTrue(blob.inner, "IsCurrentVersion"))
            .current
        else
            .version;
        const key = try nameAlloc(alloc, blob.inner);
        errdefer alloc.free(key);
        const id = try xmlTextAlloc(alloc, if (snapshot orelse version) |value| value.inner else "");
        errdefer alloc.free(id);
        if (kind != .retained and kind != .current and id.len == 0) return error.InvalidAzureResponse;
        try entries.append(alloc, .{ .key = key, .id = id, .kind = kind });
    }
    const marker = if (try findElement(xml, "NextMarker", 0)) |value| try xmlTextAlloc(alloc, value.inner) else try alloc.alloc(u8, 0);
    defer alloc.free(marker);
    const next: ?[]u8 = if (marker.len != 0)
        try std.fmt.allocPrint(alloc, "{c}{s}", .{ phase, marker })
    else switch (phase) {
        'v' => try alloc.dupe(u8, "s"),
        'h' => try alloc.dupe(u8, "d"),
        else => null,
    };
    errdefer if (next) |value| alloc.free(value);
    return .{ .entries = try entries.toOwnedSlice(alloc), .next_continuation_token = next };
}

fn elementIsTrue(xml: []const u8, comptime name: []const u8) !bool {
    const value = try findElement(xml, name, 0) orelse return false;
    return std.ascii.eqlIgnoreCase(std.mem.trim(u8, value.inner, &std.ascii.whitespace), "true");
}

const FakeStep = struct {
    method: HttpMethod,
    url: []const u8,
    headers: []const HeaderPair = &.{},
    absent_header: ?[]const u8 = null,
    body: ?[]const u8 = null,
    status: u16,
    response_body: []const u8 = "",
    etag: ?[]const u8 = null,
    version_id: ?[]const u8 = null,
    content_md5: ?[]const u8 = null,
    error_code: ?[]const u8 = null,
    content_length: ?u64 = null,
    content_range: ?types.ContentRange = null,
    hierarchical_namespace: ?bool = null,
};

const FakeTransport = struct {
    steps: []const FakeStep,
    next: usize = 0,

    fn request(raw: ?*anyopaque, alloc: Allocator, req: TransportRequest) !TransportResponse {
        const self: *FakeTransport = @ptrCast(@alignCast(raw.?));
        try std.testing.expect(self.next < self.steps.len);
        const step = self.steps[self.next];
        self.next += 1;
        try std.testing.expectEqual(step.method, req.method);
        try std.testing.expectEqualStrings(step.url, req.url);
        for (step.headers) |expected| {
            for (req.headers) |actual| {
                if (std.ascii.eqlIgnoreCase(expected[0], actual[0])) {
                    try std.testing.expectEqualStrings(expected[1], actual[1]);
                    break;
                }
            } else return error.MissingExpectedHeader;
        }
        if (step.absent_header) |name| for (req.headers) |actual| try std.testing.expect(!std.ascii.eqlIgnoreCase(name, actual[0]));
        if (step.body) |body| try std.testing.expectEqualStrings(body, req.body.?);
        var response = TransportResponse{ .status = step.status, .body = try alloc.dupe(u8, step.response_body), .content_length = step.content_length, .content_range = step.content_range, .hierarchical_namespace = step.hierarchical_namespace };
        errdefer response.deinit(alloc);
        inline for (.{ "etag", "version_id", "content_md5", "error_code" }) |name| {
            if (@field(step, name)) |value| @field(response, name) = try alloc.dupe(u8, value);
        }
        return response;
    }
};

fn testConfig(alloc: Allocator) !Config {
    const account = try alloc.dupe(u8, "acct");
    errdefer alloc.free(account);
    return .{ .account = account, .endpoint = try accountEndpointAlloc(alloc, "acct", cloud_suffixes[0]) };
}

fn testClient(alloc: Allocator, fake: *FakeTransport) !Client {
    return Client.initWithRequestFn(alloc, try testConfig(alloc), fake, FakeTransport.request);
}

test "azure blob transport enforces the configured TLS minimum before opening a pool" {
    const alloc = std.testing.allocator;
    var cfg = try testConfig(alloc);
    defer cfg.deinit(alloc);
    cfg.http_client_config = .{ .tls_key_exchange = .require_hybrid };
    const plain = try alloc.dupe(u8, "http://localhost:10000/dev");
    alloc.free(cfg.endpoint);
    cfg.endpoint = plain;
    try std.testing.expectError(error.StorageTlsRequired, Client.init(alloc, cfg));
}

test "azure blob transport requires hybrid key exchange by default" {
    const alloc = std.testing.allocator;
    const minimum = @import("antfly_platform").env.getenvSlice("ANTFLY_AZURE_BLOB_TLS_KEY_EXCHANGE");
    if (minimum != null or @import("antfly_platform").env.getenvSlice("ANTFLY_AZURE_BLOB_TLS_CA_FILE") != null) return error.SkipZigTest;
    var client = try Client.init(alloc, try testConfig(alloc));
    defer client.deinit();
    try std.testing.expectEqual(.hybrid_on_tls, client.owned_httpx.?.client.config.tls_key_exchange);
    const storage_tls = @import("storage_tls.zig");
    const strict = try storage_tls.configure(.{}, true, "require_hybrid", null);
    try std.testing.expectEqual(.require_hybrid, strict.tls_key_exchange);
}

test "azure bucket authorities pin the storage account and a Microsoft host" {
    const plain = try Location.parse("lake-data");
    try std.testing.expectEqualStrings("lake-data", plain.container);
    try std.testing.expect(plain.account == null);
    const abfs = try Location.parse("lake@acct.dfs.core.usgovcloudapi.net");
    const endpoint = (try abfs.endpointAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(endpoint);
    try std.testing.expectEqualStrings("https://acct.blob.core.usgovcloudapi.net", endpoint);
    _ = try Location.parse("lake@acct.blob.core.windows.net");
    for ([_][]const u8{ "lake@acct.dfs.evil.test", "lake@acct.core.windows.net", "lake@acct.dfs.core.windows.net.evil.test", "lake@acct.dfs.core.windows.net:80", "lake@acct" }) |value|
        try std.testing.expectError(error.InvalidAzureLocation, Location.parse(value));
    for ([_][]const u8{ "ab", "UPPER", "a--b", "-ab", "ab-", "a/b", "a.b" }) |value|
        try std.testing.expectError(error.InvalidAzureContainer, Location.parse(value));

    var fake = FakeTransport{ .steps = &.{} };
    var client = try testClient(std.testing.allocator, &fake);
    defer client.deinit();
    var view = client.client();
    try std.testing.expectError(error.AzureAccountMismatch, view.getObject("lake@other.dfs.core.windows.net", "k", .{}));
}

test "azure shared key signature matches the documented canonical form" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const signed = try stringToSignAlloc(arena, "acct", "https://acct.blob.core.windows.net", "/box/a%20b", .{
        .method = .PUT,
        .bucket = "box",
        .query = &.{ .{ "comp", "block" }, .{ "blockid", "a+b=" } },
        .body = "hello",
    }, &.{ .{ "x-ms-version", api_version }, .{ "If-Match", "\"0x1\"" }, .{ "Content-Type", "text/plain" }, .{ "x-ms-date", "D" } });
    try std.testing.expectEqualStrings("PUT\n\n\n5\n\ntext/plain\n\n\n\"0x1\"\n\n\n\nx-ms-date:D\nx-ms-version:2023-11-03\n/acct/box/a%20b\nblockid:a+b=\ncomp:block", signed);
    // Path-style emulators repeat the account; an empty body signs as absent.
    const emulated = try stringToSignAlloc(arena, "dev", "http://127.0.0.1:10000/dev", "/box", .{ .method = .PUT, .bucket = "box", .body = "" }, &.{});
    try std.testing.expectEqualStrings("PUT\n\n\n\n\n\n\n\n\n\n\n\n/dev/dev/box", emulated);
    try std.testing.expectEqualStrings("Tue, 29 Feb 2000 23:59:59 GMT", try httpDateAlloc(arena, 951868799));
}

test "azure conditional writes map every lost race to a precondition failure" {
    const url = "https://acct.blob.core.windows.net/box/dir/a%20b";
    var fake = FakeTransport{ .steps = &.{
        .{ .method = .PUT, .url = url, .headers = &.{ .{ "If-None-Match", "*" }, .{ "x-ms-blob-type", "BlockBlob" }, .{ "Content-Type", "text/plain" } }, .body = "v1", .status = 201, .etag = "\"0x1\"", .version_id = "2026-01-01T00:00:00.0Z" },
        .{ .method = .PUT, .url = url, .status = 409, .error_code = "BlobAlreadyExists" },
        .{ .method = .PUT, .url = url, .status = 412, .error_code = "ConditionNotMet" },
        .{ .method = .PUT, .url = url, .headers = &.{.{ "If-Match", "\"0x1\"" }}, .status = 412, .error_code = "ConditionNotMet" },
        .{ .method = .PUT, .url = url, .status = 412, .error_code = "LeaseIdMissing" },
        .{ .method = .DELETE, .url = url, .headers = &.{.{ "If-Match", "\"0x1\"" }}, .status = 202 },
        .{ .method = .DELETE, .url = url, .status = 404 },
    } };
    var azure = try testClient(std.testing.allocator, &fake);
    defer azure.deinit();
    var client = azure.client();
    const a = std.testing.allocator;
    var put = try client.putObject("box", "dir/a b", "v1", .{ .if_none_match = true, .content_type = "text/plain" });
    defer put.deinit(a);
    try std.testing.expectEqualStrings("0x1", put.etag.?);
    try std.testing.expectEqualStrings("2026-01-01T00:00:00.0Z", put.version_id.?);
    try std.testing.expectError(error.PreconditionFailed, client.putObject("box", "dir/a b", "v1", .{ .if_none_match = true }));
    try std.testing.expectError(error.PreconditionFailed, client.putObject("box", "dir/a b", "v1", .{ .if_none_match = true }));
    try std.testing.expectError(error.PreconditionFailed, client.putObject("box", "dir/a b", "v2", .{ .if_match_etag = "0x1" }));
    try std.testing.expectError(error.Conflict, client.putObject("box", "dir/a b", "v2", .{}));
    try client.deleteObject("box", "dir/a b", .{ .if_match_etag = "0x1" });
    try std.testing.expectError(error.FileNotFound, client.deleteObject("box", "dir/a b", .{}));
    try std.testing.expectError(error.InvalidArgument, client.putObject("box", "k", "v", .{ .if_match_etag = "*" }));
    try std.testing.expectEqual(fake.steps.len, fake.next);
}

test "azure rejects a successful conditional read without matching response evidence" {
    const url = "https://acct.blob.core.windows.net/box/k";
    var fake = FakeTransport{ .steps = &.{
        .{ .method = .GET, .url = url, .status = 200, .response_body = "current", .etag = "\"another\"" },
        .{ .method = .GET, .url = url, .status = 206, .response_body = "x", .etag = "W/\"pinned\"" },
        .{ .method = .GET, .url = url, .status = 206, .response_body = "x" },
    } };
    var azure = try testClient(std.testing.allocator, &fake);
    defer azure.deinit();
    var client = azure.client();
    for (fake.steps, 0..) |_, index| {
        try std.testing.expectError(error.PreconditionFailed, client.getObject("box", "k", .{
            .if_match_etag = "pinned",
            .range = if (index == 0) null else .{ .offset = 1, .length = 1 },
        }));
    }
    try std.testing.expectEqual(fake.steps.len, fake.next);
}

test "azure reads return body and metadata from one conditional request" {
    const url = "https://acct.blob.core.windows.net/box/k";
    var fake = FakeTransport{ .steps = &.{
        .{ .method = .GET, .url = url, .headers = &.{ .{ "Range", "bytes=2-4" }, .{ "If-Match", "\"0x9\"" } }, .status = 206, .response_body = "llo", .etag = "\"0x9\"", .content_md5 = "whole", .content_range = .{ .offset = 2, .length = 3, .total = 5 } },
        .{ .method = .GET, .url = url, .headers = &.{.{ "Range", "bytes=9-" }}, .status = 416, .error_code = "InvalidRange" },
        .{ .method = .HEAD, .url = url ++ "?versionid=2026-01-01T00%3A00%3A00Z", .status = 200, .etag = "\"0x9\"", .content_length = 5, .version_id = "2026-01-01T00:00:00Z" },
    } };
    var azure = try testClient(std.testing.allocator, &fake);
    defer azure.deinit();
    var client = azure.client();
    const a = std.testing.allocator;
    var got = try client.getObject("box", "k", .{ .range = .{ .offset = 2, .length = 3 }, .if_match_etag = "0x9" });
    defer got.deinit(a);
    try std.testing.expectEqualStrings("llo", got.body);
    try std.testing.expectEqualStrings("0x9", got.metadata.etag.?);
    try std.testing.expect(got.response_etag_strong and got.conditional_etag_verified);
    try std.testing.expectError(error.InvalidRange, client.getObject("box", "k", .{ .range = .{ .offset = 9 } }));
    var stat = try client.statObjectWithOptions("box", "k", .{ .version_id = "2026-01-01T00:00:00Z" });
    defer stat.deinit(a);
    try std.testing.expectEqual(@as(u64, 5), stat.content_length);
    try std.testing.expectEqual(fake.steps.len, fake.next);
}

const list_fixture =
    \\<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="box"><Prefix>p/</Prefix><Blobs>
    \\<Blob><Name>p/dir</Name><Properties><Content-Length>0</Content-Length><ResourceType>directory</ResourceType></Properties></Blob>
    \\<Blob><Name>p/a&amp;b&#x27;&lt;c</Name><Properties><Last-Modified>Sun, 06 Nov 1994 08:49:37 GMT</Last-Modified><Etag>0x1</Etag><Content-Length>7</Content-Length></Properties></Blob>
    \\<BlobPrefix><Name>p/sub/</Name></BlobPrefix>
    \\<Blob><Name Encoded="true">p/z%EF%BF%BE%25</Name><Properties><Content-Length>1</Content-Length></Properties></Blob>
    \\</Blobs><NextMarker>n&amp;1</NextMarker></EnumerationResults>
;

fn parseFixture(alloc: Allocator) !void {
    var page = try parseListAlloc(alloc, list_fixture);
    defer page.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), page.entries.len);
    try std.testing.expectEqualStrings("p/a&b'<c", page.entries[0].key);
    try std.testing.expectEqualStrings("0x1", page.entries[0].etag.?);
    try std.testing.expectEqual(@as(u64, 7), page.entries[0].size);
    try std.testing.expectEqualStrings("p/z\u{fffe}%", page.entries[1].key);
    try std.testing.expectEqual(@as(usize, 1), page.common_prefixes.len);
    try std.testing.expectEqualStrings("p/sub/", page.common_prefixes[0]);
    try std.testing.expectEqualStrings("n&1", page.next_continuation_token.?);
    try dropThrough(alloc, &page, "p/b");
    try std.testing.expectEqual(@as(usize, 1), page.entries.len);
    try std.testing.expectEqual(@as(usize, 1), page.common_prefixes.len);
}

test "azure listing decodes names and releases every partial allocation" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, parseFixture, .{});
    try std.testing.expectError(error.InvalidAzureResponse, parseListAlloc(std.testing.allocator, "<EnumerationResults><Blobs>"));
}

fn listBody(comptime names: []const []const u8, comptime next: []const u8) []const u8 {
    comptime var blobs: []const u8 = "";
    inline for (names) |name| blobs = blobs ++ "<Blob><Name>" ++ name ++ "</Name><Properties><Content-Length>1</Content-Length></Properties></Blob>";
    return "<EnumerationResults><Blobs>" ++ blobs ++ "</Blobs><NextMarker>" ++ next ++ "</NextMarker></EnumerationResults>";
}

test "azure listing follows markers past empty pages" {
    const base = "https://acct.blob.core.windows.net/box?restype=container&comp=list&maxresults=2&prefix=p%2F";
    const directory = "<EnumerationResults><Blobs><Blob><Name>p/dir</Name><Properties><Content-Length>0</Content-Length><ResourceType>directory</ResourceType></Properties></Blob></Blobs><NextMarker>m2</NextMarker></EnumerationResults>";
    var fake = FakeTransport{ .steps = &.{
        .{ .method = .GET, .url = base, .status = 200, .response_body = listBody(&.{}, "m1") },
        .{ .method = .GET, .url = base ++ "&marker=m1", .status = 200, .response_body = directory },
        .{ .method = .GET, .url = base ++ "&marker=m2", .status = 200, .response_body = listBody(&.{"p/a"}, "m3") },
        .{ .method = .GET, .url = base ++ "&marker=m3", .status = 200, .response_body = listBody(&.{}, "") },
        .{ .method = .GET, .url = base ++ "&marker=m4", .status = 200, .response_body = listBody(&.{}, "m4") },
    } };
    const a = std.testing.allocator;
    var azure = try testClient(a, &fake);
    defer azure.deinit();
    var listing = azure.client();
    var page = try listing.listObjects("box", .{ .prefix = "p/", .recursive = true, .max_keys = 2 });
    defer page.deinit(a);
    try std.testing.expectEqualStrings("p/a", page.entries[0].key);
    try std.testing.expectEqualStrings("m3", page.next_continuation_token.?);
    var last = try listing.listObjects("box", .{ .prefix = "p/", .recursive = true, .max_keys = 2, .continuation_token = "m3" });
    defer last.deinit(a);
    try std.testing.expect(last.entries.len == 0 and last.next_continuation_token == null);
    try std.testing.expectError(error.InvalidContinuationToken, listing.listObjects("box", .{ .prefix = "p/", .recursive = true, .max_keys = 2, .continuation_token = "m4" }));
    try std.testing.expectEqual(fake.steps.len, fake.next);
}

test "azure streaming backup revalidates the borrowed source before committing blocks" {
    const Probe = struct {
        staged: usize = 0,

        fn read(_: *anyopaque, offset: u64, dest: []u8) !usize {
            if (offset == block_upload_threshold + 1) return 0;
            @memset(dest, 0x42);
            return dest.len;
        }

        fn validate(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.staged == 2) return error.SourceFileChanged;
        }

        fn request(raw: ?*anyopaque, alloc: Allocator, req: TransportRequest) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try std.testing.expect(self.staged < 2);
            try std.testing.expectEqual(if (self.staged == 0) min_block_bytes else @as(u64, 1), req.body.?.len);
            try std.testing.expectEqual(0x42, req.body.?[0]);
            self.staged += 1;
            return .{ .status = 201, .body = try alloc.dupe(u8, "") };
        }
    };
    const a = std.testing.allocator;
    var probe: Probe = .{};
    var cfg = try testConfig(a);
    cfg.io = std.testing.io;
    var azure = Client.initWithRequestFn(a, cfg, &probe, Probe.request);
    defer azure.deinit();
    const source: types.UploadSource = .{ .size = block_upload_threshold + 1, .ptr = &probe, .read_at = Probe.read, .validate = Probe.validate };
    var store = azure.client();
    try std.testing.expectError(error.SourceFileChanged, store.putSource("box", "k", source, .{}));
    try std.testing.expectEqual(2, probe.staged);
}

test "azure file upload stages blocks in parallel and commits them in order" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var server = try test_support.UploadServer.init(io);
    server.await_overlap = true;
    defer server.deinit();
    try server.start();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const size = 12 * block_alignment + 17;
    {
        var file = try tmp.dir.createFile(io, "blob", .{});
        defer file.close(io);
        try file.setLength(io, size);
    }
    const path = try tmp.dir.realPathFileAlloc(io, "blob", a);
    defer a.free(path);

    var cfg = try testConfig(a);
    a.free(cfg.endpoint);
    cfg.endpoint = try server.endpointAlloc(a, "http://");
    cfg.io = io;
    var azure = try Client.init(a, cfg);
    defer azure.deinit();
    var result = try azure.putFileWithThreshold(a, io, "box", "k", path, .{}, 0, block_alignment);
    defer result.deinit(a);
    try std.testing.expectEqual(13, server.parts.load(.monotonic));
    try std.testing.expectEqual(size, server.part_bytes.load(.monotonic));
    try std.testing.expect(server.peak.load(.monotonic) > 1);

    var ids = std.mem.splitSequence(u8, server.committed[0..server.committed_len], "<Uncommitted>");
    _ = ids.next();
    var index: u32 = 0;
    while (ids.next()) |rest| : (index += 1) {
        var raw: [12]u8 = undefined;
        try std.base64.standard.Decoder.decode(&raw, rest[0..std.mem.indexOfScalar(u8, rest, '<').?]);
        try std.testing.expectEqual(index, std.mem.readInt(u32, raw[8..], .big));
    }
    try std.testing.expectEqual(13, index);
}

test "azure block uploads report a lost conditional race as a precondition failure" {
    const Race = struct {
        stat_status: u16,
        list_code: []const u8 = "InvalidBlockList",

        fn request(raw: ?*anyopaque, alloc: Allocator, req: TransportRequest) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            var response = TransportResponse{ .status = 201, .body = try alloc.dupe(u8, "") };
            errdefer response.deinit(alloc);
            if (req.method == .HEAD) {
                response.status = self.stat_status;
                response.content_length = 6;
                if (self.stat_status == 200) response.etag = try alloc.dupe(u8, "\"0x2\"");
            } else if (std.mem.endsWith(u8, req.url, "comp=blocklist")) {
                response.status = 400;
                response.error_code = try alloc.dupe(u8, self.list_code);
            }
            return response;
        }
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "blob", .data = "abcdef" });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "blob", a);
    defer a.free(path);
    for ([_]struct { opts: types.PutOptions, stat: u16, expected: anyerror }{
        .{ .opts = .{ .if_none_match = true }, .stat = 200, .expected = error.PreconditionFailed },
        .{ .opts = .{ .if_none_match = true }, .stat = 404, .expected = error.Conflict },
        .{ .opts = .{ .if_match_etag = "0x1" }, .stat = 200, .expected = error.PreconditionFailed },
        .{ .opts = .{ .if_match_etag = "0x1" }, .stat = 404, .expected = error.PreconditionFailed },
        .{ .opts = .{ .if_match_etag = "0x2" }, .stat = 200, .expected = error.Conflict },
        .{ .opts = .{}, .stat = 200, .expected = error.Conflict },
    }) |case| {
        var race = Race{ .stat_status = case.stat };
        var azure = Client.initWithRequestFn(a, try testConfig(a), &race, Race.request);
        defer azure.deinit();
        try std.testing.expectError(case.expected, azure.putFileWithThreshold(a, std.testing.io, "box", "k", path, case.opts, 4, 4));
    }
}

test "azure start_after is exclusive and skips pages it empties" {
    const base = "https://acct.blob.core.windows.net/box?restype=container&comp=list&maxresults=";
    var fake = FakeTransport{ .steps = &.{
        .{ .method = .GET, .url = base ++ "2&prefix=p%2F&startFrom=p%2Fb", .status = 200, .response_body = listBody(&.{ "p/a", "p/b" }, "m1") },
        .{ .method = .GET, .url = base ++ "2&prefix=p%2F&marker=m1", .status = 200, .response_body = listBody(&.{"p/c"}, "m2") },
        .{ .method = .GET, .url = base ++ "5000&prefix=p%2F&delimiter=%2F", .status = 200, .response_body = listBody(&.{ "p/b", "p/c" }, "") },
        .{ .method = .GET, .url = base ++ "2", .status = 404 },
    } };
    var azure = try testClient(std.testing.allocator, &fake);
    defer azure.deinit();
    const a = std.testing.allocator;
    var listing = azure.client();
    var page = try listing.listObjects("box", .{ .prefix = "p/", .recursive = true, .start_after = "p/b", .max_keys = 2 });
    defer page.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), page.entries.len);
    try std.testing.expectEqualStrings("p/c", page.entries[0].key);
    try std.testing.expectEqualStrings("m2", page.next_continuation_token.?);
    // A delimiter cursor may name a prefix, where startFrom is undefined.
    var delimited = try listing.listObjects("box", .{ .prefix = "p/", .delimiter = "/", .recursive = false, .start_after = "p/b", .max_keys = 10_000 });
    defer delimited.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), delimited.entries.len);
    var missing = try listing.listObjects("box", .{ .recursive = true, .max_keys = 2 });
    defer missing.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), missing.entries.len);
}

test "azure credentials reject ignored fields and never leave the named account" {
    const a = std.testing.allocator;
    var key = "a2V5".*;
    var sas = "?sv=1&sig=abc".*;
    try std.testing.expectError(error.InvalidConnectionCredentials, configAlloc(a, .{ .source = .shared_key }, "acct", null, null, null, null));
    try std.testing.expectError(error.InvalidConnectionCredentials, configAlloc(a, .{ .source = .default, .account_key = &key }, "acct", null, null, null, null));
    try std.testing.expectError(error.InvalidConnectionCredentials, configAlloc(a, .{ .source = .sas, .sas_token = &sas, .account_key = &key }, "acct", null, null, null, null));
    var shared = try configAlloc(a, .{ .source = .shared_key, .account_key = &key }, "acct", "http://127.0.0.1:10000/acct/", null, null, null);
    defer shared.deinit(a);
    try std.testing.expectEqualStrings("http://127.0.0.1:10000/acct", shared.endpoint);
    try std.testing.expectEqualStrings("key", shared.auth.shared_key);
    var signed = try configAlloc(a, .{ .source = .sas, .sas_token = &sas }, null, null, "box@acct.dfs.core.chinacloudapi.cn", null, null);
    defer signed.deinit(a);
    try std.testing.expectEqualStrings("https://acct.blob.core.chinacloudapi.cn", signed.endpoint);
    try std.testing.expectEqualStrings("sv=1&sig=abc", signed.auth.sas);
    try std.testing.expect(!std.mem.eql(u8, &shared.credentialDigest(), &signed.credentialDigest()));
    try std.testing.expectError(error.InvalidAzureEndpoint, normalizedEndpointAlloc(a, "https://user@acct.blob.core.windows.net"));

    var env = try parseConnectionStringAlloc(a, "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5==;EndpointSuffix=core.usgovcloudapi.net");
    defer env.deinit(a);
    try std.testing.expectEqualStrings("a2V5==", env.account_key.?);
    try std.testing.expectEqualStrings("https://acct.blob.core.usgovcloudapi.net", env.endpoint.?);
}

test "azure environment credentials stay with the account they name" {
    const a = std.testing.allocator;
    // The portal's SAS connection string has no AccountName.
    var env = try parseConnectionStringAlloc(a, "BlobEndpoint=https://accta.blob.core.windows.net/;QueueEndpoint=https://accta.queue.core.windows.net/;SharedAccessSignature=sv=1&sig=abc");
    defer env.deinit(a);
    try env.deriveAccount(a);
    try std.testing.expectEqualStrings("accta", env.account.?);

    var own = try configWithEnvironmentAlloc(a, .{}, null, null, "data", null, null, &env);
    defer own.deinit(a);
    try std.testing.expectEqualStrings("https://accta.blob.core.windows.net", own.endpoint);
    try std.testing.expectEqualStrings("sv=1&sig=abc", own.auth.sas);
    if (configWithEnvironmentAlloc(a, .{}, null, null, "data@acctb.dfs.core.windows.net", null, null, &env)) |value| {
        var other = value;
        defer other.deinit(a);
        try std.testing.expectEqualStrings("https://acctb.blob.core.windows.net", other.endpoint);
        try std.testing.expect(other.auth == .token_source);
    } else |err| return err;

    // Credentials or endpoints whose account is unknown are never guessed at.
    var gateway = try parseConnectionStringAlloc(a, "BlobEndpoint=https://storage.internal.test/;SharedAccessSignature=sv=1&sig=abc");
    defer gateway.deinit(a);
    try gateway.deriveAccount(a);
    try std.testing.expect(gateway.account == null);
    try std.testing.expectError(error.MissingAzureAccount, configWithEnvironmentAlloc(a, .{}, null, null, "data@acctb.dfs.core.windows.net", null, null, &gateway));
    try std.testing.expectError(error.MissingAzureAccount, configWithEnvironmentAlloc(a, .{}, "acctb", "https://acctb.blob.core.windows.net", null, null, null, &gateway));
}

test "azure locations must match the cloud of the account they use" {
    const a = std.testing.allocator;
    var key = "a2V5".*;
    const credentials = Credentials{ .source = .shared_key, .account_key = &key };
    const china = "box@acct.dfs.core.chinacloudapi.cn";
    // A connection without an endpoint takes its cloud from the location.
    var derived = try configAlloc(a, credentials, "acct", null, china, null, null);
    defer derived.deinit(a);
    try std.testing.expectEqualStrings("https://acct.blob.core.chinacloudapi.cn", derived.endpoint);
    try std.testing.expectError(error.AzureAccountMismatch, configAlloc(a, credentials, "acct", "https://acct.blob.core.windows.net", china, null, null));
    try std.testing.expectError(error.AzureAccountMismatch, configAlloc(a, credentials, "other", null, china, null, null));
    var gateway = try configAlloc(a, credentials, "acct", "http://127.0.0.1:10000/acct", china, null, null);
    defer gateway.deinit(a);

    var fake = FakeTransport{ .steps = &.{} };
    var client = try testClient(a, &fake);
    defer client.deinit();
    var view = client.client();
    try std.testing.expectError(error.AzureAccountMismatch, view.getObject(china, "k", .{}));
}

fn exerciseCredentialOwnership(alloc: Allocator) !void {
    var tenant = "tenant".*;
    var id = "client".*;
    var secret = "secret".*;
    var cfg = try configAlloc(alloc, .{ .source = .client_secret, .tenant_id = &tenant, .client_id = &id, .client_secret = &secret }, "acct", null, null, std.testing.io, std.testing.io);
    cfg.deinit(alloc);
}

test "azure configuration rolls back every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, exerciseCredentialOwnership, .{});
}

// Runs against Azurite or a real account using the standard environment, e.g.
//   OBJECTSTORE_AZURE_INTEGRATION=1 OBJECTSTORE_AZURE_TEST_BUCKET=test
//   AZURE_STORAGE_CONNECTION_STRING=...
test "azure client round-trips against env-configured account" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    try test_support.requireIntegrationEnabled("OBJECTSTORE_AZURE_INTEGRATION");
    const bucket = try test_support.requiredOwned(a, "OBJECTSTORE_AZURE_TEST_BUCKET");
    defer a.free(bucket);
    var azure = blk: {
        var cfg = try configFromEnvAlloc(a, null, io, io);
        errdefer cfg.deinit(a);
        break :blk try Client.init(a, cfg);
    };
    defer azure.deinit();
    var client = azure.client();
    if (!try client.bucketExists(bucket)) try client.makeBucket(bucket);
    try client.makeBucket(bucket);
    try std.testing.expect(try client.bucketExists(bucket));
    try std.testing.expect(!try client.bucketExists("antfly-missing-container"));

    const prefix = try std.fmt.allocPrint(a, "zig-objectstore-azure/{d}/", .{test_support.integrationNonce()});
    defer a.free(prefix);
    const key = try std.fmt.allocPrint(a, "{s}a b&c+d%é'.txt", .{prefix});
    defer a.free(key);
    var created = try client.putObject(bucket, key, "hello azure", .{ .if_none_match = true, .content_type = "text/plain" });
    defer created.deinit(a);
    try std.testing.expectError(error.PreconditionFailed, client.putObject(bucket, key, "x", .{ .if_none_match = true }));
    var replaced = try client.putObject(bucket, key, "hello again", .{ .if_match_etag = created.etag.? });
    defer replaced.deinit(a);
    try std.testing.expectError(error.PreconditionFailed, client.putObject(bucket, key, "x", .{ .if_match_etag = created.etag.? }));
    try std.testing.expectError(error.PreconditionFailed, client.getObject(bucket, key, .{ .if_match_etag = created.etag.? }));
    var ranged = try client.getObject(bucket, key, .{ .range = .{ .offset = 6, .length = 5 }, .if_match_etag = replaced.etag.? });
    defer ranged.deinit(a);
    try std.testing.expectEqualStrings("again", ranged.body);
    try std.testing.expectEqual(@as(u64, 11), ranged.response_range.?.total);
    var stat = try client.statObject(bucket, key);
    defer stat.deinit(a);
    try std.testing.expectEqual(@as(u64, 11), stat.content_length);
    try std.testing.expectEqualStrings(replaced.etag.?, stat.etag.?);
    try std.testing.expectError(error.FileNotFound, client.statObject(bucket, "missing"));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const payload = try a.alloc(u8, 2500);
    defer a.free(payload);
    for (payload, 0..) |*byte, index| byte.* = @truncate(index *% 31);
    try tmp.dir.writeFile(io, .{ .sub_path = "payload", .data = payload });
    const path = try tmp.dir.realPathFileAlloc(io, "payload", a);
    defer a.free(path);
    const large = try std.fmt.allocPrint(a, "{s}large", .{prefix});
    defer a.free(large);
    var staged = try azure.putFileWithThreshold(a, io, bucket, large, path, .{ .if_none_match = true }, 1000, 1000);
    defer staged.deinit(a);
    try std.testing.expectError(error.PreconditionFailed, azure.putFileWithThreshold(a, io, bucket, large, path, .{ .if_none_match = true }, 1000, 1000));
    var body = try client.getObject(bucket, large, .{});
    defer body.deinit(a);
    try std.testing.expectEqualSlices(u8, payload, body.body);
    try std.testing.expectEqualStrings(staged.etag.?, body.metadata.etag.?);

    var listed = try client.listObjects(bucket, .{ .prefix = prefix, .recursive = true, .max_keys = 1 });
    defer listed.deinit(a);
    try std.testing.expectEqualStrings(key, listed.entries[0].key);
    try std.testing.expectEqualStrings(replaced.etag.?, listed.entries[0].etag.?);
    var rest = try client.listObjects(bucket, .{ .prefix = prefix, .recursive = true, .start_after = key, .max_keys = 1 });
    defer rest.deinit(a);
    try std.testing.expectEqualStrings(large, rest.entries[0].key);

    try std.testing.expectError(error.PreconditionFailed, client.deleteObject(bucket, key, .{ .if_match_etag = created.etag.? }));
    try client.deleteObject(bucket, key, .{ .if_match_etag = replaced.etag.? });
    try std.testing.expectError(error.FileNotFound, client.getObject(bucket, key, .{}));

    // Purge also removes a snapshot, which plain listing does not show.
    var snapshot = try azure.perform(a, .{ .method = .PUT, .bucket = bucket, .key = large, .query = &.{.{ "comp", "snapshot" }}, .body = "" });
    defer snapshot.deinit(a);
    try std.testing.expectEqual(@as(u16, 201), snapshot.status);
    var copies = try client.listStoredCopies(bucket, .{ .prefix = prefix });
    defer copies.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), copies.entries.len);
    try @import("purge.zig").prefix(a, &client, bucket, prefix, .{ .max_keys = 1 }, null);
    try std.testing.expectError(error.FileNotFound, client.getObject(bucket, large, .{}));
    try std.testing.expectError(error.FileNotFound, @import("purge.zig").prefix(a, &client, "antfly-missing-container", prefix, .{}, null));
}

test "azure long error pages keep their status" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const page = @as([4097]u8, @splat('e'));
    for ([_]struct { u16, anyerror }{
        .{ 403, error.AccessDenied },
        .{ 404, error.FileNotFound },
        .{ 503, error.RemoteUnavailable },
        .{ 507, error.InsufficientStorage },
        .{ 200, error.ResponseTooLarge },
    }) |case| {
        var server = try httpx.testing_mod.TestServer.start(alloc, io, &.{.{ .path = "/bucket/small", .respond = .{ .status = case[0], .body = &page } }});
        defer server.deinit();
        const Task = struct {
            fn serve(target: *httpx.testing_mod.TestServer) std.Io.Cancelable!void {
                while (true) target.handleOne() catch return;
            }
        };
        var serving = try io.concurrent(Task.serve, .{&server});
        defer _ = serving.cancel(io) catch {};
        var provider = try Client.init(alloc, .{
            .account = try alloc.dupe(u8, "account"),
            .endpoint = try alloc.dupe(u8, server.baseUrl()),
            .io = io,
        });
        var client = provider.client();
        defer client.deinit();
        provider.owned_httpx.?.client.config.retry_policy.max_retries = 0;
        try std.testing.expectError(case[1], client.getObject("bucket", "small", .{ .skip_metadata_probe = true, .max_response_bytes = 1 }));
    }
}

fn copyBody(comptime blobs: []const []const u8, comptime next: []const u8) []const u8 {
    comptime var body: []const u8 = "";
    inline for (blobs) |blob| body = body ++ "<Blob>" ++ blob ++ "<Properties><Content-Length>1</Content-Length></Properties></Blob>";
    return "<EnumerationResults><Blobs>" ++ body ++ "</Blobs><NextMarker>" ++ next ++ "</NextMarker></EnumerationResults>";
}

const box_url = "https://acct.blob.core.windows.net/box";
const box_list = box_url ++ "?restype=container&comp=list&maxresults=1000";
const copies_url = box_list ++ "&include=snapshots%2Cversions%2Cdeleted&prefix=p%2F";
const soft_url = box_list ++ "&showonly=deleted&prefix=p%2F";

fn purgeWith(steps: []const FakeStep) !void {
    const a = std.testing.allocator;
    var fake = FakeTransport{ .steps = steps };
    var azure = try testClient(a, &fake);
    defer azure.deinit();
    var client = azure.client();
    const result = @import("purge.zig").prefix(a, &client, "box", "p/", .{}, null);
    try std.testing.expectEqual(steps.len, fake.next);
    return result;
}

test "azure purge demotes current versions then deletes history and snapshots" {
    const v1 = "2026-01-01T00:00:00.0000001Z";
    const v2 = "2026-01-02T00:00:00.0000001Z";
    const escaped = "00%3A00%3A00.0000001Z";
    try purgeWith(&.{
        .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{ "<Name>p/a</Name><VersionId>" ++ v1 ++ "</VersionId>", "<Name>p/a</Name><VersionId>" ++ v2 ++ "</VersionId><IsCurrentVersion>true</IsCurrentVersion>" }, "m1") },
        .{ .method = .GET, .url = copies_url ++ "&marker=m1", .status = 200, .response_body = copyBody(&.{ "<Name>p/b</Name><Snapshot>" ++ v1 ++ "</Snapshot>", "<Name>p/b</Name>" }, "") },
        .{ .method = .GET, .url = soft_url, .status = 400, .error_code = "InvalidQueryParameterValue" },
        .{ .method = .DELETE, .url = box_url ++ "/p/a", .status = 202 },
        .{ .method = .DELETE, .url = box_url ++ "/p/a?versionid=2026-01-01T" ++ escaped, .status = 202 },
        // Without the header Azure refuses to delete a blob that has snapshots.
        .{ .method = .DELETE, .url = box_url ++ "/p/b", .headers = &.{.{ "x-ms-delete-snapshots", "include" }}, .status = 202 },
        .{ .method = .DELETE, .url = box_url ++ "/p/b?snapshot=2026-01-01T" ++ escaped, .absent_header = "x-ms-delete-snapshots", .status = 404 },
        .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{"<Name>p/a</Name><VersionId>" ++ v2 ++ "</VersionId>"}, "") },
        .{ .method = .GET, .url = soft_url, .status = 400 },
        .{ .method = .DELETE, .url = box_url ++ "/p/a?versionid=2026-01-02T" ++ escaped, .status = 202 },
        .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{}, "") },
        .{ .method = .GET, .url = soft_url, .status = 400 },
    });
}

test "azure purge never reports soft-deleted blobs as gone" {
    const held = "<Name>p/a</Name><Deleted>true</Deleted>";
    try std.testing.expectError(error.PrefixRetentionActive, purgeWith(&.{
        .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{"<Name>p/a</Name>"}, "") },
        .{ .method = .GET, .url = soft_url, .status = 400 },
        .{ .method = .DELETE, .url = box_url ++ "/p/a", .status = 202 },
        .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{held}, "") },
        .{ .method = .GET, .url = soft_url, .status = 400 },
    }));
}

const dfs_kind_url = "https://acct.dfs.core.windows.net/box?resource=filesystem";
const account_kind_url = box_url ++ "?restype=account&comp=properties";
const rejected_versions: FakeStep = .{ .method = .GET, .url = copies_url, .status = 400, .error_code = "UndocumentedCode" };

test "azure purge empties hierarchical namespaces children first" {
    const flat = box_list ++ "&include=snapshots&prefix=p%2F";
    const nothing = copyBody(&.{}, "");
    const dfs: FakeStep = .{ .method = .HEAD, .url = dfs_kind_url, .status = 200, .hierarchical_namespace = true };
    try purgeWith(&.{
        rejected_versions,
        dfs,
        .{ .method = .GET, .url = flat, .status = 200, .response_body = copyBody(&.{ "<Name>p/d</Name>", "<Name>p/d/x</Name>" }, "") },
        .{ .method = .GET, .url = soft_url, .status = 200, .response_body = nothing },
        .{ .method = .DELETE, .url = box_url ++ "/p/d/x", .status = 202 },
        .{ .method = .DELETE, .url = box_url ++ "/p/d", .status = 202 },
        // A self-explanatory code needs no lookup.
        .{ .method = .GET, .url = copies_url, .status = 409, .error_code = "FeatureNotYetSupportedForHierarchicalNamespaceAccounts" },
        .{ .method = .GET, .url = flat, .status = 200, .response_body = nothing },
        .{ .method = .GET, .url = soft_url, .status = 200, .response_body = nothing },
    });
    // The Data Lake endpoint can be closed while account properties work.
    try std.testing.expectError(error.PrefixRetentionActive, purgeWith(&.{
        rejected_versions,
        .{ .method = .HEAD, .url = dfs_kind_url, .status = 403 },
        .{ .method = .HEAD, .url = account_kind_url, .status = 200, .hierarchical_namespace = true },
        .{ .method = .GET, .url = flat, .status = 200, .response_body = nothing },
        .{ .method = .GET, .url = soft_url, .status = 200, .response_body = copyBody(&.{"<Name>p/d/x</Name>"}, "") },
    }));
}

test "azure purge needs the deleted listing on hierarchical namespaces" {
    const rejected: FakeStep = .{ .method = .GET, .url = soft_url, .status = 400, .error_code = "InvalidQueryParameterValue" };
    try std.testing.expectError(error.AzureDeletedListingUnavailable, purgeWith(&.{
        rejected_versions,
        .{ .method = .HEAD, .url = dfs_kind_url, .status = 200, .hierarchical_namespace = true },
        .{ .method = .GET, .url = box_list ++ "&include=snapshots&prefix=p%2F", .status = 200, .response_body = copyBody(&.{}, "") },
        rejected,
    }));
    // A flat account already listed its deleted blobs.
    try purgeWith(&.{ .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{}, "") }, rejected });
}

test "azure purge never drops versions from the listing on a guess" {
    // A flat account keeps its original error, and an unknown kind says so.
    try std.testing.expectError(error.InvalidRequest, purgeWith(&.{
        rejected_versions,
        .{ .method = .HEAD, .url = dfs_kind_url, .status = 200, .hierarchical_namespace = false },
    }));
    try std.testing.expectError(error.AzureNamespaceKindUnavailable, purgeWith(&.{
        rejected_versions,
        .{ .method = .HEAD, .url = dfs_kind_url, .status = 403 },
        .{ .method = .HEAD, .url = account_kind_url, .status = 403 },
    }));
}

test "azure purge fails closed on missing containers denied listings and escaped names" {
    try std.testing.expectError(error.FileNotFound, purgeWith(&.{.{ .method = .GET, .url = copies_url, .status = 404 }}));
    try std.testing.expectError(error.AccessDenied, purgeWith(&.{
        .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{}, "") },
        .{ .method = .GET, .url = soft_url, .status = 403 },
    }));
    try std.testing.expectError(error.PrefixListingEscaped, purgeWith(&.{
        .{ .method = .GET, .url = copies_url, .status = 200, .response_body = copyBody(&.{ "<Name>p/a</Name>", "<Name>q/a</Name>" }, "") },
    }));
}

test "azure stored copy parsing releases every partial allocation" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var page = try parseStoredCopiesAlloc(a, comptime copyBody(&.{ "<Name>p/a&amp;b</Name><Snapshot>s1</Snapshot>", "<Name>p/c</Name>" }, "n1"), 'v');
            defer page.deinit(a);
            try std.testing.expectEqualStrings("p/a&b", page.entries[0].key);
            try std.testing.expectEqual(types.StoredCopy.Kind.snapshot, page.entries[0].kind);
            try std.testing.expectEqual(types.StoredCopy.Kind.current, page.entries[1].kind);
            try std.testing.expectEqualStrings("vn1", page.next_continuation_token.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
