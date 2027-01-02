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
const httpx = @import("httpx");
const client_mod = @import("client.zig");
const s3_compat = @import("s3_compat.zig");
const test_support = @import("test_support.zig");
const types = @import("types.zig");
const parallel = @import("parallel.zig");
const transfer = @import("transfer.zig");

const Allocator = std.mem.Allocator;
const multipart_upload_threshold: u64 = 64 * 1024 * 1024;
const multipart_upload_min_part_bytes: u64 = 16 * 1024 * 1024;
const multipart_upload_max_part_bytes: u64 = 512 * 1024 * 1024;
const multipart_upload_part_alignment: u64 = 1024 * 1024;
const max_multipart_parts: u64 = 10_000;
const max_error_response_bytes: usize = 4 * 1024;
// HTTP admission reserves the response ceiling through every retry. A
// mutation returns headers or a small multipart XML document. Charge the
// upload bytes plus that envelope, leaving room for foreground reads.
const max_mutation_response_bytes: usize = 64 * 1024;
const max_list_response_bytes: usize = 8 * 1024 * 1024;
pub const Scheme = s3_compat.Scheme;
pub const AddressingStyle = s3_compat.AddressingStyle;
pub const Credentials = s3_compat.Credentials;
pub const EndpointResolution = s3_compat.EndpointResolution;
pub const RequestShape = s3_compat.RequestShape;
pub const S3Path = s3_compat.S3Path;

const KeyExchangePolicy = httpx.tls.KeyExchangePolicy;

fn s3TlsConfig(configured: httpx.ClientConfig, use_ssl: bool) !httpx.ClientConfig {
    const env = @import("antfly_platform").env;
    return configureS3Tls(configured, use_ssl, env.getenvSlice("ANTFLY_S3_TLS_KEY_EXCHANGE"), env.getenvSlice("ANTFLY_S3_TLS_CA_FILE"));
}

fn configureS3Tls(configured: httpx.ClientConfig, use_ssl: bool, minimum: ?[]const u8, ca_file: ?[]const u8) !httpx.ClientConfig {
    return @import("storage_tls.zig").configure(configured, use_ssl, minimum, ca_file) catch |err| return switch (err) {
        error.InvalidStorageTlsKeyExchange => error.InvalidS3TlsKeyExchange,
        error.StorageTlsRequired => error.S3TlsRequired,
        error.StorageCertificateVerificationRequired => error.S3CertificateVerificationRequired,
        else => err,
    };
}

pub const Config = struct {
    /// Null selects the same hybrid default for every endpoint.
    tls_key_exchange: ?KeyExchangePolicy = null,
    credentials: Credentials,
    sse_kms_key_id: ?[]u8 = null,
    addressing_style: AddressingStyle = .virtual_hosted,
    credential_provider: ?CredentialProvider = null,
    /// Optional hard ceiling for one object-store HTTP request. Production
    /// clients normally use the transport defaults; health probes set this so
    /// an unreachable endpoint cannot monopolize an API worker.
    request_timeout_ms: ?u64 = null,
    /// Optional policy evaluated against the exact resolved endpoint address
    /// immediately before connect. The policy and its context are borrowed for
    /// the lifetime of the client.
    address_filter: ?httpx.AddressFilter = null,
    /// Optional borrowed application runtime. When absent, the client owns a
    /// threaded fallback for standalone library use.
    io: ?std.Io = null,

    pub fn deinit(self: *Config, alloc: Allocator) void {
        self.credentials.deinit(alloc);
        if (self.sse_kms_key_id) |key| alloc.free(key);
        self.* = undefined;
    }

    pub fn setSseKmsKeyId(self: *Config, alloc: Allocator, key: ?[]const u8) !void {
        const owned = if (key) |id| blk: {
            if (!self.credentials.use_ssl or id.len == 0 or id.len > 2048) return error.InvalidSseKmsConfig;
            for (id) |ch| if (ch < 0x21 or ch > 0x7e) return error.InvalidSseKmsConfig;
            break :blk try alloc.dupe(u8, id);
        } else null;
        if (self.sse_kms_key_id) |previous| alloc.free(previous);
        self.sse_kms_key_id = owned;
    }

    fn encryptionHeaders(self: Config, buffer: *[2]HeaderPair) []const HeaderPair {
        const key = self.sse_kms_key_id orelse return &.{};
        buffer.* = .{
            .{ "x-amz-server-side-encryption", "aws:kms" },
            .{ "x-amz-server-side-encryption-aws-kms-key-id", key },
        };
        return buffer;
    }

    pub fn compat(self: Config) s3_compat.Config {
        return .{
            .endpoint = self.credentials.endpoint,
            .region = self.credentials.region,
            .access_key_id = self.credentials.access_key_id,
            .secret_access_key = self.credentials.secret_access_key,
            .session_token = self.credentials.session_token,
            .scheme = if (self.credentials.use_ssl) .https else .http,
            .addressing_style = self.addressing_style,
        };
    }
};

pub const DynamicCredentials = struct {
    pub const Borrowed = struct {
        ctx: *anyopaque,
        release: *const fn (*anyopaque) void,
    };

    pub const Ownership = union(enum) {
        owned,
        borrowed: Borrowed,
    };

    access_key_id: []u8,
    secret_access_key: []u8,
    session_token: ?[]u8 = null,
    ownership: Ownership = .owned,

    pub fn deinit(self: *DynamicCredentials, alloc: Allocator) void {
        switch (self.ownership) {
            .owned => {
                alloc.free(self.access_key_id);
                alloc.free(self.secret_access_key);
                if (self.session_token) |value| alloc.free(value);
            },
            .borrowed => |borrowed| borrowed.release(borrowed.ctx),
        }
        self.* = undefined;
    }
};

pub const CredentialProvider = struct {
    ptr: *anyopaque,
    get_fn: *const fn (*anyopaque, Allocator) anyerror!DynamicCredentials,

    pub fn get(self: CredentialProvider, alloc: Allocator) !DynamicCredentials {
        return try self.get_fn(self.ptr, alloc);
    }
};

pub const HeaderPair = [2][]const u8;

pub const HttpMethod = enum {
    GET,
    POST,
    PUT,
    DELETE,
    HEAD,

    fn toHttpx(self: HttpMethod) httpx.Method {
        return switch (self) {
            .GET => .GET,
            .POST => .POST,
            .PUT => .PUT,
            .DELETE => .DELETE,
            .HEAD => .HEAD,
        };
    }

    fn asBytes(self: HttpMethod) []const u8 {
        return switch (self) {
            .GET => "GET",
            .POST => "POST",
            .PUT => "PUT",
            .DELETE => "DELETE",
            .HEAD => "HEAD",
        };
    }
};

pub const TransportResponse = struct {
    content_range: ?types.ContentRange = null,
    status: u16,
    body: []u8,
    etag: ?[]u8 = null,
    content_type: ?[]u8 = null,
    content_length: ?u64 = null,
    version_id: ?[]u8 = null,
    checksum: ?types.ObjectChecksum = null,
    last_modified: ?[]u8 = null,
    server_date: ?[]u8 = null,

    pub fn deinit(self: *TransportResponse, alloc: Allocator) void {
        alloc.free(self.body);
        if (self.etag) |value| alloc.free(value);
        if (self.content_type) |value| alloc.free(value);
        if (self.version_id) |value| alloc.free(value);
        if (self.checksum) |*value| value.deinit(alloc);
        if (self.last_modified) |value| alloc.free(value);
        if (self.server_date) |value| alloc.free(value);
        self.* = undefined;
    }
};

const RequestFn = *const fn (?*anyopaque, Allocator, HttpMethod, []const u8, []const HeaderPair, ?[]const u8, ?[]const u8, ?usize, ?types.CancellationToken) anyerror!TransportResponse;

pub const HttpContext = struct {
    io: std.Io,
    /// Total ceiling shared by every HTTP request made by one S3 operation.
    /// Zero disables this additional ceiling.
    timeout_ms: ?u64 = null,
    client_config: httpx.ClientConfig = .{},
};

const HttpxTransport = struct {
    alloc: Allocator,
    io_impl: ?*std.Io.Threaded,
    client: httpx.Client,

    fn init(
        alloc: Allocator,
        request_timeout_ms: ?u64,
        shared_io: ?std.Io,
        address_filter: ?httpx.AddressFilter,
        key_exchange: KeyExchangePolicy,
        use_ssl: bool,
    ) !HttpxTransport {
        const io_impl: ?*std.Io.Threaded = if (shared_io == null) blk: {
            const owned = try alloc.create(std.Io.Threaded);
            owned.* = std.Io.Threaded.init(alloc, .{});
            break :blk owned;
        } else null;
        errdefer if (io_impl) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };
        var client_config: httpx.ClientConfig = if (request_timeout_ms) |timeout_ms| .{
            .timeouts = .{
                .connect_ms = timeout_ms,
                .read_ms = timeout_ms,
                .write_ms = timeout_ms,
                .keep_alive_ms = timeout_ms,
                .idle_ms = timeout_ms,
                .request_ms = timeout_ms,
            },
        } else .{};
        // S3 authorization is scoped to one exact authority and path. Never
        // replay it through redirects or ambient cookie state.
        client_config.redirect_policy = .noFollow();
        client_config.cookies_enabled = false;
        client_config.max_error_response_size = max_error_response_bytes;
        client_config.address_filter = address_filter;
        client_config.tls_key_exchange = key_exchange;
        client_config = try s3TlsConfig(client_config, use_ssl);
        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .client = httpx.Client.initWithConfig(alloc, shared_io orelse io_impl.?.io(), client_config),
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

    fn request(
        ctx: ?*anyopaque,
        alloc: Allocator,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
        cancellation: ?types.CancellationToken,
    ) !TransportResponse {
        const self: *HttpxTransport = @ptrCast(@alignCast(ctx.?));
        return httpxRequest(&self.client, alloc, method, url, headers, body, content_type, null, max_response_size, cancellation) catch |err|
            return normalizeTransportCancellation(err);
    }
};

const ContextHttpxTransport = struct {
    io: std.Io,
    client: httpx.Client,
    timeout_ms: ?u64,
    started_at: std.Io.Timestamp,

    fn init(alloc: Allocator, context: HttpContext) ContextHttpxTransport {
        var client_config = context.client_config;
        client_config.max_error_response_size = @min(
            client_config.max_error_response_size orelse max_error_response_bytes,
            max_error_response_bytes,
        );
        return .{
            .io = context.io,
            .client = httpx.Client.initWithConfig(alloc, context.io, client_config),
            .timeout_ms = context.timeout_ms,
            .started_at = std.Io.Timestamp.now(context.io, .awake),
        };
    }

    pub fn deinit(self: *ContextHttpxTransport) void {
        self.client.deinit();
        self.* = undefined;
    }

    fn remainingTimeoutMs(self: *const ContextHttpxTransport) !?u64 {
        try self.io.checkCancel();
        const timeout_ms = self.timeout_ms orelse return null;
        if (timeout_ms == 0) return 0;
        const elapsed_ns = std.Io.Timestamp.durationTo(
            self.started_at,
            std.Io.Timestamp.now(self.io, .awake),
        ).toNanoseconds();
        return try remainingRequestTimeoutMs(timeout_ms, elapsed_ns);
    }

    fn request(
        ctx: ?*anyopaque,
        alloc: Allocator,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
        cancellation: ?types.CancellationToken,
    ) !TransportResponse {
        const self: *ContextHttpxTransport = @ptrCast(@alignCast(ctx.?));
        var result = httpxRequest(
            &self.client,
            alloc,
            method,
            url,
            headers,
            body,
            content_type,
            try self.remainingTimeoutMs(),
            max_response_size,
            cancellation,
        ) catch |err| return normalizeTransportCancellation(err);
        errdefer result.deinit(alloc);
        _ = try self.remainingTimeoutMs();
        return result;
    }
};

fn normalizeTransportCancellation(err: anyerror) anyerror {
    return if (err == error.Cancelled) error.Canceled else err;
}

fn httpxRequest(
    client: *httpx.Client,
    alloc: Allocator,
    method: HttpMethod,
    url: []const u8,
    headers: []const HeaderPair,
    body: ?[]const u8,
    content_type: ?[]const u8,
    timeout_ms: ?u64,
    max_response_size: ?usize,
    cancellation: ?types.CancellationToken,
) !TransportResponse {
    var request_headers = std.ArrayListUnmanaged(HeaderPair).empty;
    defer request_headers.deinit(alloc);
    try request_headers.appendSlice(alloc, headers);
    if (content_type) |value| {
        try request_headers.append(alloc, .{ "Content-Type", value });
    }

    var response = try client.request(method.toHttpx(), url, .{
        .headers = request_headers.items,
        .body = body,
        .timeout_ms = timeout_ms,
        .max_response_size = max_response_size,
        .cancellation = if (cancellation) |token|
            httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn)
        else
            null,
    });
    defer response.deinit();

    var result = TransportResponse{
        .status = response.status.code,
        .body = try response.takeBodyAlloc(alloc),
    };
    errdefer result.deinit(alloc);
    if (response.headers.get("ETag")) |value| result.etag = try alloc.dupe(u8, value);
    if (response.headers.get("Content-Type")) |value| result.content_type = try alloc.dupe(u8, value);
    if (response.status.code == 206) {
        if (response.headers.get("Content-Range")) |value| result.content_range = try types.ContentRange.parse(value);
    }
    result.content_length = if (response.headers.get("Content-Length")) |value| std.fmt.parseInt(u64, value, 10) catch null else null;
    if (response.headers.get("x-amz-version-id")) |value| result.version_id = try alloc.dupe(u8, value);
    result.checksum = try checksumFromHeaders(alloc, &response.headers);
    if (response.headers.get("Last-Modified")) |value| result.last_modified = try alloc.dupe(u8, value);
    if (response.headers.get("Date")) |value| result.server_date = try alloc.dupe(u8, value);
    return result;
}

fn checksumFromHeaders(alloc: Allocator, headers: *const httpx.Headers) !?types.ObjectChecksum {
    const Candidate = struct {
        name: []const u8,
        algorithm: types.ObjectChecksumAlgorithm,
    };
    const candidates = [_]Candidate{
        .{ .name = "x-amz-checksum-sha512", .algorithm = .sha512_base64 },
        .{ .name = "x-amz-checksum-sha256", .algorithm = .sha256_base64 },
        .{ .name = "x-amz-checksum-sha1", .algorithm = .sha1_base64 },
        .{ .name = "x-amz-checksum-crc64nvme", .algorithm = .crc64nvme_base64 },
        .{ .name = "x-amz-checksum-crc32c", .algorithm = .crc32c_base64 },
        .{ .name = "x-amz-checksum-crc32", .algorithm = .crc32_base64 },
        .{ .name = "x-amz-checksum-md5", .algorithm = .md5_base64 },
        .{ .name = "x-amz-checksum-xxhash128", .algorithm = .xxhash128_base64 },
        .{ .name = "x-amz-checksum-xxhash64", .algorithm = .xxhash64_base64 },
        .{ .name = "x-amz-checksum-xxhash3", .algorithm = .xxhash3_base64 },
    };
    const checksum_type: types.ObjectChecksumType = if (headers.get("x-amz-checksum-type")) |value|
        if (std.ascii.eqlIgnoreCase(value, "FULL_OBJECT"))
            .full_object
        else if (std.ascii.eqlIgnoreCase(value, "COMPOSITE"))
            .composite
        else
            .unknown
    else
        .unknown;

    for (candidates) |candidate| {
        if (headers.get(candidate.name)) |value| {
            const effective_type: types.ObjectChecksumType = if (candidate.algorithm == .crc64nvme_base64)
                .full_object
            else
                checksum_type;
            const normalized = normalizeS3ChecksumValue(value, effective_type);
            return .{
                .algorithm = candidate.algorithm,
                .value = try alloc.dupe(u8, normalized.value),
                .checksum_type = normalized.checksum_type,
                .part_count = normalized.part_count,
            };
        }
    }
    return null;
}

const NormalizedS3ChecksumValue = struct {
    value: []const u8,
    checksum_type: types.ObjectChecksumType,
    part_count: ?u32 = null,
};

fn normalizeS3ChecksumValue(value: []const u8, checksum_type: types.ObjectChecksumType) NormalizedS3ChecksumValue {
    var normalized = NormalizedS3ChecksumValue{
        .value = value,
        .checksum_type = checksum_type,
    };
    if (checksum_type == .full_object) return normalized;

    const separator = std.mem.lastIndexOfScalar(u8, value, '-') orelse return normalized;
    if (separator == 0 or separator + 1 == value.len) return normalized;
    const part_count = std.fmt.parseUnsigned(u32, value[separator + 1 ..], 10) catch return normalized;
    if (part_count == 0) return normalized;

    normalized.value = value[0..separator];
    normalized.checksum_type = .composite;
    normalized.part_count = part_count;
    return normalized;
}

fn replaceChecksum(alloc: Allocator, destination: *?types.ObjectChecksum, source: ?types.ObjectChecksum) !void {
    const value = source orelse return;
    const replacement = try value.clone(alloc);
    if (destination.*) |*current| current.deinit(alloc);
    destination.* = replacement;
}

fn checksumModeFallbackStatus(status: u16) bool {
    return switch (status) {
        // AWS can require additional KMS permissions for checksum mode, while
        // S3-compatible providers commonly report an unsupported request as
        // Bad Request, Method Not Allowed, or Not Implemented.
        400, 403, 405, 501 => true,
        else => false,
    };
}

test "s3 response checksum parsing preserves provider algorithm and checksum type" {
    const alloc = std.testing.allocator;
    var composite_headers = httpx.Headers.init(alloc);
    defer composite_headers.deinit();
    try composite_headers.append("x-amz-checksum-sha256", "YWJjZA==-3");
    try composite_headers.append("x-amz-checksum-type", "COMPOSITE");

    var composite = (try checksumFromHeaders(alloc, &composite_headers)).?;
    defer composite.deinit(alloc);
    try std.testing.expectEqual(types.ObjectChecksumAlgorithm.sha256_base64, composite.algorithm);
    try std.testing.expectEqualStrings("YWJjZA==", composite.value);
    try std.testing.expectEqual(types.ObjectChecksumType.composite, composite.checksum_type);
    try std.testing.expectEqual(@as(?u32, 3), composite.part_count);

    var default_headers = httpx.Headers.init(alloc);
    defer default_headers.deinit();
    try default_headers.append("x-amz-checksum-crc64nvme", "crc64-body");
    var default = (try checksumFromHeaders(alloc, &default_headers)).?;
    defer default.deinit(alloc);
    try std.testing.expectEqual(types.ObjectChecksumAlgorithm.crc64nvme_base64, default.algorithm);
    try std.testing.expectEqualStrings("crc64-body", default.value);
    try std.testing.expectEqual(types.ObjectChecksumType.full_object, default.checksum_type);
}

test "s3 checksum replacement retains the old value on allocation failure" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            var destination: ?types.ObjectChecksum = .{
                .algorithm = .crc64nvme_base64,
                .value = try alloc.dupe(u8, "old"),
                .checksum_type = .full_object,
            };
            defer if (destination) |*value| value.deinit(alloc);
            const source = types.ObjectChecksum{
                .algorithm = .sha256_base64,
                .value = @constCast("new"),
                .checksum_type = .composite,
                .part_count = 3,
            };
            try replaceChecksum(alloc, &destination, source);
            try std.testing.expectEqualStrings("new", destination.?.value);
            try std.testing.expectEqual(@as(?u32, 3), destination.?.part_count);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

fn remainingRequestTimeoutMs(timeout_ms: u64, elapsed_ns: i96) !u64 {
    if (timeout_ms == 0) return 0;
    const timeout_ns = @as(i96, timeout_ms) * std.time.ns_per_ms;
    const bounded_elapsed_ns = @max(@as(i96, 0), elapsed_ns);
    if (bounded_elapsed_ns >= timeout_ns) return error.Timeout;
    const remaining_ns = timeout_ns - bounded_elapsed_ns;
    return @intCast(@max(
        @as(i96, 1),
        @divTrunc(remaining_ns + std.time.ns_per_ms - 1, std.time.ns_per_ms),
    ));
}

test "S3 transport selects the strongest configured key exchange" {
    try std.testing.expectEqual(KeyExchangePolicy.compatible, (try configureS3Tls(.{ .tls_key_exchange = .compatible }, true, null, null)).tls_key_exchange);
    try std.testing.expectEqual(KeyExchangePolicy.require_hybrid, (try configureS3Tls(.{ .tls_key_exchange = .compatible }, true, "require_hybrid", null)).tls_key_exchange);
    try std.testing.expectEqual(KeyExchangePolicy.require_mlkem1024, (try configureS3Tls(.{ .tls_key_exchange = .require_mlkem1024 }, true, "compatible", null)).tls_key_exchange);
    try std.testing.expectError(error.InvalidS3TlsKeyExchange, configureS3Tls(.{}, true, "typo", null));
    const cfg: Config = .{
        .credentials = .{ .endpoint = &.{}, .access_key_id = &.{}, .secret_access_key = &.{}, .region = &.{} },
        .tls_key_exchange = .require_mlkem1024,
        .io = std.testing.io,
    };
    var owned = try Client.init(std.testing.allocator, cfg);
    defer owned.deinit();
    try std.testing.expectEqual(KeyExchangePolicy.require_mlkem1024, owned.owned_httpx.?.client.config.tls_key_exchange);
    var scoped = try Client.initWithHttpContext(std.testing.allocator, cfg, .{ .io = std.testing.io, .client_config = .{ .tls_key_exchange = .require_hybrid } });
    defer scoped.deinit();
    try std.testing.expectEqual(KeyExchangePolicy.require_mlkem1024, scoped.owned_context_httpx.?.client.config.tls_key_exchange);
}

test "S3 requires hybrid key exchange by default regardless of endpoint" {
    const alloc = std.testing.allocator;
    const env = @import("antfly_platform").env;
    if (env.getenvSlice("ANTFLY_S3_TLS_KEY_EXCHANGE") != null or env.getenvSlice("ANTFLY_S3_TLS_CA_FILE") != null) return error.SkipZigTest;
    const Case = struct { endpoint: []const u8, configured: ?KeyExchangePolicy = null, caller: ?KeyExchangePolicy = null, expected: KeyExchangePolicy };
    for ([_]Case{
        .{ .endpoint = "s3.wasabisys.com", .expected = .hybrid_on_tls },
        .{ .endpoint = "s3.amazonaws.com", .expected = .hybrid_on_tls },
        .{ .endpoint = "s3.wasabisys.com", .configured = .prefer_hybrid, .caller = .hybrid_on_tls, .expected = .hybrid_on_tls },
        .{ .endpoint = "s3.wasabisys.com", .caller = .require_hybrid, .expected = .require_hybrid },
    }) |case| {
        var cfg: Config = .{
            .credentials = .{ .endpoint = try alloc.dupe(u8, case.endpoint), .access_key_id = &.{}, .secret_access_key = &.{}, .region = &.{} },
            .tls_key_exchange = case.configured,
            .io = std.testing.io,
        };
        var context: HttpContext = .{ .io = std.testing.io };
        if (case.caller) |policy| context.client_config.tls_key_exchange = policy;
        var scoped = try Client.initWithHttpContext(alloc, cfg, context);
        defer scoped.deinit();
        try std.testing.expectEqual(case.expected, scoped.owned_context_httpx.?.client.config.tls_key_exchange);
        if (case.caller != null) continue;
        // Each client owns the endpoint it was given.
        cfg.credentials.endpoint = try alloc.dupe(u8, case.endpoint);
        var owned = try Client.init(alloc, cfg);
        defer owned.deinit();
        try std.testing.expectEqual(case.expected, owned.owned_httpx.?.client.config.tls_key_exchange);
    }
}

test "S3 transport refuses plaintext when a hybrid minimum is configured" {
    const cfg: Config = .{
        .credentials = .{ .endpoint = &.{}, .access_key_id = &.{}, .secret_access_key = &.{}, .region = &.{}, .use_ssl = false },
        .io = std.testing.io,
    };
    var required = cfg;
    required.tls_key_exchange = .require_hybrid;
    try std.testing.expectError(error.S3TlsRequired, Client.init(std.testing.allocator, required));
    try std.testing.expectError(error.S3TlsRequired, Client.initWithHttpContext(std.testing.allocator, cfg, .{
        .io = std.testing.io,
        .client_config = .{ .tls_key_exchange = .require_mlkem1024 },
    }));
    try std.testing.expectError(error.S3TlsRequired, configureS3Tls(.{}, false, "require_hybrid", null));
    try std.testing.expectEqual(KeyExchangePolicy.hybrid_on_tls, (try configureS3Tls(.{}, false, null, null)).tls_key_exchange);
}

test "S3 transport accepts a private CA file only with verified HTTPS" {
    const env_ca = "/run/keys/s3-ca.pem";
    const caller_ca = "/etc/antfly/s3-ca.pem";
    try std.testing.expectEqualStrings(env_ca, (try configureS3Tls(.{}, true, "require_hybrid", env_ca)).tls_ca_file.?);
    try std.testing.expectEqualStrings(caller_ca, (try configureS3Tls(.{ .tls_ca_file = caller_ca }, true, null, env_ca)).tls_ca_file.?);
    try std.testing.expectError(error.InvalidCaFilePath, configureS3Tls(.{}, true, null, "ca.pem"));
    try std.testing.expectError(error.S3TlsRequired, configureS3Tls(.{}, false, null, env_ca));
    try std.testing.expectError(error.S3CertificateVerificationRequired, configureS3Tls(.{ .verify_ssl = false }, true, null, env_ca));
    try std.testing.expectError(error.S3CertificateVerificationRequired, configureS3Tls(.{ .verify_ssl = false }, true, "require_mlkem1024_mldsa87", null));
}

test "s3 http transport borrows a shared io runtime" {
    const alloc = std.testing.allocator;
    var shared = std.Io.Threaded.init(alloc, .{});
    defer shared.deinit();
    var transport = try HttpxTransport.init(alloc, null, shared.io(), null, .compatible, true);
    defer transport.deinit();
    try std.testing.expect(transport.io_impl == null);
    try std.testing.expect(!transport.client.config.redirect_policy.follow_redirects);
    try std.testing.expect(!transport.client.config.cookies_enabled);

    var fallback = try HttpxTransport.init(alloc, null, null, null, .compatible, true);
    defer fallback.deinit();
    try std.testing.expect(fallback.io_impl != null);
    try std.testing.expect(fallback.client.io.userdata == @as(?*anyopaque, @ptrCast(fallback.io_impl.?)));
}

test "request-scoped S3 transport preserves caller IO and client config" {
    var transport = ContextHttpxTransport.init(std.testing.allocator, .{
        .io = std.testing.io,
        .timeout_ms = 250,
        .client_config = .{
            .keep_alive = false,
            .timeouts = .{ .read_ms = 123 },
        },
    });
    defer transport.deinit();

    try std.testing.expectEqual(std.testing.io.userdata, transport.client.io.userdata);
    try std.testing.expect(!transport.client.config.keep_alive);
    try std.testing.expectEqual(@as(u64, 123), transport.client.config.timeouts.read_ms);
    const remaining = (try transport.remainingTimeoutMs()).?;
    try std.testing.expect(remaining > 0 and remaining <= 250);
    try std.testing.expectEqual(@as(u64, 0), try remainingRequestTimeoutMs(0, std.time.ns_per_s));
    try std.testing.expectEqual(@as(u64, 1), try remainingRequestTimeoutMs(250, 249 * std.time.ns_per_ms + 1));
    try std.testing.expectError(error.Timeout, remainingRequestTimeoutMs(250, 250 * std.time.ns_per_ms));
}

test "s3 small writes and listings share a provider budget with outstanding reads" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        const Ip = std.Io.net.IpAddress;
        fn connect(_: ?*anyopaque, _: *const Ip, _: Ip.ConnectOptions) Ip.ConnectError!std.Io.net.Socket {
            return error.ConnectionRefused;
        }
    };
    var vtable = std.testing.io.vtable.*;
    vtable.netConnectIp = Probe.connect;
    // Hold one ordinary read live. Nonblocking admission distinguishes a
    // full byte gate from the sentinel connector without waiting on clocks.
    const reading = 16 * 1024 * 1024;
    var requests: httpx.RequestLimit = .{ .capacity = 8, .active = 1, .max_bytes = 64 * 1024 * 1024, .active_bytes = reading };
    const cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "127.0.0.1:9000"),
            .use_ssl = false,
            .access_key_id = try alloc.dupe(u8, "minioadmin"),
            .secret_access_key = try alloc.dupe(u8, "miniosecret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    var s3_client = try Client.initWithHttpContext(alloc, cfg, .{
        .io = .{ .userdata = std.testing.io.userdata, .vtable = &vtable },
        .client_config = .{ .request_limit = &requests, .speculative_io = true, .retry_policy = .{ .max_retries = 0 } },
    });
    defer s3_client.deinit();
    var client = s3_client.client();
    try std.testing.expectError(error.ConnectionRefused, client.putObject("bucket", "key", "payload", .{}));
    try std.testing.expectError(error.ConnectionRefused, client.listObjects("bucket", .{}));
    try std.testing.expectError(error.ConnectionRefused, client.deleteObject("bucket", "key", .{}));
    // Object reads still reserve the caller's entire requested payload.
    try std.testing.expectError(error.ConcurrencyUnavailable, client.getObject("bucket", "key", .{
        .skip_metadata_probe = true,
        .max_response_bytes = 64 * 1024 * 1024,
    }));
    try std.testing.expectEqual(1, requests.active);
    try std.testing.expectEqual(reading, requests.active_bytes);
}

test "s3 cancellation reaches active read and write transport requests" {
    const alloc = std.testing.allocator;
    const State = struct {
        signal: *std.atomic.Value(bool),
        expected_method: HttpMethod = .GET,
        calls: usize = 0,

        fn request(
            ptr: ?*anyopaque,
            _: Allocator,
            method: HttpMethod,
            _: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            cancellation: ?types.CancellationToken,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            try std.testing.expectEqual(self.expected_method, method);
            self.signal.store(true, .release);
            try cancellation.?.check();
            return error.TestExpectedCancellation;
        }
    };

    var signal = std.atomic.Value(bool).init(false);
    var state = State{ .signal = &signal };
    const cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "s3.example.test"),
            .use_ssl = true,
            .access_key_id = try alloc.dupe(u8, "access"),
            .secret_access_key = try alloc.dupe(u8, "secret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    var s3_client = Client.initWithRequestFn(alloc, cfg, &state, State.request);
    var client = s3_client.client();
    defer client.deinit();

    try std.testing.expectError(
        error.Canceled,
        client.getObject("bucket", "object", .{
            .range = .{ .offset = 0, .length = 1 },
            .skip_metadata_probe = true,
            .max_response_bytes = 1,
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 1), state.calls);

    signal.store(false, .release);
    state.expected_method = .HEAD;
    try std.testing.expectError(
        error.Canceled,
        client.statObjectWithOptions("bucket", "object", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 2), state.calls);

    signal.store(false, .release);
    state.expected_method = .PUT;
    try std.testing.expectError(
        error.Canceled,
        client.putObject("bucket", "object", "payload", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 3), state.calls);

    signal.store(false, .release);
    state.expected_method = .HEAD;
    try std.testing.expectError(
        error.Canceled,
        client.bucketExistsWithOptions("bucket", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 4), state.calls);

    signal.store(false, .release);
    state.expected_method = .PUT;
    try std.testing.expectError(
        error.Canceled,
        client.makeBucketWithOptions("bucket", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 5), state.calls);

    signal.store(false, .release);
    state.expected_method = .GET;
    try std.testing.expectError(
        error.Canceled,
        client.listObjects("bucket", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 6), state.calls);

    signal.store(false, .release);
    state.expected_method = .DELETE;
    try std.testing.expectError(
        error.Canceled,
        client.deleteObject("bucket", "object", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 7), state.calls);
}

pub const Client = struct {
    alloc: Allocator,
    cfg: Config,
    request_ctx: ?*anyopaque,
    request_fn: RequestFn,
    owned_httpx: ?*HttpxTransport,
    owned_context_httpx: ?*ContextHttpxTransport,

    fn operationIo(self: *const Client) ?std.Io {
        if (self.cfg.io) |io| return io;
        if (self.owned_httpx) |transport| return transport.client.io;
        if (self.owned_context_httpx) |transport| return transport.io;
        return null;
    }

    pub fn init(alloc: Allocator, cfg: Config) !Client {
        const transport = try alloc.create(HttpxTransport);
        errdefer alloc.destroy(transport);
        transport.* = try HttpxTransport.init(alloc, cfg.request_timeout_ms, cfg.io, cfg.address_filter, cfg.tls_key_exchange orelse KeyExchangePolicy.hybrid_on_tls, cfg.credentials.use_ssl);
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .request_ctx = transport,
            .request_fn = HttpxTransport.request,
            .owned_httpx = transport,
            .owned_context_httpx = null,
        };
    }

    /// Initializes the S3 client on caller-owned I/O. The optional timeout is
    /// one total ceiling shared across the request sequence (for example,
    /// metadata HEAD plus ranged GET), rather than restarting per request.
    pub fn initWithHttpContext(alloc: Allocator, cfg: Config, context: HttpContext) !Client {
        try context.io.checkCancel();
        const transport = try alloc.create(ContextHttpxTransport);
        errdefer alloc.destroy(transport);
        var effective = context;
        const configured = cfg.tls_key_exchange orelse KeyExchangePolicy.hybrid_on_tls;
        const caller = effective.client_config.tls_key_exchange;
        effective.client_config.tls_key_exchange = @fromBackingInt(@max(@backingInt(caller), @backingInt(configured)));
        effective.client_config = try s3TlsConfig(effective.client_config, cfg.credentials.use_ssl);
        transport.* = ContextHttpxTransport.init(alloc, effective);
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .request_ctx = transport,
            .request_fn = ContextHttpxTransport.request,
            .owned_httpx = null,
            .owned_context_httpx = transport,
        };
    }

    /// Bound the next operation of a client kept across operations. Requires a
    /// client from `initWithHttpContext` with no request in flight.
    pub fn rearm(self: *Client, timeout_ms: u64, _: ?u64, body_allocator: ?Allocator) void {
        const transport = self.owned_context_httpx.?;
        transport.timeout_ms = timeout_ms;
        transport.started_at = std.Io.Timestamp.now(transport.io, .awake);
        transport.client.config.http1_response_body_allocator = body_allocator;
    }

    pub fn initWithRequestFn(
        alloc: Allocator,
        cfg: Config,
        request_ctx: ?*anyopaque,
        request_fn: RequestFn,
    ) Client {
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .request_ctx = request_ctx,
            .request_fn = request_fn,
            .owned_httpx = null,
            .owned_context_httpx = null,
        };
    }

    pub fn deinit(self: *Client) void {
        if (self.owned_httpx) |transport| {
            transport.deinit();
            self.alloc.destroy(transport);
        }
        if (self.owned_context_httpx) |transport| {
            transport.deinit();
            self.alloc.destroy(transport);
        }
        self.cfg.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn client(self: *Client) client_mod.Client {
        return .{
            .allocator = self.alloc,
            .ptr = self,
            .vtable = if (self.owned_httpx != null or self.owned_context_httpx != null) &parallel_vtable else &vtable,
        };
    }

    fn bucketExists(self: *Client, bucket: []const u8, opts: types.BucketOptions) !bool {
        var target = try bucketTargetAlloc(self.alloc, self.cfg, bucket);
        defer target.deinit(self.alloc);

        var response = try self.performWithResponseLimitAndCancellationAlloc(self.alloc, .HEAD, target, &.{}, null, null, null, opts.cancellation);
        defer response.deinit(self.alloc);
        return switch (response.status) {
            200, 204 => true,
            301 => error.BucketRegionMismatch,
            401, 403 => error.AccessDenied,
            404 => false,
            else => return unexpectedStatusError(response.status),
        };
    }

    fn makeBucket(self: *Client, bucket: []const u8, opts: types.BucketOptions) !void {
        var target = try bucketTargetAlloc(self.alloc, self.cfg, bucket);
        defer target.deinit(self.alloc);

        var response = try self.performWithResponseLimitAndCancellationAlloc(self.alloc, .PUT, target, &.{}, "", null, null, opts.cancellation);
        defer response.deinit(self.alloc);
        switch (response.status) {
            200, 201 => return,
            409 => return,
            else => return unexpectedStatusError(response.status),
        }
    }

    fn putObject(
        self: *Client,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        opts: types.PutOptions,
    ) !types.PutResult {
        if (opts.cancellation) |token| try token.check();
        var target = try objectTargetAlloc(alloc, self.cfg, bucket, key);
        defer target.deinit(alloc);

        var headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer headers.deinit(alloc);
        const owned_if_match = try appendConditionalHeaders(alloc, &headers, opts.if_match_etag, opts.if_none_match);
        defer if (owned_if_match) |value| alloc.free(value);
        var encryption_headers: [2]HeaderPair = undefined;
        try headers.appendSlice(alloc, self.cfg.encryptionHeaders(&encryption_headers));
        if (opts.checksum_sha256_base64) |value| {
            try headers.append(alloc, .{ "x-amz-checksum-sha256", value });
        }

        var response = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .PUT,
            target,
            headers.items,
            body,
            opts.content_type,
            null,
            opts.cancellation,
        );
        defer response.deinit(alloc);

        switch (response.status) {
            200, 201 => {},
            304, 412 => return error.PreconditionFailed,
            404 => return error.FileNotFound,
            else => return unexpectedStatusError(response.status),
        }
        const etag = if (response.etag) |value| try alloc.dupe(u8, stripQuotes(value)) else null;
        errdefer if (etag) |value| alloc.free(value);
        return .{
            .etag = etag,
            .version_id = if (response.version_id) |value| try alloc.dupe(u8, value) else null,
        };
    }

    const PartUpload = struct {
        client: *Client,
        alloc: Allocator,
        io: ?std.Io,
        source: types.UploadSource,
        source_mutex: *std.Io.Mutex,
        bucket: []const u8,
        key: []const u8,
        upload_id: []const u8,
        part_bytes: u64,
        /// One slot per part, written only by the worker that owns the part.
        etags: [][]u8,

        pub fn run(self: *const PartUpload, index: usize, buffer: []u8, cancellation: ?types.CancellationToken) !void {
            const alloc = self.alloc;
            if (cancellation) |token| try token.check();
            const offset = index * self.part_bytes;
            const part = buffer[0..@intCast(@min(self.source.size - offset, self.part_bytes))];
            try self.source.readPart(self.io, self.source_mutex, offset, part, cancellation);
            const part_number_text = try std.fmt.allocPrint(alloc, "{d}", .{index + 1});
            defer alloc.free(part_number_text);
            var query = std.ArrayListUnmanaged(QueryPair).empty;
            errdefer deinitQueryList(alloc, &query);
            try appendQueryPair(alloc, &query, "partNumber", part_number_text);
            try appendQueryPair(alloc, &query, "uploadId", self.upload_id);
            const query_pairs = try query.toOwnedSlice(alloc);
            defer freeQueryPairs(alloc, query_pairs);
            var target = try objectTargetAllocWithQuery(alloc, self.client.cfg, self.bucket, self.key, query_pairs);
            defer target.deinit(alloc);
            var response = try self.client.performWithResponseLimitAndCancellationAlloc(
                alloc,
                .PUT,
                target,
                &.{},
                part,
                null,
                null,
                cancellation,
            );
            defer response.deinit(alloc);
            if (response.status != 200) return unexpectedStatusError(response.status);
            self.etags[index] = try alloc.dupe(u8, response.etag orelse return error.MissingMultipartEtag);
        }
    };

    fn putSourceWithThreshold(
        self: *Client,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        source: types.UploadSource,
        opts: types.PutOptions,
        multipart_threshold: u64,
    ) !types.PutResult {
        if (opts.cancellation) |token| try token.check();
        if (source.size <= multipart_threshold) {
            const body = try alloc.alloc(u8, @intCast(source.size));
            defer alloc.free(body);
            defer std.crypto.secureZero(u8, body);
            try source.readExact(0, body, opts.cancellation);
            try source.verifyEnd(opts.cancellation);
            return try self.putObject(alloc, bucket, key, body, opts);
        }
        if (opts.if_match_etag != null or opts.if_none_match) return error.ConditionalMultipartUnsupported;
        const required_part_bytes = ((source.size - 1) / max_multipart_parts) + 1;
        const aligned_part_bytes = std.mem.alignForward(u64, required_part_bytes, multipart_upload_part_alignment);
        const part_bytes = @max(multipart_upload_min_part_bytes, aligned_part_bytes);
        if (part_bytes > multipart_upload_max_part_bytes) return error.ObjectTooLarge;
        const part_count = ((source.size - 1) / part_bytes) + 1;
        if (part_count > max_multipart_parts) return error.ObjectTooLarge;

        var initiate_query = std.ArrayListUnmanaged(QueryPair).empty;
        errdefer deinitQueryList(alloc, &initiate_query);
        try appendQueryPair(alloc, &initiate_query, "uploads", "");
        const initiate_pairs = try initiate_query.toOwnedSlice(alloc);
        defer freeQueryPairs(alloc, initiate_pairs);
        var initiate_target = try objectTargetAllocWithQuery(alloc, self.cfg, bucket, key, initiate_pairs);
        defer initiate_target.deinit(alloc);
        var encryption_headers: [2]HeaderPair = undefined;
        var initiated = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .POST,
            initiate_target,
            self.cfg.encryptionHeaders(&encryption_headers),
            null,
            opts.content_type,
            null,
            opts.cancellation,
        );
        defer initiated.deinit(alloc);
        if (initiated.status != 200) return unexpectedStatusError(initiated.status);
        const upload_id = try requiredTagAlloc(alloc, initiated.body, "UploadId");
        defer alloc.free(upload_id);

        var completed = false;
        defer if (!completed) {
            var cleanup_deadline: ?transfer.CleanupDeadline = if (self.operationIo()) |cleanup_io|
                transfer.CleanupDeadline.init(cleanup_io)
            else
                null;
            self.abortMultipartUpload(
                bucket,
                key,
                upload_id,
                if (cleanup_deadline) |*deadline| deadline.token() else null,
            ) catch {};
        };
        const etags = try alloc.alloc([]u8, @intCast(part_count));
        @memset(etags, &.{});
        defer {
            for (etags) |etag| alloc.free(etag);
            alloc.free(etags);
        }
        const worker_io = self.client().fanOutIo();
        var source_mutex: std.Io.Mutex = .init;
        const upload: PartUpload = .{
            .client = self,
            .alloc = alloc,
            .io = worker_io,
            .source = source,
            .source_mutex = &source_mutex,
            .bucket = bucket,
            .key = key,
            .upload_id = upload_id,
            .part_bytes = part_bytes,
            .etags = etags,
        };
        try parallel.forEach(&upload, .{
            .alloc = alloc,
            .io = worker_io,
            .workers = transfer.partWorkers(part_bytes),
            .count = etags.len,
            .buffer_bytes = @intCast(part_bytes),
            .cancellation = opts.cancellation,
        });
        try source.verifyEnd(opts.cancellation);
        if (opts.cancellation) |token| try token.check();

        const completion_xml = try completeMultipartXmlAlloc(alloc, etags);
        defer alloc.free(completion_xml);
        var complete_query = std.ArrayListUnmanaged(QueryPair).empty;
        errdefer deinitQueryList(alloc, &complete_query);
        try appendQueryPair(alloc, &complete_query, "uploadId", upload_id);
        const complete_pairs = try complete_query.toOwnedSlice(alloc);
        defer freeQueryPairs(alloc, complete_pairs);
        var complete_target = try objectTargetAllocWithQuery(alloc, self.cfg, bucket, key, complete_pairs);
        defer complete_target.deinit(alloc);
        var response = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .POST,
            complete_target,
            &.{},
            completion_xml,
            "application/xml",
            null,
            opts.cancellation,
        );
        defer response.deinit(alloc);
        if (response.status != 200) return unexpectedStatusError(response.status);
        if (findBlock(response.body, "Error", 0) != null) return error.MultipartCompletionFailed;
        completed = true;
        const result_etag = if (response.etag) |value|
            try alloc.dupe(u8, stripQuotes(value))
        else if (try optionalTagAlloc(alloc, response.body, "ETag")) |value| blk: {
            defer alloc.free(value);
            break :blk try alloc.dupe(u8, stripQuotes(value));
        } else null;
        errdefer if (result_etag) |value| alloc.free(value);
        return .{
            .etag = result_etag,
            .version_id = if (response.version_id) |value| try alloc.dupe(u8, value) else null,
        };
    }

    fn abortMultipartUpload(
        self: *Client,
        bucket: []const u8,
        key: []const u8,
        upload_id: []const u8,
        cancellation: ?types.CancellationToken,
    ) !void {
        var query = std.ArrayListUnmanaged(QueryPair).empty;
        errdefer deinitQueryList(self.alloc, &query);
        try appendQueryPair(self.alloc, &query, "uploadId", upload_id);
        const query_pairs = try query.toOwnedSlice(self.alloc);
        defer freeQueryPairs(self.alloc, query_pairs);
        var target = try objectTargetAllocWithQuery(self.alloc, self.cfg, bucket, key, query_pairs);
        defer target.deinit(self.alloc);
        var response = try self.performWithResponseLimitAndCancellationAlloc(
            self.alloc,
            .DELETE,
            target,
            &.{},
            null,
            null,
            null,
            cancellation,
        );
        defer response.deinit(self.alloc);
        if (response.status != 200 and response.status != 204 and response.status != 404)
            return unexpectedStatusError(response.status);
    }

    fn getObject(
        self: *Client,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        opts: types.GetOptions,
    ) !types.GetResult {
        var meta = if (opts.skip_metadata_probe) blk: {
            const owned_bucket = try alloc.dupe(u8, bucket);
            errdefer alloc.free(owned_bucket);
            const owned_key = try alloc.dupe(u8, key);
            break :blk types.ObjectMetadata{
                .bucket = owned_bucket,
                .key = owned_key,
                .content_length = 0,
            };
        } else try self.statObjectVersion(alloc, bucket, key, opts.version_id, opts.cancellation);
        errdefer meta.deinit(alloc);
        if (opts.version_id) |expected| if (meta.version_id) |actual| {
            if (!std.mem.eql(u8, actual, expected)) return error.PreconditionFailed;
        };
        // Keep an ordinary current-object read on the ordinary GetObject
        // permission path. Supplying a probed version ID would require
        // s3:GetObjectVersion even though the caller did not request one.
        const effective_version_id = opts.version_id;
        const query = try buildObjectQueryAlloc(alloc, effective_version_id, opts.part_number);
        defer freeQueryPairs(alloc, query);
        var target = try objectTargetAllocWithQuery(alloc, self.cfg, bucket, key, query);
        defer target.deinit(alloc);

        var headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer headers.deinit(alloc);
        const effective_if_match: ?[]const u8 = if (opts.if_match_etag) |value|
            value
        else if (!opts.skip_metadata_probe and opts.version_id == null)
            meta.etag
        else
            null;
        const owned_if_match = try appendConditionalHeaders(alloc, &headers, effective_if_match, false);
        defer if (owned_if_match) |value| alloc.free(value);
        if (opts.range) |range| {
            const value = try byteRangeHeaderAlloc(alloc, range);
            errdefer alloc.free(value);
            try headers.append(alloc, .{ "Range", value });
        }
        defer {
            for (headers.items) |pair| {
                if (std.mem.eql(u8, pair[0], "Range")) alloc.free(pair[1]);
            }
        }

        var response = try self.performReadWithChecksumFallbackAlloc(
            alloc,
            .GET,
            target,
            headers.items,
            opts.max_response_bytes,
            opts.cancellation,
        );
        errdefer response.deinit(alloc);
        switch (response.status) {
            200, 206 => {},
            304, 412 => return error.PreconditionFailed,
            404 => return error.FileNotFound,
            416 => return error.InvalidRange,
            else => return unexpectedStatusError(response.status),
        }

        // A HEAD probe cannot stand in for the GET's response tag. A
        // compatible endpoint might ignore the condition and return 206.
        if (effective_if_match) |expected| {
            if (!types.sameEntityTag(expected, response.etag)) return error.PreconditionFailed;
        }
        meta.content_length = @intCast(response.body.len);
        if (response.etag) |value| {
            const next = try alloc.dupe(u8, stripQuotes(value));
            if (meta.etag) |current| alloc.free(current);
            meta.etag = next;
        }
        if (response.content_type) |value| {
            const next = try alloc.dupe(u8, value);
            if (meta.content_type) |current| alloc.free(current);
            meta.content_type = next;
        }
        if (response.version_id) |value| {
            if (opts.version_id) |expected| if (!std.mem.eql(u8, value, expected)) return error.PreconditionFailed;
            const next = try alloc.dupe(u8, value);
            if (meta.version_id) |current| alloc.free(current);
            meta.version_id = next;
        } else if (opts.version_id) |expected| {
            if (meta.version_id) |actual| {
                if (!std.mem.eql(u8, actual, expected)) return error.PreconditionFailed;
            } else {
                // An explicitly qualified URL retains its selector even when
                // the endpoint omits the response version header.
                meta.version_id = try alloc.dupe(u8, expected);
            }
        }
        try replaceChecksum(alloc, &meta.checksum, response.checksum);
        if (response.checksum != null) {
            meta.checksum_scope = if (response.status == 206 or opts.range != null or opts.part_number != null)
                .response_body
            else
                .object;
        }

        const out_body = response.body;
        response.body = &.{};
        const response_etag_strong = types.isStrongEtag(response.etag);
        const response_status = response.status;
        const response_range = response.content_range;
        response.deinit(alloc);
        return .{
            .body = out_body,
            .metadata = meta,
            .conditional_etag_verified = opts.if_match_etag != null,
            .response_status = response_status,
            .response_etag_strong = response_etag_strong,
            .response_range = response_range,
        };
    }

    fn getObjectAttributes(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectAttributes {
        var meta = try self.statObject(alloc, bucket, key);
        defer meta.deinit(alloc);

        const parts = try alloc.alloc(types.ObjectPart, 1);
        errdefer alloc.free(parts);
        parts[0] = .{
            .part_number = 1,
            .size = meta.content_length,
            .etag = if (meta.etag) |value| try alloc.dupe(u8, value) else null,
        };
        return .{
            .etag = if (meta.etag) |value| try alloc.dupe(u8, value) else null,
            .version_id = if (meta.version_id) |value| try alloc.dupe(u8, value) else null,
            .content_length = meta.content_length,
            .content_type = if (meta.content_type) |value| try alloc.dupe(u8, value) else null,
            .parts = parts,
        };
    }

    fn statObject(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectMetadata {
        return self.statObjectVersion(alloc, bucket, key, null, null);
    }

    fn statObjectWithOptions(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        return self.statObjectVersion(alloc, bucket, key, opts.version_id, opts.cancellation);
    }

    fn statObjectVersion(
        self: *Client,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        version_id: ?[]const u8,
        cancellation: ?types.CancellationToken,
    ) !types.ObjectMetadata {
        const query = try buildObjectQueryAlloc(alloc, version_id, null);
        defer freeQueryPairs(alloc, query);
        var target = try objectTargetAllocWithQuery(alloc, self.cfg, bucket, key, query);
        defer target.deinit(alloc);

        var response = try self.performReadWithChecksumFallbackAlloc(alloc, .HEAD, target, &.{}, null, cancellation);
        defer response.deinit(alloc);
        switch (response.status) {
            200 => {},
            404 => return error.FileNotFound,
            304, 412 => return error.PreconditionFailed,
            else => return unexpectedStatusError(response.status),
        }

        return .{
            .bucket = try alloc.dupe(u8, bucket),
            .key = try alloc.dupe(u8, key),
            .etag = if (response.etag) |value| try alloc.dupe(u8, stripQuotes(value)) else null,
            .version_id = if (response.version_id orelse version_id) |value| try alloc.dupe(u8, value) else null,
            .checksum = if (response.checksum) |value| try value.clone(alloc) else null,
            .content_length = response.content_length orelse 0,
            .content_type = if (response.content_type) |value| try alloc.dupe(u8, value) else null,
            .last_modified_unix_ms = null,
        };
    }

    fn deleteObject(self: *Client, bucket: []const u8, key: []const u8, opts: types.DeleteOptions) !void {
        const query = try buildDeleteQueryAlloc(self.alloc, opts.version_id);
        defer freeQueryPairs(self.alloc, query);
        var target = try objectTargetAllocWithQuery(self.alloc, self.cfg, bucket, key, query);
        defer target.deinit(self.alloc);

        var headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer headers.deinit(self.alloc);
        const owned_if_match = try appendConditionalHeaders(self.alloc, &headers, opts.if_match_etag, false);
        defer if (owned_if_match) |value| self.alloc.free(value);

        var response = try self.performWithResponseLimitAndCancellationAlloc(
            self.alloc,
            .DELETE,
            target,
            headers.items,
            null,
            null,
            null,
            opts.cancellation,
        );
        defer response.deinit(self.alloc);
        switch (response.status) {
            200, 204 => return,
            404 => return error.FileNotFound,
            304, 412 => return error.PreconditionFailed,
            else => return unexpectedStatusError(response.status),
        }
    }

    fn listObjects(self: *Client, alloc: Allocator, bucket: []const u8, opts: types.ListOptions) !types.ListResult {
        const query = try buildListQueryAlloc(alloc, opts);
        defer freeQueryPairs(alloc, query);
        var target = try bucketTargetAllocWithQuery(alloc, self.cfg, bucket, query);
        defer target.deinit(alloc);

        var response = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .GET,
            target,
            &.{},
            null,
            null,
            max_list_response_bytes,
            opts.cancellation,
        );
        defer response.deinit(alloc);
        switch (response.status) {
            200 => return try parseListResponse(alloc, response.body),
            404 => return .{
                .entries = try alloc.alloc(types.ListEntry, 0),
                .common_prefixes = try alloc.alloc([]u8, 0),
            },
            else => return unexpectedStatusError(response.status),
        }
    }

    fn supportsObjectVersions(raw: *anyopaque, a: Allocator, bucket: []const u8, token: ?types.CancellationToken) !bool {
        const self: *Client = @ptrCast(@alignCast(raw));
        // R2's API is explicitly unversioned. Other compatible endpoints must
        // prove support; HTTP failures cannot silently discard historical versions.
        if (std.mem.endsWith(u8, self.cfg.credentials.endpoint, ".r2.cloudflarestorage.com")) return false;
        var page = self.listObjectVersions(a, bucket, .{ .max_keys = 1, .cancellation = token }) catch |err| switch (err) {
            error.ObjectVersionListingUnsupported => return false,
            else => return err,
        };
        defer page.deinit(a);
        return true;
    }

    fn listObjectVersions(self: *Client, alloc: Allocator, bucket: []const u8, opts: types.ListObjectVersionsOptions) !types.ListObjectVersionsResult {
        if (opts.continuation_token != null) return error.InvalidVersionPagination;
        const query = try buildListObjectVersionsQueryAlloc(alloc, opts);
        defer freeQueryPairs(alloc, query);
        var target = try bucketTargetAllocWithQuery(alloc, self.cfg, bucket, query);
        defer target.deinit(alloc);

        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .GET, target, &.{}, null, null, max_list_response_bytes, opts.cancellation);
        defer response.deinit(alloc);
        switch (response.status) {
            200 => return try parseListObjectVersionsResponse(alloc, response.body),
            404 => return .{
                .entries = try alloc.alloc(types.ObjectVersionEntry, 0),
                .is_truncated = false,
            },
            501 => return error.ObjectVersionListingUnsupported,
            400 => {
                if (std.mem.indexOf(u8, response.body, "<Code>NotImplemented</Code>") != null or std.mem.indexOf(u8, response.body, "<Code>UnsupportedOperation</Code>") != null) return error.ObjectVersionListingUnsupported;
                return unexpectedStatusError(response.status);
            },
            else => return unexpectedStatusError(response.status),
        }
    }

    fn performAlloc(
        self: *Client,
        alloc: Allocator,
        method: HttpMethod,
        target: RequestTarget,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
    ) !TransportResponse {
        return try self.performWithResponseLimitAlloc(alloc, method, target, headers, body, content_type, null);
    }

    fn performReadWithChecksumFallbackAlloc(
        self: *Client,
        alloc: Allocator,
        method: HttpMethod,
        target: RequestTarget,
        headers: []const HeaderPair,
        max_response_size: ?usize,
        cancellation: ?types.CancellationToken,
    ) !TransportResponse {
        std.debug.assert(method == .GET or method == .HEAD);
        var checksum_headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer checksum_headers.deinit(alloc);
        try checksum_headers.ensureTotalCapacity(alloc, headers.len + 1);
        checksum_headers.appendAssumeCapacity(.{ "x-amz-checksum-mode", "ENABLED" });
        checksum_headers.appendSliceAssumeCapacity(headers);

        var response = self.performWithResponseLimitAndCancellationAlloc(alloc, method, target, checksum_headers.items, null, null, max_response_size, cancellation) catch |err| switch (err) {
            // The owned transport keeps the status of a long error page, but an
            // injected one may enforce the body limit first. Its checksum
            // permission 403 then looks like an oversized response, so retry
            // these safe reads without checksum mode.
            error.ResponseTooLarge => return try self.performWithResponseLimitAndCancellationAlloc(alloc, method, target, headers, null, null, max_response_size, cancellation),
            else => return err,
        };
        if (!checksumModeFallbackStatus(response.status)) return response;
        response.deinit(alloc);
        return try self.performWithResponseLimitAndCancellationAlloc(alloc, method, target, headers, null, null, max_response_size, cancellation);
    }

    fn performWithResponseLimitAlloc(
        self: *Client,
        alloc: Allocator,
        method: HttpMethod,
        target: RequestTarget,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
    ) !TransportResponse {
        return try self.performWithResponseLimitAndCancellationAlloc(alloc, method, target, headers, body, content_type, max_response_size, null);
    }

    fn performWithResponseLimitAndCancellationAlloc(
        self: *Client,
        alloc: Allocator,
        method: HttpMethod,
        target: RequestTarget,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
        cancellation: ?types.CancellationToken,
    ) !TransportResponse {
        if (cancellation) |token| try token.check();
        var dynamic_credentials = if (self.cfg.credential_provider) |provider| try provider.get(alloc) else null;
        defer if (dynamic_credentials) |*credentials| credentials.deinit(alloc);
        var signing_config = self.cfg;
        if (dynamic_credentials) |credentials| {
            signing_config.credentials.access_key_id = credentials.access_key_id;
            signing_config.credentials.secret_access_key = credentials.secret_access_key;
            signing_config.credentials.session_token = credentials.session_token;
        }
        const timestamp = try currentUnixSeconds();
        const payload_hash = try sha256HexAlloc(alloc, body orelse "");
        defer alloc.free(payload_hash);

        const amz_date = try formatAmzDateAlloc(alloc, timestamp);
        defer alloc.free(amz_date);
        const scope_date = try formatScopeDateAlloc(alloc, timestamp);
        defer alloc.free(scope_date);

        const signed = try signHeadersAlloc(
            alloc,
            signing_config,
            method,
            target.host,
            target.canonical_uri,
            target.query_pairs,
            headers,
            payload_hash,
            amz_date,
            scope_date,
            content_type,
        );
        defer freeHeaderPairs(alloc, signed);

        return try self.request_fn(
            self.request_ctx,
            alloc,
            method,
            target.url,
            signed,
            body,
            content_type,
            max_response_size orelse switch (method) {
                .PUT, .POST, .DELETE => max_mutation_response_bytes,
                .HEAD, .GET => null,
            },
            cancellation,
        );
    }

    fn versionRetention(self: *Client, alloc: Allocator, bucket: []const u8, key: []const u8, version: []const u8, cancellation: ?types.CancellationToken) !?types.VersionRetention {
        const query = [_]QueryPair{ .{ .name = @constCast("retention"), .value = @constCast("") }, .{ .name = @constCast("versionId"), .value = @constCast(version) } };
        var target = try objectTargetAllocWithQuery(alloc, self.cfg, bucket, key, &query);
        defer target.deinit(alloc);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .GET, target, &.{}, null, null, 64 * 1024, cancellation);
        defer response.deinit(alloc);
        if (response.status != 200) return null;
        // Some compatible endpoints omit this response header. Supplying an
        // explicit version remains mandatory; a contradictory header fails.
        if (response.version_id) |actual| if (!std.mem.eql(u8, actual, version)) return null;
        return parseVersionRetention(response.body, response.server_date);
    }
    fn providerTime(self: *Client, alloc: Allocator, bucket: []const u8, cancellation: ?types.CancellationToken) !?u64 {
        var target = try bucketTargetAlloc(alloc, self.cfg, bucket);
        defer target.deinit(alloc);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .HEAD, target, &.{}, null, null, 64 * 1024, cancellation);
        defer response.deinit(alloc);
        if (response.status != 200) return null;
        return @import("retention_time.zig").providerDateUpperBound(response.server_date orelse return null);
    }
    fn erasedVersionRetention(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, version: []const u8, token: ?types.CancellationToken) !?types.VersionRetention {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return self.versionRetention(alloc, bucket, key, version, token);
    }
    fn erasedProviderTime(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, token: ?types.CancellationToken) !?u64 {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return self.providerTime(alloc, bucket, token);
    }

    fn erasedRequestIo(raw: *anyopaque) ?std.Io {
        const self: *Client = @ptrCast(@alignCast(raw));
        return self.operationIo();
    }

    const parallel_vtable: client_mod.Client.VTable = blk: {
        var result = vtable;
        result.supports_concurrent_requests = true;
        result.request_io = erasedRequestIo;
        break :blk result;
    };
    const vtable: client_mod.Client.VTable = .{
        .supports_object_versions = supportsObjectVersions,
        .version_retention = erasedVersionRetention,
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
        .list_object_versions = erasedListObjectVersions,
    };

    fn erasedDeinit(_: Allocator, ptr: *anyopaque) void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        self.deinit();
    }

    fn erasedBucketExists(ptr: *anyopaque, bucket: []const u8, opts: types.BucketOptions) !bool {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.bucketExists(bucket, opts);
    }

    fn erasedMakeBucket(ptr: *anyopaque, bucket: []const u8, opts: types.BucketOptions) !void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        try self.makeBucket(bucket, opts);
    }

    fn erasedPutObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, opts: types.PutOptions) !types.PutResult {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.putObject(alloc, bucket, key, body, opts);
    }

    fn erasedPutSource(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, source: types.UploadSource, opts: types.PutOptions) !types.PutResult {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return self.putSourceWithThreshold(alloc, bucket, key, source, opts, multipart_upload_threshold);
    }

    fn erasedGetObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.GetOptions) !types.GetResult {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.getObject(alloc, bucket, key, opts);
    }

    fn erasedGetObjectAttributes(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectAttributes {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.getObjectAttributes(alloc, bucket, key);
    }

    fn erasedStatObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectMetadata {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.statObject(alloc, bucket, key);
    }

    fn erasedStatObjectWithOptions(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.statObjectWithOptions(alloc, bucket, key, opts);
    }

    fn erasedDeleteObject(ptr: *anyopaque, bucket: []const u8, key: []const u8, opts: types.DeleteOptions) !void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        try self.deleteObject(bucket, key, opts);
    }

    fn erasedListObjects(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: types.ListOptions) !types.ListResult {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.listObjects(alloc, bucket, opts);
    }

    fn erasedListObjectVersions(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: types.ListObjectVersionsOptions) !types.ListObjectVersionsResult {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return try self.listObjectVersions(alloc, bucket, opts);
    }
};

fn parseVersionRetention(xml: []const u8, date: ?[]const u8) ?types.VersionRetention {
    const time = @import("retention_time.zig");
    const observed = time.providerDateUpperBound(date orelse return null) orelse return null;
    // AWS includes the XML namespace on this root; accept only the documented
    // namespace (or the plain root used by compatible endpoints).
    const plain = "<Retention>";
    const namespaced = "<Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";
    const start = if (std.mem.indexOf(u8, xml, namespaced)) |offset| offset + namespaced.len else if (std.mem.indexOf(u8, xml, plain)) |offset| offset + plain.len else return null;
    const end = std.mem.indexOfPos(u8, xml, start, "</Retention>") orelse return null;
    const root = xml[start..end];
    const mode = findBlock(root, "Mode", 0) orelse return null;
    if (findBlock(root, "Mode", mode.end) != null) return null;
    // Governance and legal holds can be revoked; only compliance is durable.
    if (!std.mem.eql(u8, mode.inner, "COMPLIANCE")) return null;
    const expiry = findBlock(root, "RetainUntilDate", 0) orelse return null;
    if (findBlock(root, "RetainUntilDate", expiry.end) != null) return null;
    const until = time.rfc3339(expiry.inner) orelse return null;
    if (until <= observed) return null;
    return .{ .observed_ms = observed, .until_ms = until };
}

const QueryPair = struct {
    name: []u8,
    value: []u8,
};

const RequestTarget = struct {
    url: []u8,
    host: []u8,
    canonical_uri: []u8,
    query_pairs: []QueryPair,

    pub fn deinit(self: *RequestTarget, alloc: Allocator) void {
        alloc.free(self.url);
        alloc.free(self.host);
        alloc.free(self.canonical_uri);
        freeQueryPairs(alloc, self.query_pairs);
        self.* = undefined;
    }
};

pub fn fromEnvAlloc(
    alloc: Allocator,
    endpoint_override: ?[]const u8,
    use_ssl: bool,
    access_key_id_override: ?[]const u8,
    secret_access_key_override: ?[]const u8,
    session_token_override: ?[]const u8,
    region_override: ?[]const u8,
    addressing_style: AddressingStyle,
) !Config {
    return .{
        .credentials = try s3_compat.credentialsFromEnvAlloc(
            alloc,
            endpoint_override,
            use_ssl,
            access_key_id_override,
            secret_access_key_override,
            session_token_override,
            region_override,
        ),
        .addressing_style = addressing_style,
    };
}

pub fn resolveEndpointAlloc(alloc: Allocator, endpoint: []const u8, use_ssl: bool) !EndpointResolution {
    return try s3_compat.resolveEndpointAlloc(alloc, endpoint, use_ssl);
}

pub fn parseUrlAlloc(alloc: Allocator, location: []const u8) !S3Path {
    return try s3_compat.parseCanonicalS3UrlAlloc(alloc, location);
}

pub fn extractBucketFromUrlAlloc(alloc: Allocator, location: []const u8) ![]u8 {
    return try s3_compat.extractBucketFromUrlAlloc(alloc, location);
}

pub fn objectUriAlloc(alloc: Allocator, cfg: Config, bucket: []const u8, key: []const u8) !RequestShape {
    return try s3_compat.objectUriAlloc(alloc, cfg.compat(), bucket, key);
}

pub fn putObjectShapeAlloc(alloc: Allocator, cfg: Config, bucket: []const u8, key: []const u8, opts: types.PutOptions) !RequestShape {
    return try s3_compat.putObjectShapeAlloc(alloc, cfg.compat(), bucket, key, opts);
}

fn bucketTargetAlloc(alloc: Allocator, cfg: Config, bucket: []const u8) !RequestTarget {
    return try bucketTargetAllocWithQuery(alloc, cfg, bucket, &.{});
}

fn bucketTargetAllocWithQuery(alloc: Allocator, cfg: Config, bucket: []const u8, query_pairs: []const QueryPair) !RequestTarget {
    const scheme = if (cfg.credentials.use_ssl) "https" else "http";
    const encoded_bucket = try encodeUriComponentAlloc(alloc, bucket, false);
    defer alloc.free(encoded_bucket);

    const host = switch (cfg.addressing_style) {
        .virtual_hosted => try std.fmt.allocPrint(alloc, "{s}.{s}", .{ bucket, cfg.credentials.endpoint }),
        .path => try alloc.dupe(u8, cfg.credentials.endpoint),
    };
    errdefer alloc.free(host);

    const canonical_uri = switch (cfg.addressing_style) {
        .virtual_hosted => try alloc.dupe(u8, "/"),
        .path => try std.fmt.allocPrint(alloc, "/{s}", .{encoded_bucket}),
    };
    errdefer alloc.free(canonical_uri);

    const owned_query = try cloneQueryPairsAlloc(alloc, query_pairs);
    errdefer freeQueryPairs(alloc, owned_query);
    const canonical_query = try canonicalQueryStringAlloc(alloc, owned_query);
    defer alloc.free(canonical_query);

    const url = if (canonical_query.len == 0)
        switch (cfg.addressing_style) {
            .virtual_hosted => try std.fmt.allocPrint(alloc, "{s}://{s}", .{ scheme, host }),
            .path => try std.fmt.allocPrint(alloc, "{s}://{s}/{s}", .{ scheme, host, encoded_bucket }),
        }
    else switch (cfg.addressing_style) {
        .virtual_hosted => try std.fmt.allocPrint(alloc, "{s}://{s}?{s}", .{ scheme, host, canonical_query }),
        .path => try std.fmt.allocPrint(alloc, "{s}://{s}/{s}?{s}", .{ scheme, host, encoded_bucket, canonical_query }),
    };
    return .{
        .url = url,
        .host = host,
        .canonical_uri = canonical_uri,
        .query_pairs = owned_query,
    };
}

fn objectTargetAlloc(alloc: Allocator, cfg: Config, bucket: []const u8, key: []const u8) !RequestTarget {
    return try objectTargetAllocWithQuery(alloc, cfg, bucket, key, &.{});
}

fn objectTargetAllocWithQuery(alloc: Allocator, cfg: Config, bucket: []const u8, key: []const u8, query_pairs: []const QueryPair) !RequestTarget {
    var shape = try s3_compat.objectUriAlloc(alloc, cfg.compat(), bucket, key);
    defer shape.deinit(alloc);

    const parsed = try std.Uri.parse(shape.uri);
    const canonical_uri = try alloc.dupe(u8, parsed.path.percent_encoded);
    errdefer alloc.free(canonical_uri);
    const owned_query = try cloneQueryPairsAlloc(alloc, query_pairs);
    errdefer freeQueryPairs(alloc, owned_query);
    const canonical_query = try canonicalQueryStringAlloc(alloc, owned_query);
    defer alloc.free(canonical_query);

    const url = if (canonical_query.len == 0)
        try alloc.dupe(u8, shape.uri)
    else
        try std.fmt.allocPrint(alloc, "{s}?{s}", .{ shape.uri, canonical_query });
    errdefer alloc.free(url);
    const host = try alloc.dupe(u8, shape.host);
    return .{
        .url = url,
        .host = host,
        .canonical_uri = canonical_uri,
        .query_pairs = owned_query,
    };
}

fn buildObjectQueryAlloc(alloc: Allocator, version_id: ?[]const u8, part_number: ?u32) ![]QueryPair {
    var query = std.ArrayListUnmanaged(QueryPair).empty;
    errdefer deinitQueryList(alloc, &query);

    if (version_id) |value| try appendQueryPair(alloc, &query, "versionId", value);
    if (part_number) |value| {
        const encoded = try std.fmt.allocPrint(alloc, "{d}", .{value});
        defer alloc.free(encoded);
        try appendQueryPair(alloc, &query, "partNumber", encoded);
    }
    return try query.toOwnedSlice(alloc);
}

fn buildDeleteQueryAlloc(alloc: Allocator, version_id: ?[]const u8) ![]QueryPair {
    var query = std.ArrayListUnmanaged(QueryPair).empty;
    errdefer deinitQueryList(alloc, &query);
    if (version_id) |value| try appendQueryPair(alloc, &query, "versionId", value);
    return try query.toOwnedSlice(alloc);
}

fn buildListQueryAlloc(alloc: Allocator, opts: types.ListOptions) ![]QueryPair {
    var query = std.ArrayListUnmanaged(QueryPair).empty;
    errdefer deinitQueryList(alloc, &query);

    try appendQueryPair(alloc, &query, "list-type", "2");
    if (opts.prefix.len > 0) try appendQueryPair(alloc, &query, "prefix", opts.prefix);
    if (!opts.recursive and opts.delimiter.len > 0) try appendQueryPair(alloc, &query, "delimiter", opts.delimiter);
    if (opts.start_after) |value| try appendQueryPair(alloc, &query, "start-after", value);
    if (opts.continuation_token) |value| try appendQueryPair(alloc, &query, "continuation-token", value);
    if (opts.max_keys != 1000) {
        const value = try std.fmt.allocPrint(alloc, "{d}", .{opts.max_keys});
        defer alloc.free(value);
        try appendQueryPair(alloc, &query, "max-keys", value);
    }
    return try query.toOwnedSlice(alloc);
}

fn buildListObjectVersionsQueryAlloc(alloc: Allocator, opts: types.ListObjectVersionsOptions) ![]QueryPair {
    var query = std.ArrayListUnmanaged(QueryPair).empty;
    errdefer deinitQueryList(alloc, &query);

    try appendQueryPair(alloc, &query, "versions", "");
    if (opts.prefix.len > 0) try appendQueryPair(alloc, &query, "prefix", opts.prefix);
    if (opts.key_marker) |value| try appendQueryPair(alloc, &query, "key-marker", value);
    if (opts.version_id_marker) |value| try appendQueryPair(alloc, &query, "version-id-marker", value);
    if (opts.max_keys != 1000) {
        const value = try std.fmt.allocPrint(alloc, "{d}", .{opts.max_keys});
        defer alloc.free(value);
        try appendQueryPair(alloc, &query, "max-keys", value);
    }
    return try query.toOwnedSlice(alloc);
}

fn appendQueryPair(alloc: Allocator, list: *std.ArrayListUnmanaged(QueryPair), name: []const u8, value: []const u8) !void {
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    const owned_value = try alloc.dupe(u8, value);
    errdefer alloc.free(owned_value);
    try list.append(alloc, .{ .name = owned_name, .value = owned_value });
}

fn cloneQueryPairsAlloc(alloc: Allocator, pairs: []const QueryPair) ![]QueryPair {
    const out = try alloc.alloc(QueryPair, pairs.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |pair| {
            alloc.free(pair.name);
            alloc.free(pair.value);
        }
        alloc.free(out);
    }
    for (pairs, 0..) |pair, idx| {
        const name = try alloc.dupe(u8, pair.name);
        errdefer alloc.free(name);
        const value = try alloc.dupe(u8, pair.value);
        out[idx] = .{ .name = name, .value = value };
        initialized += 1;
    }
    return out;
}

fn deinitQueryList(alloc: Allocator, list: *std.ArrayListUnmanaged(QueryPair)) void {
    for (list.items) |pair| {
        alloc.free(pair.name);
        alloc.free(pair.value);
    }
    list.deinit(alloc);
}

fn freeQueryPairs(alloc: Allocator, pairs: []const QueryPair) void {
    for (pairs) |pair| {
        alloc.free(pair.name);
        alloc.free(pair.value);
    }
    alloc.free(pairs);
}

fn signHeadersAlloc(
    alloc: Allocator,
    cfg: Config,
    method: HttpMethod,
    host: []const u8,
    canonical_uri: []const u8,
    query_pairs: []const QueryPair,
    extra_headers: []const HeaderPair,
    payload_hash: []const u8,
    amz_date: []const u8,
    scope_date: []const u8,
    content_type: ?[]const u8,
) ![]HeaderPair {
    var headers = std.ArrayListUnmanaged(HeaderPair).empty;
    errdefer deinitHeaderList(alloc, &headers);

    try appendHeaderCopy(alloc, &headers, "Host", host);
    try appendHeaderCopy(alloc, &headers, "x-amz-date", amz_date);
    try appendHeaderCopy(alloc, &headers, "x-amz-content-sha256", payload_hash);
    if (cfg.credentials.session_token) |token| {
        try appendHeaderCopy(alloc, &headers, "x-amz-security-token", token);
    }
    if (content_type) |value| {
        try appendHeaderCopy(alloc, &headers, "Content-Type", value);
    }
    for (extra_headers) |pair| {
        try appendHeaderCopy(alloc, &headers, pair[0], pair[1]);
    }

    {
        const signature = try authorizationValueAlloc(
            alloc,
            cfg,
            method,
            canonical_uri,
            query_pairs,
            headers.items,
            payload_hash,
            amz_date,
            scope_date,
        );
        errdefer alloc.free(signature);
        const authorization_name = try alloc.dupe(u8, "Authorization");
        errdefer alloc.free(authorization_name);
        try headers.append(alloc, .{ authorization_name, signature });
    }
    return try headers.toOwnedSlice(alloc);
}

fn appendHeaderPair(
    alloc: Allocator,
    headers: *std.ArrayListUnmanaged(HeaderPair),
    name: []const u8,
    value: []const u8,
) !void {
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    const owned_value = try alloc.dupe(u8, value);
    errdefer alloc.free(owned_value);
    try headers.append(alloc, .{ owned_name, owned_value });
}

fn deinitHeaderPairList(alloc: Allocator, headers: *std.ArrayListUnmanaged(HeaderPair)) void {
    for (headers.items) |pair| {
        alloc.free(pair[0]);
        alloc.free(pair[1]);
    }
    headers.deinit(alloc);
}

fn authorizationValueAlloc(
    alloc: Allocator,
    cfg: Config,
    method: HttpMethod,
    canonical_uri: []const u8,
    query_pairs: []const QueryPair,
    headers: []const HeaderPair,
    payload_hash: []const u8,
    amz_date: []const u8,
    scope_date: []const u8,
) ![]u8 {
    var canonical_headers = try canonicalHeadersAlloc(alloc, headers);
    defer canonical_headers.deinit(alloc);

    const canonical_query = try canonicalQueryStringAlloc(alloc, query_pairs);
    defer alloc.free(canonical_query);

    const canonical_request = try std.fmt.allocPrint(
        alloc,
        "{s}\n{s}\n{s}\n{s}\n{s}\n{s}",
        .{
            method.asBytes(),
            canonical_uri,
            canonical_query,
            canonical_headers.header_block,
            canonical_headers.signed_headers,
            payload_hash,
        },
    );
    defer alloc.free(canonical_request);

    const canonical_request_hash = try sha256HexAlloc(alloc, canonical_request);
    defer alloc.free(canonical_request_hash);

    const scope = try std.fmt.allocPrint(alloc, "{s}/{s}/s3/aws4_request", .{ scope_date, cfg.credentials.region });
    defer alloc.free(scope);
    const string_to_sign = try std.fmt.allocPrint(
        alloc,
        "AWS4-HMAC-SHA256\n{s}\n{s}\n{s}",
        .{ amz_date, scope, canonical_request_hash },
    );
    defer alloc.free(string_to_sign);

    const signing_key = try signingKeyAlloc(alloc, cfg.credentials.secret_access_key, scope_date, cfg.credentials.region);
    defer alloc.free(signing_key);
    const signature = try hmacSha256HexAlloc(alloc, signing_key, string_to_sign);
    defer alloc.free(signature);

    return try std.fmt.allocPrint(
        alloc,
        "AWS4-HMAC-SHA256 Credential={s}/{s}, SignedHeaders={s}, Signature={s}",
        .{
            cfg.credentials.access_key_id,
            scope,
            canonical_headers.signed_headers,
            signature,
        },
    );
}

const CanonicalHeaders = struct {
    entries: []CanonicalHeader,
    header_block: []u8,
    signed_headers: []u8,

    pub fn deinit(self: *CanonicalHeaders, alloc: Allocator) void {
        for (self.entries) |*entry| entry.deinit(alloc);
        alloc.free(self.entries);
        alloc.free(self.header_block);
        alloc.free(self.signed_headers);
        self.* = undefined;
    }
};

const CanonicalHeader = struct {
    name: []u8,
    value: []u8,

    pub fn deinit(self: *CanonicalHeader, alloc: Allocator) void {
        alloc.free(self.name);
        alloc.free(self.value);
        self.* = undefined;
    }
};

fn canonicalHeadersAlloc(alloc: Allocator, headers: []const HeaderPair) !CanonicalHeaders {
    const entries = try alloc.alloc(CanonicalHeader, headers.len);
    var initialized: usize = 0;
    errdefer {
        for (entries[0..initialized]) |entry| {
            alloc.free(entry.name);
            alloc.free(entry.value);
        }
        alloc.free(entries);
    }

    for (headers, 0..) |pair, idx| {
        const name = try asciiLowerAlloc(alloc, std.mem.trim(u8, pair[0], " "));
        errdefer alloc.free(name);
        const value = try alloc.dupe(u8, std.mem.trim(u8, pair[1], " "));
        entries[idx] = .{ .name = name, .value = value };
        initialized += 1;
    }
    std.mem.sort(CanonicalHeader, entries, {}, lessCanonicalHeader);

    var block = std.ArrayListUnmanaged(u8).empty;
    errdefer block.deinit(alloc);
    var signed = std.ArrayListUnmanaged(u8).empty;
    errdefer signed.deinit(alloc);

    for (entries, 0..) |entry, idx| {
        try block.appendSlice(alloc, entry.name);
        try block.append(alloc, ':');
        try block.appendSlice(alloc, entry.value);
        try block.append(alloc, '\n');

        if (idx > 0) try signed.append(alloc, ';');
        try signed.appendSlice(alloc, entry.name);
    }

    const header_block = try block.toOwnedSlice(alloc);
    errdefer alloc.free(header_block);
    const signed_headers = try signed.toOwnedSlice(alloc);
    return .{
        .entries = entries,
        .header_block = header_block,
        .signed_headers = signed_headers,
    };
}

fn canonicalQueryStringAlloc(alloc: Allocator, pairs: []const QueryPair) ![]u8 {
    const encoded = try alloc.alloc(QueryPair, pairs.len);
    var initialized: usize = 0;
    errdefer {
        for (encoded[0..initialized]) |pair| {
            alloc.free(pair.name);
            alloc.free(pair.value);
        }
        alloc.free(encoded);
    }
    for (pairs, 0..) |pair, idx| {
        const name = try encodeUriComponentAlloc(alloc, pair.name, true);
        errdefer alloc.free(name);
        const value = try encodeUriComponentAlloc(alloc, pair.value, true);
        encoded[idx] = .{ .name = name, .value = value };
        initialized += 1;
    }
    std.mem.sort(QueryPair, encoded, {}, lessQueryPair);
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    for (encoded, 0..) |pair, idx| {
        if (idx > 0) try out.append(alloc, '&');
        try out.appendSlice(alloc, pair.name);
        try out.append(alloc, '=');
        try out.appendSlice(alloc, pair.value);
    }
    const result = try out.toOwnedSlice(alloc);
    for (encoded) |pair| {
        alloc.free(pair.name);
        alloc.free(pair.value);
    }
    alloc.free(encoded);
    return result;
}

fn signingKeyAlloc(alloc: Allocator, secret: []const u8, scope_date: []const u8, region: []const u8) ![]u8 {
    const k_secret = try std.fmt.allocPrint(alloc, "AWS4{s}", .{secret});
    defer alloc.free(k_secret);

    const k_date = try hmacSha256Alloc(alloc, k_secret, scope_date);
    defer alloc.free(k_date);
    const k_region = try hmacSha256Alloc(alloc, k_date, region);
    defer alloc.free(k_region);
    const k_service = try hmacSha256Alloc(alloc, k_region, "s3");
    defer alloc.free(k_service);
    return try hmacSha256Alloc(alloc, k_service, "aws4_request");
}

fn hmacSha256Alloc(alloc: Allocator, key: []const u8, data: []const u8) ![]u8 {
    var mac: [std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(mac[0..], data, key);
    return try alloc.dupe(u8, mac[0..]);
}

fn hmacSha256HexAlloc(alloc: Allocator, key: []const u8, data: []const u8) ![]u8 {
    var mac: [std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(mac[0..], data, key);
    return try bytesToHexAlloc(alloc, mac[0..]);
}

fn sha256HexAlloc(alloc: Allocator, body: []const u8) ![]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(body, &digest, .{});
    return try bytesToHexAlloc(alloc, digest[0..]);
}

fn bytesToHexAlloc(alloc: Allocator, bytes: []const u8) ![]u8 {
    const out = try alloc.alloc(u8, bytes.len * 2);
    for (bytes, 0..) |byte, idx| {
        out[idx * 2] = std.fmt.digitToChar(byte >> 4, .lower);
        out[idx * 2 + 1] = std.fmt.digitToChar(byte & 0x0f, .lower);
    }
    return out;
}

fn stripQuotes(value: []const u8) []const u8 {
    return std.mem.trim(u8, value, "\"");
}

fn lessCanonicalHeader(_: void, lhs: CanonicalHeader, rhs: CanonicalHeader) bool {
    return std.mem.order(u8, lhs.name, rhs.name) == .lt;
}

fn lessQueryPair(_: void, lhs: QueryPair, rhs: QueryPair) bool {
    const by_name = std.mem.order(u8, lhs.name, rhs.name);
    if (by_name != .eq) return by_name == .lt;
    return std.mem.order(u8, lhs.value, rhs.value) == .lt;
}

fn appendConditionalHeaders(
    alloc: Allocator,
    headers: *std.ArrayListUnmanaged(HeaderPair),
    if_match_etag: ?[]const u8,
    if_none_match: bool,
) !?[]u8 {
    var owned_if_match: ?[]u8 = null;
    errdefer if (owned_if_match) |value| alloc.free(value);
    if (if_match_etag) |value| {
        owned_if_match = try ifMatchHeaderValueAlloc(alloc, value);
        try headers.append(alloc, .{ "If-Match", owned_if_match.? });
    }
    if (if_none_match) {
        try headers.append(alloc, .{ "If-None-Match", "*" });
    }
    return owned_if_match;
}

fn ifMatchHeaderValueAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    const already_quoted = value.len >= 2 and value[0] == '"' and value[value.len - 1] == '"';
    const weakly_quoted = value.len >= 4 and std.mem.startsWith(u8, value, "W/\"") and value[value.len - 1] == '"';
    if (std.mem.eql(u8, value, "*") or already_quoted or weakly_quoted) return try alloc.dupe(u8, value);
    return try std.fmt.allocPrint(alloc, "\"{s}\"", .{value});
}

test "s3 If-Match headers preserve HTTP entity-tag syntax" {
    const alloc = std.testing.allocator;
    const cases = [_]struct {
        input: []const u8,
        expected: []const u8,
    }{
        .{ .input = "etag", .expected = "\"etag\"" },
        .{ .input = "\"etag\"", .expected = "\"etag\"" },
        .{ .input = "W/\"etag\"", .expected = "W/\"etag\"" },
        .{ .input = "*", .expected = "*" },
    };

    for (cases) |case| {
        var headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer headers.deinit(alloc);
        const owned_if_match = (try appendConditionalHeaders(alloc, &headers, case.input, false)).?;
        defer alloc.free(owned_if_match);
        try std.testing.expectEqual(@as(usize, 1), headers.items.len);
        try std.testing.expectEqualStrings(case.expected, headers.items[0][1]);
    }
}

fn byteRangeHeaderAlloc(alloc: Allocator, range: types.ByteRange) ![]u8 {
    if (range.length) |len| {
        if (len == 0) return error.InvalidRange;
        return try std.fmt.allocPrint(alloc, "bytes={d}-{d}", .{ range.offset, range.offset + len - 1 });
    }
    return try std.fmt.allocPrint(alloc, "bytes={d}-", .{range.offset});
}

fn currentUnixSeconds() !u64 {
    return currentUnixSecondsWithIo(std.Io.Threaded.global_single_threaded.io());
}

fn currentUnixSecondsWithIo(io: std.Io) !u64 {
    return unixSecondsFromTimestamp(std.Io.Timestamp.now(io, .real));
}

fn unixSecondsFromTimestamp(timestamp: std.Io.Timestamp) !u64 {
    const nanoseconds = timestamp.toNanoseconds();
    if (nanoseconds < 0) return error.InvalidSystemTime;
    return @intCast(@divTrunc(nanoseconds, std.time.ns_per_s));
}

fn formatAmzDateAlloc(alloc: Allocator, unix_seconds: u64) ![]u8 {
    const epoch_seconds = std.time.epoch.EpochSeconds{ .secs = unix_seconds };
    const year_day = epoch_seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = epoch_seconds.getDaySeconds();
    return try std.fmt.allocPrint(
        alloc,
        "{d:0>4}{d:0>2}{d:0>2}T{d:0>2}{d:0>2}{d:0>2}Z",
        .{
            year_day.year,
            @backingInt(month_day.month),
            month_day.day_index + 1,
            day_seconds.getHoursIntoDay(),
            day_seconds.getMinutesIntoHour(),
            day_seconds.getSecondsIntoMinute(),
        },
    );
}

fn formatScopeDateAlloc(alloc: Allocator, unix_seconds: u64) ![]u8 {
    const epoch_seconds = std.time.epoch.EpochSeconds{ .secs = unix_seconds };
    const year_day = epoch_seconds.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    return try std.fmt.allocPrint(
        alloc,
        "{d:0>4}{d:0>2}{d:0>2}",
        .{
            year_day.year,
            @backingInt(month_day.month),
            month_day.day_index + 1,
        },
    );
}

fn asciiLowerAlloc(alloc: Allocator, input: []const u8) ![]u8 {
    const out = try alloc.dupe(u8, input);
    _ = std.ascii.lowerString(out, out);
    return out;
}

test "s3 signing timestamp uses Unix wall clock" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();

    const before: u64 = @intCast(std.Io.Timestamp.now(io_impl.io(), .real).toSeconds());
    const actual = try currentUnixSeconds();
    const after: u64 = @intCast(std.Io.Timestamp.now(io_impl.io(), .real).toSeconds());

    try std.testing.expect(actual >= before);
    try std.testing.expect(actual <= after);
}

test "s3 signing dates use calendar month numbers" {
    const alloc = std.testing.allocator;
    const amz_date = try formatAmzDateAlloc(alloc, 0);
    defer alloc.free(amz_date);
    const scope_date = try formatScopeDateAlloc(alloc, 0);
    defer alloc.free(scope_date);

    try std.testing.expectEqualStrings("19700101T000000Z", amz_date);
    try std.testing.expectEqualStrings("19700101", scope_date);
}

fn encodeUriComponentAlloc(alloc: Allocator, input: []const u8, encode_slash: bool) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    for (input) |byte| {
        if (!encode_slash and byte == '/') {
            try out.append(alloc, '/');
            continue;
        }
        if (isUnreserved(byte)) {
            try out.append(alloc, byte);
            continue;
        }
        const encoded = try std.fmt.allocPrint(alloc, "%{X:0>2}", .{byte});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    return try out.toOwnedSlice(alloc);
}

fn isUnreserved(byte: u8) bool {
    return switch (byte) {
        'A'...'Z', 'a'...'z', '0'...'9', '-', '.', '_', '~' => true,
        else => false,
    };
}

fn freeHeaderPairs(alloc: Allocator, headers: []const HeaderPair) void {
    for (headers) |pair| {
        alloc.free(pair[0]);
        alloc.free(pair[1]);
    }
    alloc.free(headers);
}

fn deinitHeaderList(alloc: Allocator, headers: *std.ArrayListUnmanaged(HeaderPair)) void {
    for (headers.items) |pair| {
        alloc.free(pair[0]);
        alloc.free(pair[1]);
    }
    headers.deinit(alloc);
}

fn appendHeaderCopy(alloc: Allocator, headers: *std.ArrayListUnmanaged(HeaderPair), name: []const u8, value: []const u8) !void {
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    const owned_value = try alloc.dupe(u8, value);
    errdefer alloc.free(owned_value);
    try headers.append(alloc, .{ owned_name, owned_value });
}

fn unexpectedStatusError(status: u16) anyerror {
    return switch (status) {
        400 => error.InvalidRequest,
        401, 403 => error.AccessDenied,
        404 => error.FileNotFound,
        409 => error.Conflict,
        412 => error.PreconditionFailed,
        507 => error.InsufficientStorage,
        else => error.UnexpectedHttpStatus,
    };
}

// A 200 status alone does not prove this is a listing. In particular,
// treating an encoded or truncated body as the last page hides backups.
fn listBucketBody(response: []const u8) ![]const u8 {
    var xml = std.mem.trim(u8, response, &std.ascii.whitespace);
    if (std.mem.startsWith(u8, xml, "\xef\xbb\xbf")) xml = std.mem.trimStart(u8, xml[3..], &std.ascii.whitespace);
    if (xml.len > 5 and std.mem.startsWith(u8, xml, "<?xml") and std.ascii.isWhitespace(xml[5])) {
        const end = std.mem.indexOf(u8, xml, "?>") orelse return error.InvalidListResponse;
        xml = std.mem.trimStart(u8, xml[end + 2 ..], &std.ascii.whitespace);
    }
    const root = "<ListBucketResult";
    const close = "</ListBucketResult>";
    if (!std.mem.startsWith(u8, xml, root) or !std.mem.endsWith(u8, xml, close))
        return error.InvalidListResponse;
    const element = xml[root.len .. xml.len - close.len];
    if (element.len == 0 or (element[0] != '>' and !std.ascii.isWhitespace(element[0])))
        return error.InvalidListResponse;
    const start = std.mem.indexOfScalar(u8, element, '>') orelse return error.InvalidListResponse;
    return element[start + 1 ..];
}

fn parseListResponse(alloc: Allocator, response: []const u8) !types.ListResult {
    const xml = try listBucketBody(response);
    var entries = std.ArrayListUnmanaged(types.ListEntry).empty;
    errdefer {
        for (entries.items) |*entry| entry.deinit(alloc);
        entries.deinit(alloc);
    }

    var prefixes = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (prefixes.items) |prefix| alloc.free(prefix);
        prefixes.deinit(alloc);
    }

    var search_from: usize = 0;
    while (findBlock(xml, "Contents", search_from)) |block| {
        search_from = block.end;
        const size_raw = try requiredTagAlloc(alloc, block.inner, "Size");
        defer alloc.free(size_raw);
        const size = try std.fmt.parseInt(u64, size_raw, 10);
        const key = try decodeXmlAlloc(alloc, block.inner, "Key");
        const etag_raw = optionalDecodedXmlAlloc(alloc, block.inner, "ETag") catch |err| {
            alloc.free(key);
            return err;
        };
        defer if (etag_raw) |value| alloc.free(value);
        const etag = if (etag_raw) |value| alloc.dupe(u8, stripQuotes(value)) catch |err| {
            alloc.free(key);
            return err;
        } else null;
        var entry = types.ListEntry{
            .key = key,
            .etag = etag,
            .size = size,
            .last_modified_unix_ms = null,
        };
        entries.append(alloc, entry) catch |err| {
            entry.deinit(alloc);
            return err;
        };
    }

    search_from = 0;
    while (findBlock(xml, "CommonPrefixes", search_from)) |block| {
        search_from = block.end;
        const prefix = try decodeXmlAlloc(alloc, block.inner, "Prefix");
        prefixes.append(alloc, prefix) catch |err| {
            alloc.free(prefix);
            return err;
        };
    }

    const owned_entries = try entries.toOwnedSlice(alloc);
    errdefer {
        for (owned_entries) |*entry| entry.deinit(alloc);
        alloc.free(owned_entries);
    }
    const owned_prefixes = try prefixes.toOwnedSlice(alloc);
    errdefer {
        for (owned_prefixes) |prefix| alloc.free(prefix);
        alloc.free(owned_prefixes);
    }
    const next_token = if (findBlock(xml, "NextContinuationToken", 0) != null)
        try decodeXmlAlloc(alloc, xml, "NextContinuationToken")
    else
        null;
    errdefer if (next_token) |token| alloc.free(token);
    if (next_token) |token| if (token.len == 0) return error.InvalidListResponse;
    if (findBlock(xml, "IsTruncated", 0)) |flag| {
        const expected = if (next_token == null) "false" else "true";
        if (!std.mem.eql(u8, flag.inner, expected)) return error.InvalidListResponse;
    }
    return .{
        .entries = owned_entries,
        .common_prefixes = owned_prefixes,
        .next_continuation_token = next_token,
    };
}

fn parseListObjectVersionsResponse(alloc: Allocator, xml: []const u8) !types.ListObjectVersionsResult {
    if (std.mem.indexOf(u8, xml, "<ListVersionsResult") == null or std.mem.indexOf(u8, xml, "</ListVersionsResult>") == null) return error.InvalidListVersionsResponse;
    var entries = std.ArrayListUnmanaged(types.ObjectVersionEntry).empty;
    errdefer {
        for (entries.items) |*entry| entry.deinit(alloc);
        entries.deinit(alloc);
    }

    try appendObjectVersionBlocks(alloc, &entries, xml, "Version", false);
    try appendObjectVersionBlocks(alloc, &entries, xml, "DeleteMarker", true);

    const truncated_raw = try requiredTagAlloc(alloc, xml, "IsTruncated");
    defer alloc.free(truncated_raw);
    const is_truncated = if (std.mem.eql(u8, truncated_raw, "true"))
        true
    else if (std.mem.eql(u8, truncated_raw, "false"))
        false
    else
        return error.InvalidListVersionsResponse;

    const next_key_marker = try optionalDecodedXmlAlloc(alloc, xml, "NextKeyMarker");
    errdefer if (next_key_marker) |value| alloc.free(value);
    const next_version_id_marker = try optionalDecodedXmlAlloc(alloc, xml, "NextVersionIdMarker");
    errdefer if (next_version_id_marker) |value| alloc.free(value);
    if (is_truncated and next_key_marker == null)
        return error.InvalidListVersionsResponse;
    if (!is_truncated and (next_key_marker != null or next_version_id_marker != null))
        return error.InvalidListVersionsResponse;

    return .{
        .entries = try entries.toOwnedSlice(alloc),
        .is_truncated = is_truncated,
        .next_key_marker = next_key_marker,
        .next_version_id_marker = next_version_id_marker,
    };
}

fn appendObjectVersionBlocks(
    alloc: Allocator,
    entries: *std.ArrayListUnmanaged(types.ObjectVersionEntry),
    xml: []const u8,
    tag: []const u8,
    is_delete_marker: bool,
) !void {
    var search_from: usize = 0;
    while (findBlock(xml, tag, search_from)) |block| {
        search_from = block.end;
        const key = try decodeXmlAlloc(alloc, block.inner, "Key");
        errdefer alloc.free(key);
        const version_id = try decodeXmlAlloc(alloc, block.inner, "VersionId");
        errdefer alloc.free(version_id);
        try entries.append(alloc, .{
            .key = key,
            .version_id = version_id,
            .is_delete_marker = is_delete_marker,
        });
    }
}

const XmlBlock = struct {
    inner: []const u8,
    end: usize,
};

fn findBlock(xml: []const u8, tag: []const u8, start: usize) ?XmlBlock {
    var open_buf: [64]u8 = undefined;
    var close_buf: [64]u8 = undefined;
    const open_tag = std.fmt.bufPrint(&open_buf, "<{s}>", .{tag}) catch return null;
    const close_tag = std.fmt.bufPrint(&close_buf, "</{s}>", .{tag}) catch return null;
    const open_index = std.mem.indexOfPos(u8, xml, start, open_tag) orelse return null;
    const inner_start = open_index + open_tag.len;
    const close_index = std.mem.indexOfPos(u8, xml, inner_start, close_tag) orelse return null;
    return .{
        .inner = xml[inner_start..close_index],
        .end = close_index + close_tag.len,
    };
}

fn requiredTagAlloc(alloc: Allocator, xml: []const u8, tag: []const u8) ![]u8 {
    const value = try optionalTagAlloc(alloc, xml, tag);
    return value orelse error.MissingXmlTag;
}

fn optionalTagAlloc(alloc: Allocator, xml: []const u8, tag: []const u8) !?[]u8 {
    const block = findBlock(xml, tag, 0) orelse return null;
    return try alloc.dupe(u8, block.inner);
}

fn optionalDecodedXmlAlloc(alloc: Allocator, xml: []const u8, tag: []const u8) !?[]u8 {
    if (findBlock(xml, tag, 0) == null) return null;
    const value = try decodeXmlAlloc(alloc, xml, tag);
    if (value.len != 0) return value;
    alloc.free(value);
    return null;
}

fn completeMultipartXmlAlloc(alloc: Allocator, etags: []const []u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "<CompleteMultipartUpload>");
    for (etags, 1..) |etag, part_number| {
        try out.appendSlice(alloc, "<Part><PartNumber>");
        var number_buf: [16]u8 = undefined;
        const number = try std.fmt.bufPrint(&number_buf, "{d}", .{part_number});
        try out.appendSlice(alloc, number);
        try out.appendSlice(alloc, "</PartNumber><ETag>");
        try appendXmlEscaped(alloc, &out, etag);
        try out.appendSlice(alloc, "</ETag></Part>");
    }
    try out.appendSlice(alloc, "</CompleteMultipartUpload>");
    return try out.toOwnedSlice(alloc);
}

fn appendXmlEscaped(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    for (value) |byte| switch (byte) {
        '&' => try out.appendSlice(alloc, "&amp;"),
        '<' => try out.appendSlice(alloc, "&lt;"),
        '>' => try out.appendSlice(alloc, "&gt;"),
        '"' => try out.appendSlice(alloc, "&quot;"),
        '\'' => try out.appendSlice(alloc, "&apos;"),
        else => try out.append(alloc, byte),
    };
}

fn openFilePath(io: std.Io, path: []const u8) !std.Io.File {
    return if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
}

fn decodeXmlAlloc(alloc: Allocator, xml: []const u8, tag: []const u8) ![]u8 {
    const raw = try requiredTagAlloc(alloc, xml, tag);
    defer alloc.free(raw);

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);

    var idx: usize = 0;
    while (idx < raw.len) {
        if (raw[idx] != '&') {
            try out.append(alloc, raw[idx]);
            idx += 1;
            continue;
        }
        if (std.mem.startsWith(u8, raw[idx..], "&amp;")) {
            try out.append(alloc, '&');
            idx += 5;
        } else if (std.mem.startsWith(u8, raw[idx..], "&lt;")) {
            try out.append(alloc, '<');
            idx += 4;
        } else if (std.mem.startsWith(u8, raw[idx..], "&gt;")) {
            try out.append(alloc, '>');
            idx += 4;
        } else if (std.mem.startsWith(u8, raw[idx..], "&quot;")) {
            try out.append(alloc, '"');
            idx += 6;
        } else if (std.mem.startsWith(u8, raw[idx..], "&#34;")) {
            try out.append(alloc, '"');
            idx += 5;
        } else if (std.mem.startsWith(u8, raw[idx..], "&apos;")) {
            try out.append(alloc, '\'');
            idx += 6;
        } else {
            try out.append(alloc, raw[idx]);
            idx += 1;
        }
    }
    return try out.toOwnedSlice(alloc);
}

test "s3 config builds object request shape" {
    const alloc = std.testing.allocator;
    var cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "127.0.0.1:9000"),
            .use_ssl = false,
            .access_key_id = try alloc.dupe(u8, "key"),
            .secret_access_key = try alloc.dupe(u8, "secret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    defer cfg.deinit(alloc);

    var shape = try objectUriAlloc(alloc, cfg, "bucket", "a/b.txt");
    defer shape.deinit(alloc);
    try std.testing.expectEqualStrings("http://127.0.0.1:9000/bucket/a/b.txt", shape.uri);
}

test "s3 authorization uses sigv4 format" {
    const alloc = std.testing.allocator;
    var cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "127.0.0.1:9000"),
            .use_ssl = false,
            .access_key_id = try alloc.dupe(u8, "minioadmin"),
            .secret_access_key = try alloc.dupe(u8, "miniosecret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    defer cfg.deinit(alloc);

    const query = [_]QueryPair{};
    const headers = [_]HeaderPair{
        .{ "Content-Type", "text/plain" },
    };
    const auth = try authorizationValueAlloc(
        alloc,
        cfg,
        .PUT,
        "/bucket/a.txt",
        &query,
        &headers,
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
        "20260327T120000Z",
        "20260327",
    );
    defer alloc.free(auth);

    try std.testing.expect(std.mem.startsWith(u8, auth, "AWS4-HMAC-SHA256 Credential=minioadmin/20260327/us-east-1/s3/aws4_request"));
    try std.testing.expect(std.mem.indexOf(u8, auth, "SignedHeaders=content-type") != null);
    try std.testing.expect(std.mem.indexOf(u8, auth, "Signature=") != null);
}

test "s3 signing timestamp is Unix wall-clock time" {
    const fixed_seconds: i96 = 1_700_000_000;
    const fixed = std.Io.Timestamp.fromNanoseconds(fixed_seconds * std.time.ns_per_s);
    try std.testing.expectEqual(@as(u64, @intCast(fixed_seconds)), try unixSecondsFromTimestamp(fixed));
    try std.testing.expectError(
        error.InvalidSystemTime,
        unixSecondsFromTimestamp(std.Io.Timestamp.fromNanoseconds(-1)),
    );

    // This bound catches accidental use of an uptime/monotonic clock while
    // leaving decades of headroom for reproducible builds and long-lived CI.
    const now = try currentUnixSecondsWithIo(std.testing.io);
    try std.testing.expect(now >= 1_577_836_800); // 2020-01-01 UTC
    try std.testing.expect(now < 4_102_444_800); // 2100-01-01 UTC
}

test "s3 GET signing ownership survives every allocation failure" {
    try std.testing.checkAllAllocationFailures(
        std.testing.allocator,
        struct {
            fn run(alloc: Allocator) !void {
                const cfg = Config{
                    .credentials = .{
                        .endpoint = @constCast("s3.example.test"),
                        .access_key_id = @constCast("access"),
                        .secret_access_key = @constCast("secret"),
                        .region = @constCast("us-east-1"),
                    },
                    .addressing_style = .path,
                };
                const query = try buildObjectQueryAlloc(alloc, "version-1", 7);
                defer freeQueryPairs(alloc, query);
                const cloned_query = try cloneQueryPairsAlloc(alloc, query);
                defer freeQueryPairs(alloc, cloned_query);
                const extra_headers = [_]HeaderPair{.{ "Range", "bytes=0-3" }};
                const signed = try signHeadersAlloc(
                    alloc,
                    cfg,
                    .GET,
                    "s3.example.test",
                    "/bucket/key",
                    cloned_query,
                    &extra_headers,
                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                    "20260327T120000Z",
                    "20260327",
                    null,
                );
                defer freeHeaderPairs(alloc, signed);
                try std.testing.expect(signed.len >= 5);
            }
        }.run,
        .{},
    );
}

test "s3 list parser rejects unreadable and incomplete successful replies" {
    const alloc = std.testing.allocator;
    // A proxy that strips Content-Encoding can leave a gzip body behind.
    // Returning an empty list would hide backups during cold recovery.
    for ([_][]const u8{
        "",
        "\x1f\x8b\x08\x00\x00\x00\x00\x00",
        "<Error><Code>InternalError</Code></Error>",
        "<ListBucketResult><IsTruncated>false</IsTruncated>",
        "<ListBucketResults></ListBucketResult>",
        "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
        "<ListBucketResult><IsTruncated>false</IsTruncated><NextContinuationToken>x</NextContinuationToken></ListBucketResult>",
        "<ListBucketResult><IsTruncated>invalid</IsTruncated></ListBucketResult>",
        "<ListBucketResult><NextContinuationToken></NextContinuationToken></ListBucketResult>",
    }) |body| try std.testing.expectError(error.InvalidListResponse, parseListResponse(alloc, body));

    var empty = try parseListResponse(alloc,
        \\<?xml version="1.0" encoding="UTF-8"?>
        \\<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        \\  <IsTruncated>false</IsTruncated>
        \\</ListBucketResult>
        \\
    );
    defer empty.deinit(alloc);
    try std.testing.expectEqual(0, empty.entries.len);
    try std.testing.expectEqual(0, empty.common_prefixes.len);
    try std.testing.expect(empty.next_continuation_token == null);

    var page = try parseListResponse(alloc,
        \\<ListBucketResult>
        \\  <IsTruncated>true</IsTruncated>
        \\  <NextContinuationToken>two&amp;more</NextContinuationToken>
        \\</ListBucketResult>
    );
    defer page.deinit(alloc);
    try std.testing.expectEqualStrings("two&more", page.next_continuation_token.?);
}

test "s3 list parser extracts entries and prefixes" {
    const alloc = std.testing.allocator;
    const xml =
        \\<?xml version="1.0" encoding="UTF-8"?>
        \\<ListBucketResult>
        \\  <IsTruncated>false</IsTruncated>
        \\  <Contents>
        \\    <Key>a%2Fb.txt</Key>
        \\    <ETag>&#34;etag-a&#34;</ETag>
        \\    <Size>5</Size>
        \\  </Contents>
        \\  <CommonPrefixes>
        \\    <Prefix>nested/</Prefix>
        \\  </CommonPrefixes>
        \\</ListBucketResult>
    ;

    var parsed = try parseListResponse(alloc, xml);
    defer parsed.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), parsed.entries.len);
    try std.testing.expectEqualStrings("a%2Fb.txt", parsed.entries[0].key);
    try std.testing.expectEqualStrings("etag-a", parsed.entries[0].etag.?);
    try std.testing.expectEqual(@as(u64, 5), parsed.entries[0].size);
    try std.testing.expectEqual(@as(usize, 1), parsed.common_prefixes.len);
    try std.testing.expectEqualStrings("nested/", parsed.common_prefixes[0]);
}

test "s3 version-list query preserves paired pagination authority" {
    const alloc = std.testing.allocator;
    const query = try buildListObjectVersionsQueryAlloc(alloc, .{
        .prefix = "instances/a & b/",
        .key_marker = "key/one",
        .version_id_marker = "version+one",
        .max_keys = 17,
    });
    defer freeQueryPairs(alloc, query);
    const rendered = try canonicalQueryStringAlloc(alloc, query);
    defer alloc.free(rendered);
    try std.testing.expectEqualStrings(
        "key-marker=key%2Fone&max-keys=17&prefix=instances%2Fa%20%26%20b%2F&version-id-marker=version%2Bone&versions=",
        rendered,
    );
}

test "s3 version-list parser returns object versions and delete markers" {
    const alloc = std.testing.allocator;
    const xml =
        \\<?xml version="1.0" encoding="UTF-8"?>
        \\<ListVersionsResult>
        \\  <IsTruncated>true</IsTruncated>
        \\  <Version><Key>prefix/a&amp;b</Key><VersionId>v1</VersionId></Version>
        \\  <Version><Key>prefix/a&amp;b</Key><VersionId>v0</VersionId></Version>
        \\  <DeleteMarker><Key>prefix/deleted</Key><VersionId>marker-1</VersionId></DeleteMarker>
        \\  <NextKeyMarker>prefix/a&amp;b</NextKeyMarker>
        \\  <NextVersionIdMarker>v0</NextVersionIdMarker>
        \\</ListVersionsResult>
    ;
    var parsed = try parseListObjectVersionsResponse(alloc, xml);
    defer parsed.deinit(alloc);
    try std.testing.expect(parsed.is_truncated);
    try std.testing.expectEqual(@as(usize, 3), parsed.entries.len);
    try std.testing.expectEqualStrings("prefix/a&b", parsed.entries[0].key);
    try std.testing.expectEqualStrings("v1", parsed.entries[0].version_id);
    try std.testing.expect(!parsed.entries[0].is_delete_marker);
    try std.testing.expect(parsed.entries[2].is_delete_marker);
    try std.testing.expectEqualStrings("marker-1", parsed.entries[2].version_id);
    try std.testing.expectEqualStrings("prefix/a&b", parsed.next_key_marker.?);
    try std.testing.expectEqualStrings("v0", parsed.next_version_id_marker.?);
}

test "s3 version-list parser fails closed on unusable pagination" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(
        error.InvalidListVersionsResponse,
        parseListObjectVersionsResponse(alloc, "<ListVersionsResult><IsTruncated>true</IsTruncated></ListVersionsResult>"),
    );
    try std.testing.expectError(
        error.InvalidListVersionsResponse,
        parseListObjectVersionsResponse(alloc, "<ListVersionsResult><IsTruncated>false</IsTruncated><NextKeyMarker>unexpected</NextKeyMarker></ListVersionsResult>"),
    );
}

test "s3 version-list parser normalizes empty terminal markers" {
    const alloc = std.testing.allocator;
    var parsed = try parseListObjectVersionsResponse(
        alloc,
        "<ListVersionsResult><NextVersionIdMarker></NextVersionIdMarker><IsTruncated>false</IsTruncated></ListVersionsResult>",
    );
    defer parsed.deinit(alloc);
    try std.testing.expect(!parsed.is_truncated);
    try std.testing.expectEqual(@as(usize, 0), parsed.entries.len);
    try std.testing.expectEqual(@as(?[]u8, null), parsed.next_key_marker);
    try std.testing.expectEqual(@as(?[]u8, null), parsed.next_version_id_marker);
}

test "s3 object query includes version and part selectors" {
    const alloc = std.testing.allocator;
    const query = try buildObjectQueryAlloc(alloc, "v123", 7);
    defer freeQueryPairs(alloc, query);
    const rendered = try canonicalQueryStringAlloc(alloc, query);
    defer alloc.free(rendered);
    try std.testing.expectEqualStrings("partNumber=7&versionId=v123", rendered);
}

test "s3 multipart completion preserves ordered quoted etags" {
    const alloc = std.testing.allocator;
    const etags = [_][]u8{ @constCast("\"etag-one\""), @constCast("\"etag-two\"") };
    const xml = try completeMultipartXmlAlloc(alloc, &etags);
    defer alloc.free(xml);
    try std.testing.expectEqualStrings(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>&quot;etag-one&quot;</ETag></Part><Part><PartNumber>2</PartNumber><ETag>&quot;etag-two&quot;</ETag></Part></CompleteMultipartUpload>",
        xml,
    );
}

test "s3 query and signing builders clean up every allocation failure" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            const query = try buildListQueryAlloc(alloc, .{
                .prefix = "backup/",
                .continuation_token = "cursor",
                .max_keys = 17,
            });
            defer freeQueryPairs(alloc, query);
            const cfg = Config{
                .credentials = .{
                    .endpoint = @constCast("example.invalid"),
                    .use_ssl = true,
                    .access_key_id = @constCast("key"),
                    .secret_access_key = @constCast("secret"),
                    .session_token = @constCast("token"),
                    .region = @constCast("us-east-1"),
                },
                .addressing_style = .path,
            };
            const headers = try signHeadersAlloc(
                alloc,
                cfg,
                .GET,
                "example.invalid",
                "/bucket/key",
                query,
                &.{.{ "If-Match", "etag" }},
                "00",
                "20260712T000000Z",
                "20260712",
                "application/octet-stream",
            );
            defer freeHeaderPairs(alloc, headers);
            var listed = try parseListResponse(
                alloc,
                "<ListBucketResult><Contents><Key>backup/a</Key><ETag>\"a\"</ETag><Size>1</Size></Contents><Contents><Key>backup/b</Key><ETag>\"b\"</ETag><Size>2</Size></Contents><CommonPrefixes><Prefix>backup/nested/</Prefix></CommonPrefixes><NextContinuationToken>next</NextContinuationToken></ListBucketResult>",
            );
            defer listed.deinit(alloc);
            const version_query = try buildListObjectVersionsQueryAlloc(alloc, .{
                .prefix = "backup/",
                .key_marker = "backup/a",
                .version_id_marker = "v1",
                .max_keys = 17,
            });
            defer freeQueryPairs(alloc, version_query);
            var versions = try parseListObjectVersionsResponse(
                alloc,
                "<ListVersionsResult><IsTruncated>true</IsTruncated><Version><Key>backup/a</Key><VersionId>v1</VersionId></Version><DeleteMarker><Key>backup/b</Key><VersionId>m1</VersionId></DeleteMarker><NextKeyMarker>backup/b</NextKeyMarker><NextVersionIdMarker>m1</NextVersionIdMarker></ListVersionsResult>",
            );
            defer versions.deinit(alloc);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "s3 file upload completes a multipart lifecycle with bounded parts" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const source_path = try std.fmt.allocPrint(alloc, "/tmp/antfly-s3-multipart-{d}", .{test_support.integrationNonce()});
    defer alloc.free(source_path);
    defer std.Io.Dir.deleteFileAbsolute(io, source_path) catch {};
    {
        var source = try std.Io.Dir.createFileAbsolute(io, source_path, .{ .truncate = true });
        defer source.close(io);
        try source.writePositionalAll(io, "multipart-payload", 0);
        try source.sync(io);
    }

    const State = struct {
        calls: usize = 0,
        mutate: ?std.Io.File = null,
        aborted: bool = false,

        fn request(ctx: ?*anyopaque, request_alloc: Allocator, method: HttpMethod, url: []const u8, headers: []const HeaderPair, body: ?[]const u8, _: ?[]const u8, limit: ?usize, _: ?types.CancellationToken) !TransportResponse {
            try std.testing.expectEqual(@as(?usize, 64 * 1024), limit);
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            defer self.calls += 1;
            const creates_object = self.calls == 0 or self.calls == 3;
            var algorithm = false;
            var key = false;
            var signed = false;
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], "x-amz-server-side-encryption")) {
                    try std.testing.expectEqualStrings("aws:kms", pair[1]);
                    algorithm = true;
                } else if (std.ascii.eqlIgnoreCase(pair[0], "x-amz-server-side-encryption-aws-kms-key-id")) {
                    try std.testing.expectEqualStrings("alias/archive", pair[1]);
                    key = true;
                } else if (std.ascii.eqlIgnoreCase(pair[0], "Authorization")) {
                    signed = std.mem.indexOf(u8, pair[1], "x-amz-server-side-encryption;x-amz-server-side-encryption-aws-kms-key-id") != null;
                }
            }
            try std.testing.expectEqual(creates_object, algorithm);
            try std.testing.expectEqual(creates_object, key);
            try std.testing.expectEqual(creates_object, signed);
            return switch (self.calls) {
                0 => blk: {
                    try std.testing.expectEqual(HttpMethod.POST, method);
                    try std.testing.expect(std.mem.endsWith(u8, url, "?uploads="));
                    break :blk .{ .status = 200, .body = try request_alloc.dupe(u8, "<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>") };
                },
                1 => blk: {
                    try std.testing.expectEqual(HttpMethod.PUT, method);
                    try std.testing.expect(std.mem.indexOf(u8, url, "partNumber=1&uploadId=upload-1") != null);
                    try std.testing.expectEqualStrings("multipart-payload", body.?);
                    if (self.mutate) |file| try file.writePositionalAll(std.testing.io, "!", body.?.len);
                    break :blk .{ .status = 200, .body = try request_alloc.alloc(u8, 0), .etag = try request_alloc.dupe(u8, "\"part-1\"") };
                },
                2 => blk: {
                    if (self.mutate != null) {
                        try std.testing.expectEqual(HttpMethod.DELETE, method);
                        self.aborted = true;
                        break :blk .{ .status = 204, .body = try request_alloc.alloc(u8, 0) };
                    }
                    try std.testing.expectEqual(HttpMethod.POST, method);
                    try std.testing.expect(std.mem.endsWith(u8, url, "?uploadId=upload-1"));
                    try std.testing.expect(std.mem.indexOf(u8, body.?, "<PartNumber>1</PartNumber>") != null);
                    break :blk .{ .status = 200, .body = try request_alloc.dupe(u8, "<CompleteMultipartUploadResult><ETag>\"final-etag\"</ETag></CompleteMultipartUploadResult>") };
                },
                3 => blk: {
                    try std.testing.expectEqual(HttpMethod.PUT, method);
                    break :blk .{ .status = 200, .body = try request_alloc.alloc(u8, 0) };
                },
                else => error.UnexpectedCall,
            };
        }
    };
    var cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "127.0.0.1:9000"),
            .use_ssl = false,
            .access_key_id = try alloc.dupe(u8, "key"),
            .secret_access_key = try alloc.dupe(u8, "secret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    try std.testing.expectError(error.InvalidSseKmsConfig, cfg.setSseKmsKeyId(alloc, "alias/archive"));
    cfg.credentials.use_ssl = true;
    try std.testing.expectError(error.InvalidSseKmsConfig, cfg.setSseKmsKeyId(alloc, "invalid\nkey"));
    try cfg.setSseKmsKeyId(alloc, "alias/archive");
    var state = State{};
    var s3_client = Client.initWithRequestFn(alloc, cfg, &state, State.request);
    var client = s3_client.client();
    defer client.deinit();
    const fd = try openFilePath(io, source_path);
    defer fd.close(io);
    var pinned = try types.FileUploadSource.init(io, fd);
    var result = try s3_client.putSourceWithThreshold(alloc, "bucket", "backup/segment", pinned.source(), .{}, 0);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("final-etag", result.etag.?);
    var single = try client.putObject("bucket", "backup/manifest", "manifest", .{ .if_none_match = true });
    defer single.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 4), state.calls);

    const writable = try std.Io.Dir.openFileAbsolute(io, source_path, .{ .mode = .read_write });
    defer writable.close(io);
    state = .{ .mutate = writable };
    try std.testing.expectError(error.SourceFileChanged, s3_client.putSourceWithThreshold(alloc, "bucket", "backup/segment", pinned.source(), .{}, 0));
    try std.testing.expect(state.aborted);
}

test "s3 client signs and issues object operations through request fn" {
    const alloc = std.testing.allocator;

    const Step = struct {
        method: HttpMethod,
        url_contains: []const u8,
        status: u16,
        body: []const u8 = "",
        etag: ?[]const u8 = null,
        content_type: ?[]const u8 = null,
        content_length: ?u64 = null,
        version_id: ?[]const u8 = null,
        checksum_algorithm: ?types.ObjectChecksumAlgorithm = null,
        checksum_value: ?[]const u8 = null,
        checksum_type: types.ObjectChecksumType = .unknown,
        expect_checksum_mode: bool = false,
        expect_checksum_sha256: ?[]const u8 = null,
        expect_body: ?[]const u8 = null,
        expect_range: ?[]const u8 = null,
        expect_max_response_size: ?usize = null,
    };

    const Fake = struct {
        steps: []const Step,
        index: usize = 0,

        fn request(
            ctx: ?*anyopaque,
            req_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            _: ?[]const u8,
            max_response_size: ?usize,
            _: ?types.CancellationToken,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            defer self.index += 1;
            const step = self.steps[self.index];
            try std.testing.expectEqual(step.method, method);
            try std.testing.expect(std.mem.indexOf(u8, url, step.url_contains) != null);
            try expectHeader(headers, "Authorization");
            try expectHeader(headers, "x-amz-date");
            try expectHeader(headers, "x-amz-content-sha256");
            if (step.expect_checksum_mode) {
                try expectHeaderValue(headers, "x-amz-checksum-mode", "ENABLED");
            }
            if (step.expect_checksum_sha256) |expected| {
                try expectHeaderValue(headers, "x-amz-checksum-sha256", expected);
            }
            try std.testing.expectEqual(step.expect_max_response_size, max_response_size);
            if (step.expect_body) |expected| {
                try std.testing.expectEqualStrings(expected, body orelse "");
            }
            if (step.expect_range) |expected| {
                try expectHeaderValue(headers, "Range", expected);
            }
            return .{
                .status = step.status,
                .body = try req_alloc.dupe(u8, step.body),
                .etag = if (step.etag) |value| try req_alloc.dupe(u8, value) else null,
                .content_type = if (step.content_type) |value| try req_alloc.dupe(u8, value) else null,
                .content_length = step.content_length,
                .version_id = if (step.version_id) |value| try req_alloc.dupe(u8, value) else null,
                .checksum = if (step.checksum_value) |value| .{
                    .algorithm = step.checksum_algorithm.?,
                    .value = try req_alloc.dupe(u8, value),
                    .checksum_type = step.checksum_type,
                } else null,
            };
        }

        fn expectHeader(headers: []const HeaderPair, name: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) return;
            }
            return error.MissingHeader;
        }

        fn expectHeaderValue(headers: []const HeaderPair, name: []const u8, expected: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) {
                    try std.testing.expectEqualStrings(expected, pair[1]);
                    return;
                }
            }
            return error.MissingHeader;
        }
    };

    const steps = [_]Step{
        .{ .method = .HEAD, .url_contains = "/bucket", .status = 404 },
        .{ .method = .PUT, .expect_max_response_size = 64 * 1024, .url_contains = "/bucket", .status = 200 },
        .{ .method = .PUT, .expect_max_response_size = 64 * 1024, .url_contains = "/bucket/docs/a.txt", .status = 200, .etag = "\"etag-put\"", .expect_checksum_sha256 = "checksum-base64", .expect_body = "hello" },
        .{ .method = .HEAD, .url_contains = "versionId=v2", .status = 200, .etag = "\"etag-head\"", .content_type = "text/plain", .content_length = 5, .checksum_algorithm = .crc64nvme_base64, .checksum_value = "crc64-version", .checksum_type = .full_object, .expect_checksum_mode = true },
        .{ .method = .GET, .url_contains = "partNumber=7&versionId=v2", .status = 206, .body = "ell", .etag = "\"etag-get\"", .content_type = "text/plain", .content_length = 3, .version_id = "v2", .checksum_algorithm = .sha256_base64, .checksum_value = "sha256-get", .checksum_type = .composite, .expect_checksum_mode = true, .expect_range = "bytes=1-3" },
        .{ .method = .GET, .url_contains = "/bucket/docs/a.txt", .status = 206, .body = "hell", .etag = "\"etag-direct\"", .content_type = "text/plain", .content_length = 4, .expect_checksum_mode = true, .expect_max_response_size = 4 },
        .{ .method = .HEAD, .url_contains = "/bucket/docs/a.txt", .status = 200, .etag = "\"etag-head\"", .content_type = "text/plain", .content_length = 5, .checksum_algorithm = .sha256_base64, .checksum_value = "sha256-head", .checksum_type = .full_object, .expect_checksum_mode = true },
        .{ .method = .GET, .url_contains = "list-type=2", .expect_max_response_size = 8 * 1024 * 1024, .status = 200, .body = "<ListBucketResult><Contents><Key>docs/a.txt</Key><ETag>\"etag-head\"</ETag><Size>5</Size></Contents></ListBucketResult>" },
        .{ .method = .GET, .url_contains = "versions=", .status = 200, .expect_max_response_size = 8 * 1024 * 1024, .body = "<ListVersionsResult><IsTruncated>false</IsTruncated><Version><Key>docs/a.txt</Key><VersionId>v1</VersionId></Version></ListVersionsResult>" },
        .{ .method = .DELETE, .expect_max_response_size = 64 * 1024, .url_contains = "versionId=v1", .status = 204 },
        .{ .method = .DELETE, .expect_max_response_size = 64 * 1024, .url_contains = "/bucket/docs/a.txt", .status = 204 },
    };
    var fake = Fake{ .steps = &steps };

    const cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "127.0.0.1:9000"),
            .use_ssl = false,
            .access_key_id = try alloc.dupe(u8, "minioadmin"),
            .secret_access_key = try alloc.dupe(u8, "miniosecret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    var s3_client = Client.initWithRequestFn(alloc, cfg, &fake, Fake.request);
    var client = s3_client.client();
    defer client.deinit();

    try std.testing.expect(!(try client.bucketExists("bucket")));
    try client.makeBucket("bucket");

    var put = try client.putObject("bucket", "docs/a.txt", "hello", .{
        .content_type = "text/plain",
        .checksum_sha256_base64 = "checksum-base64",
    });
    defer put.deinit(alloc);
    try std.testing.expectEqualStrings("etag-put", put.etag.?);

    const before_get = fake.index;
    var get = try client.getObject("bucket", "docs/a.txt", .{
        .version_id = "v2",
        .part_number = 7,
        .range = .{ .offset = 1, .length = 3 },
    });
    defer get.deinit(alloc);
    try std.testing.expectEqual(before_get + 2, fake.index);
    try std.testing.expectEqualStrings("ell", get.body);
    try std.testing.expectEqualStrings("etag-get", get.metadata.etag.?);
    try std.testing.expectEqualStrings("v2", get.metadata.version_id.?);
    try std.testing.expectEqual(@as(u64, 3), get.metadata.content_length);
    try std.testing.expectEqual(types.ObjectChecksumAlgorithm.sha256_base64, get.metadata.checksum.?.algorithm);
    try std.testing.expectEqualStrings("sha256-get", get.metadata.checksum.?.value);
    try std.testing.expectEqual(types.ObjectChecksumType.composite, get.metadata.checksum.?.checksum_type);
    try std.testing.expectEqual(types.ObjectChecksumScope.response_body, get.metadata.checksum_scope);

    var direct = try client.getObject("bucket", "docs/a.txt", .{
        .range = .{ .offset = 0, .length = 4 },
        .skip_metadata_probe = true,
        .max_response_bytes = 4,
    });
    defer direct.deinit(alloc);
    try std.testing.expectEqualStrings("hell", direct.body);
    try std.testing.expectEqualStrings("etag-direct", direct.metadata.etag.?);

    var meta = try client.statObject("bucket", "docs/a.txt");
    defer meta.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 5), meta.content_length);
    try std.testing.expectEqual(types.ObjectChecksumAlgorithm.sha256_base64, meta.checksum.?.algorithm);
    try std.testing.expectEqualStrings("sha256-head", meta.checksum.?.value);
    try std.testing.expectEqual(types.ObjectChecksumType.full_object, meta.checksum.?.checksum_type);
    try std.testing.expectEqual(types.ObjectChecksumScope.object, meta.checksum_scope);

    var listed = try client.listObjects("bucket", .{ .prefix = "docs/" });
    defer listed.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), listed.entries.len);
    try std.testing.expectEqualStrings("docs/a.txt", listed.entries[0].key);

    var versions = try client.listObjectVersions("bucket", .{ .prefix = "docs/" });
    defer versions.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), versions.entries.len);
    try std.testing.expectEqualStrings("v1", versions.entries[0].version_id);
    try client.deleteObject("bucket", "docs/a.txt", .{ .version_id = "v1" });
    try client.deleteObject("bucket", "docs/a.txt", .{});
    try std.testing.expectEqual(steps.len, fake.index);
}

test "s3 get object guards probed current-object reads without version permission escalation" {
    const alloc = std.testing.allocator;
    const State = struct {
        calls: usize = 0,

        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            defer self.calls += 1;
            try expectHeaderValue(headers, "x-amz-checksum-mode", "ENABLED");
            return switch (self.calls) {
                0 => blk: {
                    try std.testing.expectEqual(HttpMethod.HEAD, method);
                    try std.testing.expect(std.mem.indexOf(u8, url, "/bucket/versioned") != null);
                    break :blk .{
                        .status = 200,
                        .body = try request_alloc.alloc(u8, 0),
                        .etag = try request_alloc.dupe(u8, "\"etag-v1\""),
                        .version_id = try request_alloc.dupe(u8, "v1"),
                        .checksum = .{
                            .algorithm = .crc32c_base64,
                            .value = try request_alloc.dupe(u8, "sum-v1"),
                            .checksum_type = .full_object,
                        },
                        .content_length = 4,
                    };
                },
                1 => blk: {
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    try std.testing.expect(std.mem.indexOf(u8, url, "/bucket/versioned") != null);
                    try std.testing.expect(std.mem.indexOf(u8, url, "versionId=") == null);
                    try expectHeaderValue(headers, "If-Match", "\"etag-v1\"");
                    break :blk .{
                        .status = 200,
                        .body = try request_alloc.dupe(u8, "data"),
                        .etag = try request_alloc.dupe(u8, "\"etag-v1\""),
                        .version_id = try request_alloc.dupe(u8, "v1"),
                    };
                },
                2, 4, 6, 8 => blk: {
                    try std.testing.expectEqual(HttpMethod.HEAD, method);
                    try std.testing.expect(std.mem.indexOf(u8, url, "/bucket/unversioned") != null);
                    break :blk .{
                        .status = 200,
                        .body = try request_alloc.alloc(u8, 0),
                        .etag = try request_alloc.dupe(u8, "\"etag-u1\""),
                        .checksum = .{
                            .algorithm = .crc32c_base64,
                            .value = try request_alloc.dupe(u8, "sum-u1"),
                            .checksum_type = .full_object,
                        },
                        .content_length = 4,
                    };
                },
                3, 5, 7, 9 => blk: {
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    try std.testing.expect(std.mem.indexOf(u8, url, "/bucket/unversioned") != null);
                    try expectHeaderValue(headers, "If-Match", "\"etag-u1\"");
                    break :blk .{
                        .status = 412,
                        .body = try request_alloc.alloc(u8, 0),
                    };
                },
                else => error.UnexpectedCall,
            };
        }

        fn expectHeaderValue(headers: []const HeaderPair, name: []const u8, expected: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) {
                    try std.testing.expectEqualStrings(expected, pair[1]);
                    return;
                }
            }
            return error.MissingHeader;
        }

        fn expectNoHeader(headers: []const HeaderPair, name: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) return error.UnexpectedHeader;
            }
        }
    };

    const cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "s3.example.test"),
            .use_ssl = true,
            .access_key_id = try alloc.dupe(u8, "access"),
            .secret_access_key = try alloc.dupe(u8, "secret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    var state = State{};
    var s3_client = Client.initWithRequestFn(alloc, cfg, &state, State.request);
    var client = s3_client.client();
    defer client.deinit();

    var pinned = try client.getObject("bucket", "versioned", .{});
    defer pinned.deinit(alloc);
    try std.testing.expectEqualStrings("data", pinned.body);
    try std.testing.expectEqualStrings("v1", pinned.metadata.version_id.?);
    try std.testing.expectEqualStrings("sum-v1", pinned.metadata.checksum.?.value);

    try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "unversioned", .{}));
    try std.testing.expectEqual(@as(usize, 10), state.calls);
}

test "s3 metadata reads fall back when checksum mode is forbidden or unsupported" {
    const alloc = std.testing.allocator;
    const State = struct {
        failure_status: u16,
        calls: usize = 0,

        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            _: []const u8,
            headers: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            defer self.calls += 1;
            try std.testing.expectEqual(HttpMethod.HEAD, method);
            switch (self.calls) {
                0 => try expectHeaderValue(headers, "x-amz-checksum-mode", "ENABLED"),
                1 => try expectNoHeader(headers, "x-amz-checksum-mode"),
                else => return error.UnexpectedCall,
            }
            return .{
                .status = if (self.calls == 0) self.failure_status else 200,
                .body = try request_alloc.alloc(u8, 0),
                .content_length = if (self.calls == 0) null else 5,
            };
        }

        fn expectHeaderValue(headers: []const HeaderPair, name: []const u8, expected: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) {
                    try std.testing.expectEqualStrings(expected, pair[1]);
                    return;
                }
            }
            return error.MissingHeader;
        }

        fn expectNoHeader(headers: []const HeaderPair, name: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) return error.UnexpectedHeader;
            }
        }
    };

    for ([_]u16{ 400, 403, 405, 501 }) |failure_status| {
        const cfg = Config{
            .credentials = .{
                .endpoint = try alloc.dupe(u8, "s3.example.test"),
                .use_ssl = true,
                .access_key_id = try alloc.dupe(u8, "access"),
                .secret_access_key = try alloc.dupe(u8, "secret"),
                .region = try alloc.dupe(u8, "us-east-1"),
            },
            .addressing_style = .path,
        };
        var state = State{ .failure_status = failure_status };
        var s3_client = Client.initWithRequestFn(alloc, cfg, &state, State.request);
        var client = s3_client.client();
        defer client.deinit();

        var meta = try client.statObject("bucket", "kms-object");
        defer meta.deinit(alloc);
        try std.testing.expectEqual(@as(u64, 5), meta.content_length);
        try std.testing.expectEqual(@as(usize, 2), state.calls);
    }
}

test "s3 bounded reads retry when checksum permission errors exceed the response limit" {
    const alloc = std.testing.allocator;
    const State = struct {
        calls: usize = 0,

        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            _: []const u8,
            headers: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            max_response_size: ?usize,
            _: ?types.CancellationToken,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            defer self.calls += 1;
            try std.testing.expectEqual(HttpMethod.GET, method);
            try std.testing.expectEqual(@as(?usize, 4), max_response_size);
            switch (self.calls) {
                0 => {
                    try expectHeaderValue(headers, "x-amz-checksum-mode", "ENABLED");
                    // An injected transport can return this when the XML body
                    // of a checksum-mode 403 exceeds the read limit.
                    return error.ResponseTooLarge;
                },
                1 => try expectNoHeader(headers, "x-amz-checksum-mode"),
                else => return error.UnexpectedCall,
            }
            return .{
                .status = 206,
                .body = try request_alloc.dupe(u8, "hell"),
                .etag = try request_alloc.dupe(u8, "\"etag\""),
            };
        }

        fn expectHeaderValue(headers: []const HeaderPair, name: []const u8, expected: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) {
                    try std.testing.expectEqualStrings(expected, pair[1]);
                    return;
                }
            }
            return error.MissingHeader;
        }

        fn expectNoHeader(headers: []const HeaderPair, name: []const u8) !void {
            for (headers) |pair| {
                if (std.ascii.eqlIgnoreCase(pair[0], name)) return error.UnexpectedHeader;
            }
        }
    };

    const cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "s3.example.test"),
            .use_ssl = true,
            .access_key_id = try alloc.dupe(u8, "access"),
            .secret_access_key = try alloc.dupe(u8, "secret"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
        .addressing_style = .path,
    };
    var state = State{};
    var s3_client = Client.initWithRequestFn(alloc, cfg, &state, State.request);
    var client = s3_client.client();
    defer client.deinit();

    var result = try client.getObject("bucket", "kms-object", .{
        .range = .{ .offset = 0, .length = 4 },
        .skip_metadata_probe = true,
        .max_response_bytes = 4,
    });
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("hell", result.body);
    try std.testing.expectEqualStrings("etag", result.metadata.etag.?);
    try std.testing.expectEqual(@as(usize, 2), state.calls);
}

test "s3 client refreshes dynamic credentials for every signed request" {
    const alloc = std.testing.allocator;

    const Provider = struct {
        calls: usize = 0,

        fn get(ptr: *anyopaque, request_alloc: Allocator) !DynamicCredentials {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            const access_key = try std.fmt.allocPrint(request_alloc, "rotating-key-{d}", .{self.calls});
            errdefer request_alloc.free(access_key);
            return .{
                .access_key_id = access_key,
                .secret_access_key = try request_alloc.dupe(u8, "rotating-secret"),
                .session_token = try request_alloc.dupe(u8, "rotating-session"),
            };
        }
    };
    const Fake = struct {
        requests: usize = 0,

        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            _: HttpMethod,
            _: []const u8,
            headers: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.requests += 1;
            const expected = try std.fmt.allocPrint(request_alloc, "Credential=rotating-key-{d}/", .{self.requests});
            defer request_alloc.free(expected);
            var found = false;
            for (headers) |header| {
                if (std.ascii.eqlIgnoreCase(header[0], "Authorization") and std.mem.indexOf(u8, header[1], expected) != null) {
                    found = true;
                    break;
                }
            }
            try std.testing.expect(found);
            return .{ .status = 200, .body = try request_alloc.alloc(u8, 0) };
        }
    };

    var provider = Provider{};
    var fake = Fake{};
    const cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "s3.us-west-2.amazonaws.com"),
            .use_ssl = true,
            .access_key_id = try alloc.dupe(u8, "placeholder"),
            .secret_access_key = try alloc.dupe(u8, "placeholder"),
            .region = try alloc.dupe(u8, "us-west-2"),
        },
        .credential_provider = .{ .ptr = &provider, .get_fn = Provider.get },
    };
    var s3_client = Client.initWithRequestFn(alloc, cfg, &fake, Fake.request);
    var client = s3_client.client();
    defer client.deinit();

    try std.testing.expect(try client.bucketExists("bucket"));
    try std.testing.expect(try client.bucketExists("bucket"));
    try std.testing.expectEqual(@as(usize, 2), provider.calls);
    try std.testing.expectEqual(@as(usize, 2), fake.requests);
}

test "s3 bucket existence fails closed on access denied" {
    const alloc = std.testing.allocator;
    const Fake = struct {
        fn request(
            _: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            _: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
        ) !TransportResponse {
            try std.testing.expectEqual(HttpMethod.HEAD, method);
            return .{ .status = 403, .body = try request_alloc.alloc(u8, 0) };
        }
    };
    const cfg = Config{
        .credentials = .{
            .endpoint = try alloc.dupe(u8, "s3.example.invalid"),
            .use_ssl = true,
            .access_key_id = try alloc.dupe(u8, "denied"),
            .secret_access_key = try alloc.dupe(u8, "denied"),
            .region = try alloc.dupe(u8, "us-east-1"),
        },
    };
    var s3_client = Client.initWithRequestFn(alloc, cfg, null, Fake.request);
    var client = s3_client.client();
    defer client.deinit();
    try std.testing.expectError(error.AccessDenied, client.bucketExists("private-bucket"));
}

test "borrowed dynamic credentials release through tagged ownership" {
    const alloc = std.testing.allocator;
    const Release = struct {
        fn call(ptr: *anyopaque) void {
            const released: *bool = @ptrCast(@alignCast(ptr));
            released.* = true;
        }
    };
    var released = false;
    var credentials = DynamicCredentials{
        .access_key_id = @constCast("borrowed-key"),
        .secret_access_key = @constCast("borrowed-secret"),
        .ownership = .{ .borrowed = .{ .ctx = &released, .release = Release.call } },
    };
    credentials.deinit(alloc);
    try std.testing.expect(released);
}

test "s3 client round-trips against env-configured endpoint" {
    const alloc = std.testing.allocator;
    try test_support.requireIntegrationEnabled("OBJECTSTORE_S3_INTEGRATION");

    const bucket = try test_support.requiredOwned(alloc, "OBJECTSTORE_S3_TEST_BUCKET");
    defer alloc.free(bucket);

    const cfg = fromEnvAlloc(alloc, null, true, null, null, null, null, .path) catch return error.SkipZigTest;
    var s3_client = try Client.init(alloc, cfg);
    var client = s3_client.client();
    defer client.deinit();

    if (!(try client.bucketExists(bucket))) try client.makeBucket(bucket);

    const key = try std.fmt.allocPrint(alloc, "zig-objectstore/{d}.txt", .{test_support.integrationNonce()});
    defer alloc.free(key);

    var put = try client.putObject(bucket, key, "hello-minio", .{ .content_type = "text/plain" });
    defer put.deinit(alloc);

    var meta = try client.statObject(bucket, key);
    defer meta.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 11), meta.content_length);
    try std.testing.expectEqualStrings("text/plain", meta.content_type.?);

    var get = try client.getObject(bucket, key, .{});
    defer get.deinit(alloc);
    try std.testing.expectEqualStrings("hello-minio", get.body);

    var listed = try client.listObjects(bucket, .{
        .prefix = "zig-objectstore/",
    });
    defer listed.deinit(alloc);

    var found = false;
    for (listed.entries) |entry| {
        if (std.mem.eql(u8, entry.key, key)) {
            found = true;
            break;
        }
    }
    try std.testing.expect(found);

    try client.deleteObject(bucket, key, .{});
}

test "s3 error envelope caps preserve owned and context transport settings" {
    const allocator = std.testing.allocator;
    var owned = try HttpxTransport.init(allocator, 1234, std.testing.io, null, .compatible, true);
    defer owned.deinit();
    try std.testing.expectEqual(@as(?usize, 4096), owned.client.config.max_error_response_size);
    try std.testing.expectEqual(@as(u64, 1234), owned.client.config.timeouts.request_ms);
    try std.testing.expect(!owned.client.config.cookies_enabled);

    for ([_]?usize{ null, 0, 128, 4096, 8192 }) |requested| {
        var context = ContextHttpxTransport.init(allocator, .{
            .io = std.testing.io,
            .timeout_ms = 4567,
            .client_config = .{
                .max_error_response_size = requested,
                .max_response_size = 512,
                .force_http2 = true,
                .verify_ssl = false,
                .timeouts = .{ .request_ms = 789 },
            },
        });
        defer context.deinit();
        try std.testing.expectEqual(@as(?usize, @min(requested orelse 4096, 4096)), context.client.config.max_error_response_size);
        try std.testing.expectEqual(@as(usize, 512), context.client.config.max_response_size);
        try std.testing.expectEqual(@as(u64, 789), context.client.config.timeouts.request_ms);
        try std.testing.expectEqual(@as(?u64, 4567), context.timeout_ms);
        try std.testing.expect(context.client.config.force_http2);
        try std.testing.expect(!context.client.config.verify_ssl);
    }
}

test "s3 operation response ownership follows caller allocator across checksum fallback" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const operation_alloc = arena.allocator();
    const State = struct {
        expected: Allocator,
        calls: usize = 0,
        fn request(raw: ?*anyopaque, alloc: Allocator, method: HttpMethod, _: []const u8, headers: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, _: ?usize, _: ?types.CancellationToken) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try std.testing.expectEqual(self.expected.ptr, alloc.ptr);
            try std.testing.expectEqual(self.expected.vtable, alloc.vtable);
            self.calls += 1;
            var checksum = false;
            for (headers) |header| if (std.ascii.eqlIgnoreCase(header[0], "x-amz-checksum-mode")) {
                checksum = true;
            };
            return .{ .status = if (checksum) 403 else 200, .body = try alloc.dupe(u8, if (method == .GET and !checksum) "data" else ""), .etag = try alloc.dupe(u8, "\"etag\""), .content_length = 4 };
        }
    };
    var state: State = .{ .expected = operation_alloc };
    const cfg: Config = .{ .credentials = .{ .endpoint = try a.dupe(u8, "s3.example.test"), .use_ssl = true, .access_key_id = try a.dupe(u8, "access"), .secret_access_key = try a.dupe(u8, "secret"), .region = try a.dupe(u8, "us-east-1") }, .addressing_style = .path };
    var s3 = Client.initWithRequestFn(a, cfg, &state, State.request);
    defer s3.deinit();
    var client = s3.client();
    client.allocator = operation_alloc;
    var meta = try client.statObject("archive", "hn/file");
    defer meta.deinit(operation_alloc);
    var data = try client.getObject("archive", "hn/file", .{});
    defer data.deinit(operation_alloc);
    try std.testing.expectEqualStrings("data", data.body);
    var put = try client.putObject("archive", "hn/file", "data", .{});
    defer put.deinit(operation_alloc);
    try std.testing.expect(state.calls >= 5);
}

test "s3 exact version retention requires compliance and provider time" {
    const date = "Sun, 11 Oct 2026 12:34:56 GMT";
    const locked = "<Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Mode>COMPLIANCE</Mode><RetainUntilDate>2026-10-12T12:34:56Z</RetainUntilDate></Retention>";
    const proof = parseVersionRetention(locked, date).?;
    try std.testing.expect(proof.protectsThrough(proof.observed_ms));
    try std.testing.expect(!proof.protectsThrough(proof.until_ms));
    try std.testing.expect(parseVersionRetention(locked, null) == null);
    try std.testing.expect(parseVersionRetention(locked, "Mon, 12 Oct 2026 12:34:56 GMT") == null);
    try std.testing.expect(parseVersionRetention("<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2030-01-01T00:00:00Z</RetainUntilDate></Retention>", date) == null);
    try std.testing.expect(parseVersionRetention("<Retention><Mode>COMPLIANCE</Mode><Mode>GOVERNANCE</Mode><RetainUntilDate>2030-01-01T00:00:00Z</RetainUntilDate></Retention>", date) == null);
    const State = struct {
        calls: usize = 0,
        fn request(raw: ?*anyopaque, a: Allocator, method: HttpMethod, url: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, limit: ?usize, _: ?types.CancellationToken) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expectEqual(@as(?usize, 64 * 1024), limit);
            if (method == .HEAD) {
                try std.testing.expect(std.mem.endsWith(u8, url, "/bucket"));
                return .{ .status = 200, .body = try a.alloc(u8, 0), .server_date = try a.dupe(u8, "Sun, 11 Oct 2026 12:34:56 GMT") };
            }
            try std.testing.expectEqual(HttpMethod.GET, method);
            try std.testing.expect(std.mem.endsWith(u8, url, "/bucket/folder/key?retention=&versionId=v%2B1"));
            return .{ .status = 200, .body = try a.dupe(u8, "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>2026-10-12T12:34:56Z</RetainUntilDate></Retention>"), .server_date = try a.dupe(u8, "Sun, 11 Oct 2026 12:34:56 GMT"), .version_id = try a.dupe(u8, "v+1") };
        }
    };
    const a = std.testing.allocator;
    const cfg: Config = .{ .credentials = .{ .endpoint = try a.dupe(u8, "example.com"), .use_ssl = true, .access_key_id = try a.dupe(u8, "key"), .secret_access_key = try a.dupe(u8, "secret"), .region = try a.dupe(u8, "us-east-1") }, .addressing_style = .path };
    var state: State = .{};
    var provider = Client.initWithRequestFn(a, cfg, &state, State.request);
    var client = provider.client();
    defer client.deinit();
    try std.testing.expect((try client.versionRetention("bucket", "folder/key", "null", null)) == null);
    try std.testing.expect((try client.versionRetention("bucket", "folder/key", "", null)) == null);
    const remote = (try client.versionRetention("bucket", "folder/key", "v+1", null)).?;
    try std.testing.expectEqual(proof.until_ms, remote.until_ms);
    try std.testing.expect(remote.observed_ms > proof.observed_ms);
    try std.testing.expect((try client.providerTime("bucket", null)).? > proof.observed_ms);
    try std.testing.expectEqual(@as(usize, 2), state.calls);
    try std.testing.expect((try client.immutablePrefixUntil("bucket", "folder/", null)) == null);
}

test "s3 exact reads reject contradictory response versions and retain qualified selectors" {
    const a = std.testing.allocator;
    const State = struct {
        response_version: ?[]const u8 = "v2",
        response_tag: ?[]const u8 = null,
        fn request(raw: ?*anyopaque, alloc: Allocator, method: HttpMethod, url: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, _: ?usize, _: ?types.CancellationToken) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try std.testing.expect(std.mem.indexOf(u8, url, "versionId=v1") != null);
            var reply = TransportResponse{ .status = 200, .body = try alloc.dupe(u8, if (method == .HEAD) "" else "x"), .content_length = 1 };
            errdefer reply.deinit(alloc);
            if (method == .HEAD) {
                reply.etag = try alloc.dupe(u8, "\"pinned\"");
            } else {
                if (self.response_version) |version| reply.version_id = try alloc.dupe(u8, version);
                if (self.response_tag) |tag| reply.etag = try alloc.dupe(u8, tag);
            }
            return reply;
        }
    };
    const cfg: Config = .{ .credentials = .{ .endpoint = try a.dupe(u8, "example.com"), .use_ssl = true, .access_key_id = try a.dupe(u8, "key"), .secret_access_key = try a.dupe(u8, "secret"), .region = try a.dupe(u8, "us-east-1") }, .addressing_style = .path };
    var state: State = .{};
    var provider = Client.initWithRequestFn(a, cfg, &state, State.request);
    var client = provider.client();
    defer client.deinit();
    for ([_]bool{ false, true }) |skip| {
        state.response_version = "v2";
        try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "key", .{ .version_id = "v1", .skip_metadata_probe = skip, .max_response_bytes = 1 }));
        state.response_version = null;
        var result = try client.getObject("bucket", "key", .{ .version_id = "v1", .skip_metadata_probe = skip, .max_response_bytes = 1 });
        defer result.deinit(a);
        try std.testing.expectEqualStrings("v1", result.metadata.version_id.?);
        try std.testing.expectEqualStrings("x", result.body);

        // A probe's matching tag cannot make up for contradictory or
        // missing evidence on the actual payload.
        const opts: types.GetOptions = .{ .version_id = "v1", .if_match_etag = "pinned", .skip_metadata_probe = skip, .max_response_bytes = 1 };
        for ([_]?[]const u8{ null, "\"another\"", "W/\"pinned\"" }) |bad| {
            state.response_tag = bad;
            try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "key", opts));
        }
        state.response_tag = "\"pinned\"";
        var verified = try client.getObject("bucket", "key", opts);
        defer verified.deinit(a);
        try std.testing.expect(verified.conditional_etag_verified);
        try std.testing.expectEqualStrings("pinned", verified.metadata.etag.?);
    }
}

test "s3 version capabilities preserve unversioned compatible endpoints and permission failures" {
    const a = std.testing.allocator;
    const State = struct {
        status: u16 = 200,
        calls: usize = 0,
        fn request(raw: ?*anyopaque, alloc: Allocator, _: HttpMethod, url: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, _: ?usize, _: ?types.CancellationToken) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expect(std.mem.indexOf(u8, url, "versions=") != null);
            return .{ .status = self.status, .body = try alloc.dupe(u8, "<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>") };
        }
    };
    var state: State = .{};
    for ([_][]const u8{ "example.com", "account.r2.cloudflarestorage.com" }, 0..) |endpoint, index| {
        const cfg: Config = .{ .credentials = .{ .endpoint = try a.dupe(u8, endpoint), .use_ssl = true, .access_key_id = try a.dupe(u8, "key"), .secret_access_key = try a.dupe(u8, "secret"), .region = try a.dupe(u8, "us-east-1") }, .addressing_style = .path };
        var provider = Client.initWithRequestFn(a, cfg, &state, State.request);
        var client = provider.client();
        defer client.deinit();
        if (index == 1) {
            const before = state.calls;
            try std.testing.expect(!try client.supportsObjectVersions("bucket", null));
            try std.testing.expectEqual(before, state.calls);
        } else {
            try std.testing.expect(try client.supportsObjectVersions("bucket", null));
            state.status = 501;
            try std.testing.expect(!try client.supportsObjectVersions("bucket", null));
            state.status = 403;
            try std.testing.expectError(error.AccessDenied, client.supportsObjectVersions("bucket", null));
        }
    }
}

test "s3 file upload sends parts in parallel and completes them in order" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const size = 3 * multipart_upload_min_part_bytes + 17;
    {
        var file = try tmp.dir.createFile(io, "segment", .{});
        defer file.close(io);
        try file.setLength(io, size);
    }
    const fd = try tmp.dir.openFile(io, "segment", .{});
    defer fd.close(io);
    var pinned = try types.FileUploadSource.init(io, fd);

    for ([_]?usize{ null, 2 }) |fail_part| {
        var server = try test_support.UploadServer.init(io);
        server.await_overlap = true;
        server.fail_part = fail_part;
        defer server.deinit();
        try server.start();
        var s3_client = try Client.init(a, .{
            .credentials = .{
                .endpoint = try server.endpointAlloc(a, ""),
                .use_ssl = false,
                .access_key_id = try a.dupe(u8, "key"),
                .secret_access_key = try a.dupe(u8, "secret"),
                .region = try a.dupe(u8, "us-east-1"),
            },
            .addressing_style = .path,
            .io = io,
        });
        defer s3_client.deinit();
        if (fail_part != null) {
            try std.testing.expectError(error.AccessDenied, s3_client.putSourceWithThreshold(a, "bucket", "segment", pinned.source(), .{}, 0));
            try std.testing.expect(server.aborted.load(.acquire));
            continue;
        }
        var result = try s3_client.putSourceWithThreshold(a, "bucket", "segment", pinned.source(), .{}, 0);
        defer result.deinit(a);
        try std.testing.expectEqualStrings("final", result.etag.?);
        try std.testing.expectEqual(4, server.parts.load(.monotonic));
        try std.testing.expectEqual(size, server.part_bytes.load(.monotonic));
        try std.testing.expect(server.peak.load(.monotonic) > 1);
        var position: usize = 0;
        for (1..5) |number| {
            var expected: [16]u8 = undefined;
            const etag = try std.fmt.bufPrint(&expected, "part-{d}", .{number});
            position = std.mem.indexOfPos(u8, server.committed[0..server.committed_len], position, etag) orelse return error.PartsOutOfOrder;
        }
        try std.testing.expect(!server.aborted.load(.acquire));
    }
}

test "s3 long error pages keep their status" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const page = @as([4097]u8, @splat('e'));
    for ([_]struct { u16, anyerror }{
        .{ 403, error.AccessDenied },
        .{ 404, error.FileNotFound },
        .{ 503, error.UnexpectedHttpStatus },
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
            .credentials = .{
                .endpoint = try alloc.dupe(u8, server.baseUrl()["http://".len..]),
                .use_ssl = false,
                .access_key_id = try alloc.dupe(u8, "access"),
                .secret_access_key = try alloc.dupe(u8, "secret"),
                .region = try alloc.dupe(u8, "us-east-1"),
            },
            .addressing_style = .path,
            .io = io,
        });
        var client = provider.client();
        defer client.deinit();
        provider.owned_httpx.?.client.config.retry_policy.max_retries = 0;
        try std.testing.expectError(case[1], client.getObject("bucket", "small", .{ .skip_metadata_probe = true, .max_response_bytes = 1 }));
    }
}
