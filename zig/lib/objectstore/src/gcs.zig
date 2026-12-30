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
const platform = @import("antfly_platform");
const httpx = @import("httpx");
const client_mod = @import("client.zig");
const test_support = @import("test_support.zig");
const types = @import("types.zig");
const transfer = @import("transfer.zig");
const s3 = @import("s3.zig");
const google_auth = @import("antfly_google").auth;
const freeSensitive = @import("antfly_google").tokens.freeSensitive;

const Allocator = std.mem.Allocator;
// Control responses contain bounded object metadata, never object data. GCS
// limits custom metadata to 8 KiB and object ACLs to 100 entries; leave ample
// JSON/escaping headroom without reserving the 100 MiB media-body default.
// https://docs.cloud.google.com/storage/quotas
const metadata_response_limit = 1024 * 1024;
const listing_response_limit = 8 * 1024 * 1024;

pub const CredentialSource = enum { default, bearer_token, service_account };

pub const Credentials = struct {
    source: CredentialSource = .default,
    bearer_token: ?[]u8 = null,
    service_account_json: ?[]u8 = null,
    credentials_path: ?[]u8 = null,
    scope: ?[]u8 = null,

    pub fn deinit(self: *Credentials, alloc: std.mem.Allocator) void {
        if (self.bearer_token) |value| freeSensitive(alloc, value);
        if (self.service_account_json) |value| freeSensitive(alloc, value);
        if (self.credentials_path) |value| alloc.free(value);
        if (self.scope) |value| alloc.free(value);
        self.* = undefined;
    }
};

test "standalone objectstore wires Google credential identity dependencies" {
    var manager = google_auth.CredentialManager.init(std.testing.allocator, std.testing.io);
    defer manager.deinit();
    try std.testing.expectError(
        error.MissingGoogleCredentials,
        manager.tokenSource("__antfly_missing_google_credentials__.json", google_auth.default_scope),
    );
}

const resumable_upload_threshold: u64 = 64 * 1024 * 1024;
const resumable_upload_min_chunk_bytes: u64 = 16 * 1024 * 1024;
const resumable_upload_max_chunk_bytes: u64 = 512 * 1024 * 1024;
const resumable_upload_chunk_alignment: u64 = 256 * 1024;
const resumable_upload_target_chunks: u64 = 10_000;
pub const Transport = enum {
    s3_compatible,
    json_api,
    grpc,
};

pub const Auth = union(enum) {
    none,
    bearer_token: []u8,
    google_token_source: *google_auth.CachedTokenSource,

    pub fn deinit(self: *Auth, alloc: Allocator) void {
        switch (self.*) {
            .none => {},
            .bearer_token => |value| freeSensitive(alloc, value),
            .google_token_source => |source| {
                source.deinit();
                alloc.destroy(source);
            },
        }
        self.* = undefined;
    }

    fn authorizationValueAlloc(self: *Auth, alloc: Allocator, control: google_auth.RequestControl) !?[]u8 {
        return switch (self.*) {
            .none => null,
            .bearer_token => |token| try std.fmt.allocPrint(alloc, "Bearer {s}", .{token}),
            .google_token_source => |source| try source.authorizationValueAllocWithControl(alloc, control),
        };
    }
};

/// Optional operation-owned diagnostics. No identifiers, credentials or payload
/// values are included. The observer must outlive every synchronous request.
pub const HttpDiagnostic = struct {
    method: HttpMethod,
    body_bytes: usize,
    attempts: usize,
    elapsed_ns: u64,
    status: ?u16 = null,
    failure: ?anyerror = null,
};
pub const DiagnosticObserver = struct {
    ptr: ?*anyopaque = null,
    report: *const fn (?*anyopaque, HttpDiagnostic) void,
};

pub const JsonApiConfig = struct {
    endpoint: []u8,
    upload_endpoint: []u8,
    project_id: ?[]u8 = null,
    auth: Auth = .none,
    /// Optional end-to-end HTTP deadline. Object transfers leave this unset;
    /// control-plane probes set a bounded deadline explicitly.
    request_timeout_ms: ?u64 = null,
    /// Absolute operation budget, including authentication and metadata probes.
    request_deadline_ns: ?u64 = null,
    /// Transport policy; request-specific replay admission never raises its limits.
    http_client_config: ?httpx.ClientConfig = null,
    diagnostics: ?DiagnosticObserver = null,
    /// Optional borrowed application runtime. When absent, the client owns a
    /// threaded fallback for standalone library use.
    io: ?std.Io = null,

    pub fn deinit(self: *JsonApiConfig, alloc: Allocator) void {
        alloc.free(self.endpoint);
        alloc.free(self.upload_endpoint);
        if (self.project_id) |value| alloc.free(value);
        self.auth.deinit(alloc);
        self.* = undefined;
    }
};

pub const Config = struct {
    transport: Transport = .s3_compatible,
    bucket: []u8,
    s3_config: ?s3.Config = null,
    json_api: ?JsonApiConfig = null,

    pub fn deinit(self: *Config, alloc: Allocator) void {
        alloc.free(self.bucket);
        if (self.s3_config) |*cfg| cfg.deinit(alloc);
        if (self.json_api) |*cfg| cfg.deinit(alloc);
        self.* = undefined;
    }
};

pub const HttpMethod = enum {
    GET,
    POST,
    PUT,
    DELETE,

    fn toHttpx(self: HttpMethod) httpx.Method {
        return switch (self) {
            .GET => .GET,
            .POST => .POST,
            .PUT => .PUT,
            .DELETE => .DELETE,
        };
    }
};

pub const HeaderPair = [2][]const u8;

pub const TransportResponse = struct {
    content_range: ?types.ContentRange = null,
    status: u16,
    body: []u8,
    etag: ?[]u8 = null,
    generation: ?[]u8 = null,
    content_type: ?[]u8 = null,
    location: ?[]u8 = null,
    server_date: ?[]u8 = null,

    pub fn deinit(self: *TransportResponse, alloc: Allocator) void {
        alloc.free(self.body);
        if (self.etag) |value| alloc.free(value);
        if (self.generation) |value| alloc.free(value);
        if (self.content_type) |value| alloc.free(value);
        if (self.location) |value| alloc.free(value);
        if (self.server_date) |value| alloc.free(value);
        self.* = undefined;
    }
};

/// Per-request transport controls, also supplied to injected transports.
pub const TransportOptions = struct {
    replay_safe: bool = false,
    deadline_ns: ?u64 = null,
};
const RequestFn = *const fn (?*anyopaque, Allocator, HttpMethod, []const u8, []const HeaderPair, ?[]const u8, ?[]const u8, ?usize, ?types.CancellationToken, TransportOptions) anyerror!TransportResponse;

const HttpxTransport = struct {
    alloc: Allocator,
    io_impl: ?*std.Io.Threaded,
    client: httpx.Client,

    deadline_ns: ?u64 = null,
    diagnostics: ?DiagnosticObserver = null,

    fn init(alloc: Allocator, request_timeout_ms: ?u64, shared_io: ?std.Io) !HttpxTransport {
        return initConfigured(alloc, request_timeout_ms, shared_io, null);
    }

    fn initConfigured(alloc: Allocator, request_timeout_ms: ?u64, shared_io: ?std.Io, configured: ?httpx.ClientConfig) !HttpxTransport {
        const io_impl: ?*std.Io.Threaded = if (shared_io == null) blk: {
            const owned = try alloc.create(std.Io.Threaded);
            owned.* = std.Io.Threaded.init(alloc, .{});
            break :blk owned;
        } else null;
        errdefer if (io_impl) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };
        var client_config: httpx.ClientConfig = configured orelse .{};
        if (request_timeout_ms) |timeout_ms| client_config.timeouts = .{
            .connect_ms = timeout_ms,
            .read_ms = timeout_ms,
            .write_ms = timeout_ms,
            .request_ms = timeout_ms,
        };
        // Small immutable objects still need room for provider error envelopes
        // so HTTP status mapping preserves missing, denied and transient errors.
        client_config.max_error_response_size = 4096;
        client_config.redirect_policy = .noFollow();
        client_config.cookies_enabled = false;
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
        options: TransportOptions,
    ) !TransportResponse {
        const self: *HttpxTransport = @ptrCast(@alignCast(ctx.?));

        var request_headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer request_headers.deinit(alloc);
        try request_headers.appendSlice(alloc, headers);
        if (content_type) |value| {
            try request_headers.append(alloc, .{ "Content-Type", value });
        }

        const control = google_auth.RequestControl{ .deadline_ns = options.deadline_ns orelse self.deadline_ns };
        try control.check();
        const Trace = struct {
            attempts: usize = 0,
            parent: ?httpx.AttemptObserver,
            fn before(raw: *anyopaque, context: httpx.AttemptObserver.Context) !void {
                const trace: *@This() = @ptrCast(@alignCast(raw));
                if (trace.parent) |parent| try parent.before(parent.ptr, context);
                trace.attempts += 1;
            }
            fn after(raw: *anyopaque, response_: ?*const httpx.Response) void {
                const trace: *@This() = @ptrCast(@alignCast(raw));
                if (trace.parent) |parent| parent.after(parent.ptr, response_);
            }
        };
        var trace: Trace = .{ .parent = self.client.config.attempt_observer };
        const traced = self.diagnostics != null;
        const started = if (traced) platform.time.monotonicNs() else 0;
        var response = self.client.request(method.toHttpx(), url, .{
            .attempt_observer = if (traced) .{ .ptr = &trace, .before = Trace.before, .after = Trace.after, .delivery = if (trace.parent) |parent| parent.delivery else null, .output_tokens = if (trace.parent) |parent| parent.output_tokens else 0 } else null,
            .headers = request_headers.items,
            // Synchronous execution joins every attempt before returning.
            // The caller keeps this immutable slice alive, including retries.
            .borrowed_body = body,
            .replay_safe = options.replay_safe,
            .timeout_ms = try control.remainingTimeoutMs(),
            .max_response_size = max_response_size,
            .cancellation = if (cancellation) |token|
                httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn)
            else
                null,
        }) catch |err| {
            if (self.diagnostics) |observer| observer.report(observer.ptr, .{ .method = method, .body_bytes = if (body) |bytes| bytes.len else 0, .attempts = trace.attempts, .elapsed_ns = platform.time.monotonicNs() - started, .failure = err });
            return if (err == error.Cancelled) error.Canceled else err;
        };
        defer response.deinit();
        // A terminal HTTP status is still a successful transport result. Keep
        // its attempts/timing before provider status mapping, including 412s
        // that higher layers may authenticate as an ambiguous successful create.
        if (self.diagnostics) |observer| {
            if (response.status.code >= 300) observer.report(observer.ptr, .{ .method = method, .body_bytes = if (body) |bytes| bytes.len else 0, .attempts = trace.attempts, .elapsed_ns = platform.time.monotonicNs() - started, .status = response.status.code });
        }

        var result = try transportResponseAlloc(
            alloc,
            response.status.code,
            "",
            response.headers.get("ETag"),
            response.headers.get("Content-Type"),
            response.headers.get("Location"),
        );
        errdefer result.deinit(alloc);
        result.body = try response.takeBodyAlloc(alloc);
        if (response.status.code == 206) {
            if (response.headers.get("Content-Range")) |value| result.content_range = try types.ContentRange.parse(value);
        }
        if (response.headers.get("x-goog-generation")) |generation| result.generation = try alloc.dupe(u8, generation);
        if (response.headers.get("Date")) |value| result.server_date = try alloc.dupe(u8, value);
        return result;
    }
};

fn transportResponseAlloc(
    alloc: Allocator,
    status: u16,
    body: []const u8,
    etag: ?[]const u8,
    content_type: ?[]const u8,
    location: ?[]const u8,
) !TransportResponse {
    var result = TransportResponse{
        .status = status,
        .body = try alloc.dupe(u8, body),
    };
    errdefer result.deinit(alloc);
    if (etag) |value| result.etag = try alloc.dupe(u8, value);
    if (content_type) |value| result.content_type = try alloc.dupe(u8, value);
    if (location) |value| result.location = try alloc.dupe(u8, value);
    return result;
}

test "gcs http transport borrows a shared io runtime" {
    const alloc = std.testing.allocator;
    var shared = std.Io.Threaded.init(alloc, .{});
    defer shared.deinit();
    var transport = try HttpxTransport.init(alloc, null, shared.io());
    defer transport.deinit();
    try std.testing.expect(transport.io_impl == null);

    var fallback = try HttpxTransport.init(alloc, null, null);
    defer fallback.deinit();
    try std.testing.expect(fallback.io_impl != null);
    try std.testing.expect(fallback.client.io.userdata == @as(?*anyopaque, @ptrCast(fallback.io_impl.?)));
}

pub const JsonApiClient = struct {
    alloc: Allocator,
    cfg: JsonApiConfig,
    request_ctx: ?*anyopaque,
    request_fn: RequestFn,
    owned_httpx: ?*HttpxTransport,

    fn operationIo(self: *const JsonApiClient) ?std.Io {
        if (self.cfg.io) |io| return io;
        if (self.owned_httpx) |transport| return transport.client.io;
        return null;
    }

    pub fn init(alloc: Allocator, cfg: JsonApiConfig) !JsonApiClient {
        const transport = try alloc.create(HttpxTransport);
        errdefer alloc.destroy(transport);
        const client_config = try @import("storage_tls.zig").forEndpoints("GCS", cfg.http_client_config, &.{ cfg.endpoint, cfg.upload_endpoint });
        transport.* = try HttpxTransport.initConfigured(alloc, cfg.request_timeout_ms, cfg.io, client_config);
        transport.deadline_ns = cfg.request_deadline_ns;
        transport.diagnostics = cfg.diagnostics;
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .request_ctx = transport,
            .request_fn = HttpxTransport.request,
            .owned_httpx = transport,
        };
    }

    /// Configure only while this owned client is quiescent, before dispatch.
    pub fn setDiagnostics(self: *JsonApiClient, observer: ?DiagnosticObserver) void {
        self.cfg.diagnostics = observer;
        if (self.owned_httpx) |transport| transport.diagnostics = observer;
    }

    pub fn initWithRequestFn(
        alloc: Allocator,
        cfg: JsonApiConfig,
        request_ctx: ?*anyopaque,
        request_fn: RequestFn,
    ) JsonApiClient {
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .request_ctx = request_ctx,
            .request_fn = request_fn,
            .owned_httpx = null,
        };
    }

    /// Bound the next operation of a client kept across operations. Requires an
    /// owned transport with no request in flight.
    pub fn rearm(self: *JsonApiClient, timeout_ms: u64, deadline_ns: ?u64, body_allocator: ?Allocator) void {
        self.cfg.request_timeout_ms = timeout_ms;
        self.cfg.request_deadline_ns = deadline_ns;
        const transport = self.owned_httpx.?;
        transport.deadline_ns = deadline_ns;
        transport.client.config.http1_response_body_allocator = body_allocator;
        transport.client.config.timeouts = .{
            .connect_ms = timeout_ms,
            .read_ms = timeout_ms,
            .write_ms = timeout_ms,
            .request_ms = timeout_ms,
        };
    }

    pub fn deinit(self: *JsonApiClient) void {
        if (self.owned_httpx) |transport| {
            transport.deinit();
            self.alloc.destroy(transport);
        }
        self.cfg.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn client(self: *JsonApiClient) client_mod.Client {
        return .{
            .allocator = self.alloc,
            .ptr = self,
            .vtable = if (self.owned_httpx != null) &parallel_vtable else &vtable,
        };
    }

    fn bucketExists(self: *JsonApiClient, bucket: []const u8, opts: types.BucketOptions) !bool {
        const url = try bucketMetadataUrlAlloc(self.alloc, self.cfg, bucket);
        defer self.alloc.free(url);

        var response = try self.performWithResponseLimitAndCancellation(.GET, url, &.{}, null, null, metadata_response_limit, opts.cancellation);
        defer response.deinit(self.alloc);
        return switch (response.status) {
            200 => true,
            404 => false,
            else => mapUnexpectedStatus(response.status),
        };
    }

    fn makeBucket(self: *JsonApiClient, bucket: []const u8, opts: types.BucketOptions) !void {
        const project_id = self.cfg.project_id orelse return error.MissingProjectId;
        const url = try bucketCreateUrlAlloc(self.alloc, self.cfg, project_id);
        defer self.alloc.free(url);

        const payload = try httpx.json.Json.stringify(self.alloc, .{ .name = bucket });
        defer self.alloc.free(payload);

        var response = try self.performWithResponseLimitAndCancellation(.POST, url, &.{}, payload, "application/json", metadata_response_limit, opts.cancellation);
        defer response.deinit(self.alloc);
        switch (response.status) {
            200, 201 => return,
            409 => return,
            else => return mapUnexpectedStatus(response.status),
        }
    }

    /// Atomic JSON API publication against a generation obtained with the
    /// payload. Generation "0" creates only when no live object exists.
    /// ETag If-Match is a read precondition in GCS, not an upload CAS.
    pub fn putObjectAtGeneration(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, generation: []const u8, content_type: []const u8) !void {
        if (generation.len == 0 or generation.len > 20) return error.InvalidArgument;
        for (generation) |digit| if (!std.ascii.isDigit(digit)) return error.InvalidArgument;
        _ = std.fmt.parseInt(u64, generation, 10) catch return error.InvalidArgument;
        const base = try uploadMediaUrlAlloc(alloc, self.cfg, bucket, key, .{});
        defer alloc.free(base);
        const url = try std.fmt.allocPrint(alloc, "{s}&ifGenerationMatch={s}", .{ base, generation });
        defer alloc.free(url);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .POST, url, &.{}, body, content_type, 64 * 1024, null);
        defer response.deinit(alloc);
        return switch (response.status) {
            200, 201 => {},
            304, 412 => error.PreconditionFailed,
            404 => error.FileNotFound,
            else => mapUnexpectedStatus(response.status),
        };
    }

    /// ETags from JSON metadata and media responses can differ. Bind either
    /// representation to a captured generation before conditional publication.
    /// Compatibility verification is bounded; large callers must pass a typed
    /// revision rather than rereading an unbounded existing object.
    fn legacyRevision(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, key: []const u8, expected: []const u8, version: ?[]const u8, cancellation: ?types.CancellationToken) !types.ObjectRevision {
        if (expected.len == 0) return error.InvalidArgument;
        var metadata = try self.statObjectVersion(alloc, bucket, key, version, cancellation);
        defer metadata.deinit(alloc);
        if (!types.sameEntityTag(expected, metadata.etag)) {
            if (metadata.content_length > 64 * 1024) return error.ObjectOperationUnsupported;
            var verified = try self.getObject(alloc, bucket, key, .{ .version_id = metadata.version_id orelse return error.MissingObjectRevision, .if_match_etag = expected, .skip_metadata_probe = true, .max_response_bytes = 64 * 1024, .cancellation = cancellation });
            defer verified.deinit(alloc);
            if (!verified.conditional_etag_verified) return error.ConditionalReadUnsupported;
        }
        return (metadata.writeRevision() orelse return error.MissingObjectRevision).clone(alloc);
    }

    fn putAtRevision(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, revision: types.ObjectRevision, opts: types.PutOptions) !types.PutResult {
        const generation = switch (revision) {
            .generation => |value| value,
            else => return error.ObjectOperationUnsupported,
        };
        try validateGeneration(generation);
        if (opts.if_match_etag != null or opts.if_none_match or opts.guard != null or opts.checksum_sha256_hex != null or opts.checksum_sha256_base64 != null) return error.ObjectOperationUnsupported;
        if (opts.cancellation) |token| try token.check();
        const base = try uploadMediaUrlAlloc(alloc, self.cfg, bucket, key, .{});
        defer alloc.free(base);
        const url = try std.fmt.allocPrint(alloc, "{s}&ifGenerationMatch={s}", .{ base, generation });
        defer alloc.free(url);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .POST, url, &.{}, body, opts.content_type orelse "application/octet-stream", 64 * 1024, opts.cancellation);
        defer response.deinit(alloc);
        switch (response.status) {
            200, 201 => {},
            else => return mapUnexpectedStatus(response.status),
        }
        var metadata = try parseObjectMetadataResponse(alloc, bucket, response.body);
        defer metadata.deinit(alloc);
        if (metadata.version_id == null) return error.MissingObjectRevision;
        return putResultFromMetadata(alloc, metadata);
    }
    fn deleteAtRevision(self: *JsonApiClient, bucket: []const u8, key: []const u8, revision: types.ObjectRevision, opts: types.DeleteOptions) !void {
        const generation = switch (revision) {
            .generation => |value| value,
            else => return error.ObjectOperationUnsupported,
        };
        try validateGeneration(generation);
        if (opts.cancellation) |token| try token.check();
        const base = try objectMetadataUrlWithGenerationAlloc(self.alloc, self.cfg, bucket, key, opts.version_id);
        defer self.alloc.free(base);
        const url = try std.fmt.allocPrint(self.alloc, "{s}{s}ifGenerationMatch={s}", .{ base, if (opts.version_id != null) "&" else "?", generation });
        defer self.alloc.free(url);
        var response = try self.performWithResponseLimitAndCancellation(.DELETE, url, &.{}, null, null, 64 * 1024, opts.cancellation);
        defer response.deinit(self.alloc);
        switch (response.status) {
            200, 204 => {},
            404 => return error.FileNotFound,
            else => return mapUnexpectedStatus(response.status),
        }
    }
    fn validateGeneration(value: []const u8) !void {
        if (value.len == 0 or value.len > 20) return error.InvalidArgument;
        for (value) |digit| if (!std.ascii.isDigit(digit)) return error.InvalidArgument;
        if ((std.fmt.parseInt(u64, value, 10) catch return error.InvalidArgument) == 0) return error.InvalidArgument;
    }

    fn putObject(
        self: *JsonApiClient,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        opts: types.PutOptions,
    ) !types.PutResult {
        if (opts.cancellation) |token| try token.check();
        // Compatibility for ETag callers: bind a verified ETag to its captured
        // generation, then let GCS atomically enforce that generation. The
        // typed revision path avoids this additional metadata request.
        if (opts.if_match_etag) |expected| {
            if (opts.if_none_match) return error.InvalidArgument;
            var revision = try self.legacyRevision(alloc, bucket, key, expected, null, opts.cancellation);
            defer revision.deinit(alloc);
            var conditional = opts;
            conditional.if_match_etag = null;
            return self.putAtRevision(alloc, bucket, key, body, revision, conditional);
        }
        if (opts.checksum_sha256_hex) |checksum| {
            if (body.len != 0) return try self.putObjectWithSha256Metadata(alloc, bucket, key, body, opts, checksum);
        }
        const url = try uploadMediaUrlAlloc(alloc, self.cfg, bucket, key, opts);
        defer alloc.free(url);

        var headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer headers.deinit(alloc);
        try appendConditionalHeaders(alloc, &headers, opts.if_match_etag, opts.if_none_match);

        // Replaying a create-only POST cannot replace a committed object.
        // An ambiguous success becomes a 412 on retry; return that conflict
        // so the content-addressed artifact caller can authenticate the winner.
        var response = try self.performWithReplaySafetyAlloc(
            alloc,
            .POST,
            url,
            headers.items,
            body,
            opts.content_type orelse "application/octet-stream",
            metadata_response_limit,
            opts.cancellation,
            opts.if_none_match,
        );
        defer response.deinit(alloc);

        switch (response.status) {
            200, 201 => {},
            304, 412 => return error.PreconditionFailed,
            404 => return error.FileNotFound,
            else => return mapUnexpectedStatus(response.status),
        }

        var metadata = try parseObjectMetadataResponse(alloc, bucket, response.body);
        defer metadata.deinit(alloc);
        return putResultFromMetadata(alloc, metadata);
    }

    // Location is a continuation of the upload, never a new transport
    // policy decision. Validate before arming even the cleanup request.
    fn resumableSessionUrl(initial: []const u8, location: ?[]const u8) ![]const u8 {
        const url = location orelse return error.MissingResumableUploadLocation;
        if (std.ascii.startsWithIgnoreCase(initial, "https://") and
            !std.ascii.startsWithIgnoreCase(url, "https://")) return error.TlsKeyExchangePolicyMismatch;
        // Chunk writes and cancellation reuse the original authorization.
        // Bind both to the upload origin, even when a different host would
        // satisfy the same TLS minimum. Keep the opaque session query intact.
        const source = std.Uri.parse(initial) catch return error.InvalidArgument;
        const session = std.Uri.parse(url) catch return error.InvalidArgument;
        const https = std.ascii.eqlIgnoreCase(source.scheme, "https");
        const default_port: u16 = if (https) 443 else 80;
        if ((!https and !std.ascii.eqlIgnoreCase(source.scheme, "http")) or
            !std.ascii.eqlIgnoreCase(source.scheme, session.scheme) or
            session.user != null or session.password != null or session.fragment != null or
            source.port orelse default_port != session.port orelse default_port or
            !std.ascii.eqlIgnoreCase((source.host orelse return error.InvalidArgument).percent_encoded, (session.host orelse return error.InvalidArgument).percent_encoded))
            return error.InvalidArgument;
        return url;
    }

    fn putObjectWithSha256Metadata(
        self: *JsonApiClient,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        opts: types.PutOptions,
        checksum: []const u8,
    ) !types.PutResult {
        try validateSha256Hex(checksum);
        const initiate_url = try uploadResumableUrlAlloc(alloc, self.cfg, bucket, key, opts);
        defer alloc.free(initiate_url);
        const size_text = try std.fmt.allocPrint(alloc, "{d}", .{body.len});
        defer alloc.free(size_text);
        const content_type = opts.content_type orelse "application/octet-stream";
        const initiate_headers = [_]HeaderPair{
            .{ "X-Upload-Content-Length", size_text },
            .{ "X-Upload-Content-Type", content_type },
        };
        const metadata_payload = try uploadMetadataPayloadAlloc(alloc, content_type, checksum);
        defer alloc.free(metadata_payload);
        var initiated = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .POST,
            initiate_url,
            &initiate_headers,
            metadata_payload,
            "application/json",
            metadata_response_limit,
            opts.cancellation,
        );
        defer initiated.deinit(alloc);
        switch (initiated.status) {
            200, 201 => {},
            304, 412 => return error.PreconditionFailed,
            404 => return error.FileNotFound,
            else => return mapUnexpectedStatus(initiated.status),
        }
        const session_url = try resumableSessionUrl(initiate_url, initiated.location);
        var completed = false;
        defer if (!completed) {
            var cleanup_deadline: ?transfer.CleanupDeadline = if (self.operationIo()) |cleanup_io|
                transfer.CleanupDeadline.init(cleanup_io)
            else
                null;
            self.cancelResumableUpload(
                session_url,
                if (cleanup_deadline) |*deadline| deadline.token() else null,
            ) catch {};
        };
        const content_range = try std.fmt.allocPrint(alloc, "bytes 0-{d}/{d}", .{ body.len - 1, body.len });
        defer alloc.free(content_range);
        const upload_headers = [_]HeaderPair{.{ "Content-Range", content_range }};
        var response = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .PUT,
            session_url,
            &upload_headers,
            body,
            content_type,
            metadata_response_limit,
            opts.cancellation,
        );
        defer response.deinit(alloc);
        if (response.status != 200 and response.status != 201) return mapUnexpectedStatus(response.status);
        var metadata = try parseObjectMetadataResponse(alloc, bucket, response.body);
        defer metadata.deinit(alloc);
        completed = true;
        return putResultFromMetadata(alloc, metadata);
    }

    fn putSourceWithThreshold(
        self: *JsonApiClient,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        source: types.UploadSource,
        opts: types.PutOptions,
        resumable_threshold: u64,
    ) !types.PutResult {
        if (opts.cancellation) |token| try token.check();
        if (source.size <= resumable_threshold) {
            const body = try alloc.alloc(u8, @intCast(source.size));
            defer alloc.free(body);
            defer std.crypto.secureZero(u8, body);
            try source.readExact(0, body, opts.cancellation);
            try source.verifyEnd(opts.cancellation);
            return try self.putObject(alloc, bucket, key, body, opts);
        }
        if (opts.if_match_etag != null) return error.ConditionalResumableUploadUnsupported;
        const required_chunk_bytes = ((source.size - 1) / resumable_upload_target_chunks) + 1;
        const aligned_chunk_bytes = std.mem.alignForward(u64, required_chunk_bytes, resumable_upload_chunk_alignment);
        const chunk_bytes = @max(resumable_upload_min_chunk_bytes, aligned_chunk_bytes);
        if (chunk_bytes > resumable_upload_max_chunk_bytes) return error.ObjectTooLarge;

        const initiate_url = try uploadResumableUrlAlloc(alloc, self.cfg, bucket, key, opts);
        defer alloc.free(initiate_url);
        const size_text = try std.fmt.allocPrint(alloc, "{d}", .{source.size});
        defer alloc.free(size_text);
        const upload_type = opts.content_type orelse "application/octet-stream";
        const initiate_headers = [_]HeaderPair{
            .{ "X-Upload-Content-Length", size_text },
            .{ "X-Upload-Content-Type", upload_type },
        };
        if (opts.checksum_sha256_hex) |checksum| try validateSha256Hex(checksum);
        const metadata_payload = try uploadMetadataPayloadAlloc(alloc, upload_type, opts.checksum_sha256_hex);
        defer alloc.free(metadata_payload);
        var initiated = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .POST,
            initiate_url,
            &initiate_headers,
            metadata_payload,
            "application/json",
            metadata_response_limit,
            opts.cancellation,
        );
        defer initiated.deinit(alloc);
        if (initiated.status != 200 and initiated.status != 201) return mapUnexpectedStatus(initiated.status);
        const session_url = try resumableSessionUrl(initiate_url, initiated.location);

        var completed = false;
        defer if (!completed) {
            var cleanup_deadline: ?transfer.CleanupDeadline = if (self.operationIo()) |cleanup_io|
                transfer.CleanupDeadline.init(cleanup_io)
            else
                null;
            self.cancelResumableUpload(
                session_url,
                if (cleanup_deadline) |*deadline| deadline.token() else null,
            ) catch {};
        };
        const buffer = try alloc.alloc(u8, @intCast(chunk_bytes));
        defer alloc.free(buffer);
        defer std.crypto.secureZero(u8, buffer);
        var offset: u64 = 0;
        var final_response: ?TransportResponse = null;
        defer if (final_response) |*response| response.deinit(alloc);
        while (offset < source.size) {
            if (opts.cancellation) |token| try token.check();
            const wanted: usize = @intCast(@min(source.size - offset, buffer.len));
            try source.readExact(offset, buffer[0..wanted], opts.cancellation);
            if (offset + wanted == source.size) {
                try source.verifyEnd(opts.cancellation);
            } else try source.validate(source.ptr);
            const last = offset + wanted - 1;
            const content_range = try std.fmt.allocPrint(alloc, "bytes {d}-{d}/{d}", .{ offset, last, source.size });
            defer alloc.free(content_range);
            const headers = [_]HeaderPair{.{ "Content-Range", content_range }};
            var response = try self.performWithResponseLimitAndCancellationAlloc(
                alloc,
                .PUT,
                session_url,
                &headers,
                buffer[0..wanted],
                upload_type,
                metadata_response_limit,
                opts.cancellation,
            );
            if (offset + wanted < source.size) {
                defer response.deinit(alloc);
                if (response.status != 308) return mapUnexpectedStatus(response.status);
            } else {
                if (response.status != 200 and response.status != 201) {
                    defer response.deinit(alloc);
                    return mapUnexpectedStatus(response.status);
                }
                final_response = response;
            }
            offset += wanted;
        }

        const response = &final_response.?;
        var metadata = try parseObjectMetadataResponse(alloc, bucket, response.body);
        defer metadata.deinit(alloc);
        completed = true;
        return putResultFromMetadata(alloc, metadata);
    }

    fn cancelResumableUpload(
        self: *JsonApiClient,
        session_url: []const u8,
        cancellation: ?types.CancellationToken,
    ) !void {
        var response = try self.performWithResponseLimitAndCancellation(
            .DELETE,
            session_url,
            &.{},
            null,
            null,
            metadata_response_limit,
            cancellation,
        );
        defer response.deinit(self.alloc);
        if (response.status != 200 and response.status != 204 and response.status != 404 and response.status != 499)
            return mapUnexpectedStatus(response.status);
    }

    /// A successful status alone does not establish that a compatible
    /// endpoint honored If-Match. Compare the media tag first. If the JSON
    /// representation differs, it must describe this exact object generation.
    fn verifyReadTag(
        self: *JsonApiClient,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        opts: types.GetOptions,
        meta: *const types.ObjectMetadata,
        response: *const TransportResponse,
        expected: []const u8,
    ) !void {
        if (types.sameEntityTag(expected, response.etag)) return;

        const generation = opts.version_id orelse meta.version_id orelse response.generation orelse return error.PreconditionFailed;
        validateGeneration(generation) catch return error.PreconditionFailed;
        // Normally the initial metadata lookup already supplied the JSON
        // tag. On the direct path, only an ambiguous response needs another
        // request. Never consult the current head to verify a past range.
        var captured: ?types.ObjectMetadata = null;
        defer if (captured) |*value| value.deinit(alloc);
        if (meta.version_id == null) {
            if (opts.cancellation) |token| try token.check();
            captured = self.statObjectVersion(alloc, bucket, key, generation, opts.cancellation) catch |err| switch (err) {
                error.FileNotFound => return error.PreconditionFailed,
                else => return err,
            };
        }
        const evidence = if (captured) |*value| value else meta;
        if (!types.sameEntityTag(expected, evidence.etag)) return error.PreconditionFailed;
    }

    fn getObject(
        self: *JsonApiClient,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        opts: types.GetOptions,
    ) !types.GetResult {
        if (opts.part_number) |part_number| {
            if (part_number != 1) return error.InvalidPartNumber;
        }

        var meta = if (opts.skip_metadata_probe) blk: {
            const owned_bucket = try alloc.dupe(u8, bucket);
            errdefer alloc.free(owned_bucket);
            const owned_key = try alloc.dupe(u8, key);
            break :blk types.ObjectMetadata{
                .revision_kind = .generation,
                .bucket = owned_bucket,
                .key = owned_key,
                .content_length = 0,
            };
        } else try self.statObjectVersion(alloc, bucket, key, opts.version_id, opts.cancellation);
        errdefer meta.deinit(alloc);

        const effective_generation: ?[]const u8 = if (opts.version_id) |value|
            value
        else if (!opts.skip_metadata_probe)
            meta.version_id
        else
            null;
        const url = try objectMediaUrlWithGenerationAlloc(alloc, self.cfg, bucket, key, effective_generation);
        defer alloc.free(url);

        var headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer headers.deinit(alloc);
        const effective_if_match: ?[]const u8 = if (opts.if_match_etag) |value|
            value
        else if (!opts.skip_metadata_probe and effective_generation == null)
            meta.etag
        else
            null;
        try appendConditionalHeaders(alloc, &headers, effective_if_match, false);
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

        var response = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .GET,
            url,
            headers.items,
            null,
            null,
            opts.max_response_bytes,
            opts.cancellation,
        );
        errdefer response.deinit(alloc);

        switch (response.status) {
            200, 206 => {},
            304, 412 => return error.PreconditionFailed,
            404 => return error.FileNotFound,
            416 => return error.InvalidRange,
            else => return mapUnexpectedStatus(response.status),
        }

        if (response.generation) |actual| if (effective_generation) |expected| {
            if (!std.mem.eql(u8, actual, expected)) return error.PreconditionFailed;
        };
        if (effective_if_match) |expected| try self.verifyReadTag(alloc, bucket, key, opts, &meta, &response, expected);
        meta.content_length = @intCast(response.body.len);
        if (opts.skip_metadata_probe) {
            if (response.etag) |value| meta.etag = try alloc.dupe(u8, value);
            if (response.generation) |value| {
                meta.version_id = try alloc.dupe(u8, value);
            } else if (opts.version_id) |value| {
                // The generation-qualified URL selects exactly this immutable
                // version even when the media response omits its generation.
                meta.version_id = try alloc.dupe(u8, value);
            }
        }
        if (response.content_type) |value| {
            const replacement = try alloc.dupe(u8, value);
            if (meta.content_type) |current| alloc.free(current);
            meta.content_type = replacement;
        }

        const body = response.body;
        response.body = &.{};
        const response_etag_strong = types.isStrongEtag(response.etag);
        const response_status = response.status;
        const response_range = response.content_range;
        response.deinit(alloc);

        return .{
            .conditional_etag_verified = opts.if_match_etag != null,
            .body = body,
            .metadata = meta,
            .response_status = response_status,
            .response_etag_strong = response_etag_strong,
            .response_range = response_range,
        };
    }

    fn getObjectAttributes(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectAttributes {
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

    fn statObject(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectMetadata {
        return self.statObjectVersion(alloc, bucket, key, null, null);
    }

    fn statObjectWithOptions(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        return self.statObjectVersion(alloc, bucket, key, opts.version_id, opts.cancellation);
    }

    fn statObjectVersion(
        self: *JsonApiClient,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        generation: ?[]const u8,
        cancellation: ?types.CancellationToken,
    ) !types.ObjectMetadata {
        const url = try objectMetadataUrlWithGenerationAlloc(alloc, self.cfg, bucket, key, generation);
        defer alloc.free(url);

        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .GET, url, &.{}, null, null, metadata_response_limit, cancellation);
        defer response.deinit(alloc);

        switch (response.status) {
            200 => {
                // A probe may authorize a later range, publication or delete.
                // Validate its identity here, before any caller can consume it.
                var metadata = try parseObjectMetadataResponse(alloc, bucket, response.body);
                errdefer metadata.deinit(alloc);
                if (!std.mem.eql(u8, metadata.bucket, bucket) or !std.mem.eql(u8, metadata.key, key)) return error.PreconditionFailed;
                if (generation) |expected| {
                    if (!std.mem.eql(u8, metadata.version_id orelse return error.PreconditionFailed, expected)) return error.PreconditionFailed;
                }
                return metadata;
            },
            404 => return error.FileNotFound,
            else => return mapUnexpectedStatus(response.status),
        }
    }

    fn deleteObject(self: *JsonApiClient, bucket: []const u8, key: []const u8, opts: types.DeleteOptions) !void {
        if (opts.if_match_etag) |expected| {
            var revision = try self.legacyRevision(self.alloc, bucket, key, expected, opts.version_id, opts.cancellation);
            defer revision.deinit(self.alloc);
            var conditional = opts;
            conditional.if_match_etag = null;
            return self.deleteAtRevision(bucket, key, revision, conditional);
        }
        const url = try objectMetadataUrlWithGenerationAlloc(self.alloc, self.cfg, bucket, key, opts.version_id);
        defer self.alloc.free(url);

        var headers = std.ArrayListUnmanaged(HeaderPair).empty;
        defer headers.deinit(self.alloc);
        try appendConditionalHeaders(self.alloc, &headers, opts.if_match_etag, false);

        var response = try self.performWithResponseLimitAndCancellation(
            .DELETE,
            url,
            headers.items,
            null,
            null,
            metadata_response_limit,
            opts.cancellation,
        );
        defer response.deinit(self.alloc);

        switch (response.status) {
            200, 204 => return,
            404 => return error.FileNotFound,
            304, 412 => return error.PreconditionFailed,
            else => return mapUnexpectedStatus(response.status),
        }
    }

    fn listObjects(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, opts: types.ListOptions) !types.ListResult {
        const url = try objectListUrlAlloc(alloc, self.cfg, bucket, opts);
        defer alloc.free(url);

        var response = try self.performWithResponseLimitAndCancellationAlloc(
            alloc,
            .GET,
            url,
            &.{},
            null,
            null,
            listing_response_limit,
            opts.cancellation,
        );
        defer response.deinit(alloc);

        switch (response.status) {
            200 => {
                var result = try parseListResponse(alloc, response.body);
                errdefer result.deinit(alloc);
                // GCS JSON API's `startOffset` is inclusive, while the shared
                // object-store contract deliberately models S3's exclusive
                // `start-after`. Normalize the first GCS page here so callers
                // cannot repeat a cursor forever. Page tokens are already
                // exclusive and must not be filtered against start_after.
                if (opts.start_after != null and opts.continuation_token == null) {
                    try enforceExclusiveStartAfter(alloc, &result, opts.start_after.?);
                }
                return result;
            },
            404 => return .{
                .entries = try alloc.alloc(types.ListEntry, 0),
                .common_prefixes = try alloc.alloc([]u8, 0),
            },
            else => return mapUnexpectedStatus(response.status),
        }
    }

    fn listObjectVersions(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, opts: types.ListObjectVersionsOptions) !types.ListObjectVersionsResult {
        if (opts.key_marker != null or opts.version_id_marker != null) return error.InvalidVersionPagination;
        const base = try objectListUrlAlloc(alloc, self.cfg, bucket, .{ .prefix = opts.prefix, .recursive = true, .max_keys = opts.max_keys, .continuation_token = opts.continuation_token });
        defer alloc.free(base);
        const url = try std.fmt.allocPrint(alloc, "{s}&versions=true", .{base});
        defer alloc.free(url);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .GET, url, &.{}, null, null, 8 * 1024 * 1024, opts.cancellation);
        defer response.deinit(alloc);
        if (response.status == 404) return .{ .entries = try alloc.alloc(types.ObjectVersionEntry, 0), .is_truncated = false };
        if (response.status != 200) return mapUnexpectedStatus(response.status);
        return parseVersionList(alloc, response.body);
    }
    /// The cursor's first byte is the listing phase: every generation, then the
    /// objects held by soft delete, which cannot share one request.
    fn listStoredCopies(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, opts: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
        const token = opts.continuation_token orelse "v";
        if (token.len == 0 or (token[0] != 'v' and token[0] != 's')) return error.InvalidContinuationToken;
        const soft_deleted = token[0] == 's';
        const base = try objectListUrlWithFieldsAlloc(alloc, self.cfg, bucket, .{ .prefix = opts.prefix, .recursive = true, .max_keys = opts.max_keys, .continuation_token = if (token.len > 1) token[1..] else null }, "items(name,generation,hardDeleteTime),nextPageToken");
        defer alloc.free(base);
        const url = try std.fmt.allocPrint(alloc, "{s}&{s}=true", .{ base, if (soft_deleted) "softDeleted" else "versions" });
        defer alloc.free(url);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .GET, url, &.{}, null, null, 8 * 1024 * 1024, opts.cancellation);
        defer response.deinit(alloc);
        // Buckets without a soft-delete policy reject the parameter.
        if (soft_deleted and token.len == 1 and response.status == 400) return .{ .entries = try alloc.alloc(types.StoredCopy, 0), .soft_delete = .unavailable };
        if (response.status == 404) return error.FileNotFound;
        if (response.status != 200) return mapUnexpectedStatus(response.status);
        return parseStoredCopies(alloc, response.body, token[0]);
    }
    fn erasedListStoredCopies(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return self.listStoredCopies(alloc, bucket, opts);
    }
    fn erasedListObjectVersions(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: types.ListObjectVersionsOptions) !types.ListObjectVersionsResult {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return self.listObjectVersions(alloc, bucket, opts);
    }
    fn perform(
        self: *JsonApiClient,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
    ) !TransportResponse {
        return try self.performWithResponseLimit(method, url, headers, body, content_type, null);
    }

    fn performWithResponseLimit(
        self: *JsonApiClient,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
    ) !TransportResponse {
        return try self.performWithResponseLimitAndCancellation(method, url, headers, body, content_type, max_response_size, null);
    }

    fn performWithResponseLimitAndCancellation(
        self: *JsonApiClient,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
        cancellation: ?types.CancellationToken,
    ) !TransportResponse {
        return self.performWithResponseLimitAndCancellationAlloc(self.alloc, method, url, headers, body, content_type, max_response_size, cancellation);
    }

    fn performWithResponseLimitAndCancellationAlloc(
        self: *JsonApiClient,
        alloc: Allocator,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
        cancellation: ?types.CancellationToken,
    ) !TransportResponse {
        return self.performWithReplaySafetyAlloc(alloc, method, url, headers, body, content_type, max_response_size, cancellation, false);
    }

    fn performWithReplaySafetyAlloc(
        self: *JsonApiClient,
        alloc: Allocator,
        method: HttpMethod,
        url: []const u8,
        headers: []const HeaderPair,
        body: ?[]const u8,
        content_type: ?[]const u8,
        max_response_size: ?usize,
        cancellation: ?types.CancellationToken,
        replay_safe: bool,
    ) !TransportResponse {
        if (cancellation) |token| try token.check();
        var merged = std.ArrayListUnmanaged(HeaderPair).empty;
        defer merged.deinit(alloc);
        try merged.appendSlice(alloc, headers);

        const control = google_auth.RequestControl{
            .deadline_ns = self.cfg.request_deadline_ns orelse if (self.cfg.request_timeout_ms) |ms|
                (if (ms == 0) null else platform.time.monotonicNs() +| (ms *| std.time.ns_per_ms))
            else
                null,
            .cancellation = if (cancellation) |token| httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null,
        };
        try control.check();
        const auth_value = self.cfg.auth.authorizationValueAlloc(alloc, control) catch |err|
            return if (err == error.Cancelled) error.Canceled else err;
        defer if (auth_value) |value| freeSensitive(alloc, value);
        try control.check();
        if (auth_value) |value| try merged.append(alloc, .{ "Authorization", value });

        return try self.request_fn(
            self.request_ctx,
            alloc,
            method,
            url,
            merged.items,
            body,
            content_type,
            max_response_size,
            cancellation,
            .{ .replay_safe = replay_safe, .deadline_ns = control.deadline_ns },
        );
    }

    fn versionRetention(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, key: []const u8, generation: []const u8, cancellation: ?types.CancellationToken) !?types.VersionRetention {
        const number = std.fmt.parseUnsigned(u64, generation, 10) catch return null;
        if (number == 0) return null;
        const url = try objectMetadataUrlWithGenerationAlloc(alloc, self.cfg, bucket, key, generation);
        defer alloc.free(url);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .GET, url, &.{}, null, null, 64 * 1024, cancellation);
        defer response.deinit(alloc);
        if (response.status != 200) return null;
        return parseVersionRetention(alloc, response.body, response.server_date, generation, key);
    }
    fn providerTime(self: *JsonApiClient, alloc: Allocator, bucket: []const u8, cancellation: ?types.CancellationToken) !?u64 {
        const escaped_bucket = try percentEncodeAlloc(alloc, bucket);
        defer alloc.free(escaped_bucket);
        const url = try std.fmt.allocPrint(alloc, "{s}/b/{s}?fields=id", .{ self.cfg.endpoint, escaped_bucket });
        defer alloc.free(url);
        var response = try self.performWithResponseLimitAndCancellationAlloc(alloc, .GET, url, &.{}, null, null, 64 * 1024, cancellation);
        defer response.deinit(alloc);
        if (response.status != 200) return null;
        return @import("retention_time.zig").providerDateUpperBound(response.server_date orelse return null);
    }
    fn erasedVersionRetention(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, generation: []const u8, token: ?types.CancellationToken) !?types.VersionRetention {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return self.versionRetention(alloc, bucket, key, generation, token);
    }
    fn erasedProviderTime(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, token: ?types.CancellationToken) !?u64 {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return self.providerTime(alloc, bucket, token);
    }

    fn erasedRequestIo(raw: *anyopaque) ?std.Io {
        const self: *JsonApiClient = @ptrCast(@alignCast(raw));
        return self.operationIo();
    }

    const parallel_vtable: client_mod.Client.VTable = blk: {
        var result = vtable;
        result.supports_concurrent_requests = true;
        result.request_io = erasedRequestIo;
        break :blk result;
    };
    const vtable: client_mod.Client.VTable = .{
        .put_at_revision = erasedPutAtRevision,
        .delete_at_revision = erasedDeleteAtRevision,
        // Bucket/Object Retention protects generations, not live names.
        // Artifact references must pin generations before this provider can
        // supply immutable-name closure evidence (including after toggling
        // bucket versioning). Keep complete audits authoritative meanwhile.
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
        .list_stored_copies = erasedListStoredCopies,
    };

    fn erasedDeinit(_: Allocator, ptr: *anyopaque) void {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        self.deinit();
    }

    fn erasedBucketExists(ptr: *anyopaque, bucket: []const u8, opts: types.BucketOptions) !bool {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return try self.bucketExists(bucket, opts);
    }

    fn erasedMakeBucket(ptr: *anyopaque, bucket: []const u8, opts: types.BucketOptions) !void {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        try self.makeBucket(bucket, opts);
    }

    fn erasedPutAtRevision(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, revision: types.ObjectRevision, opts: types.PutOptions) !types.PutResult {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return self.putAtRevision(alloc, bucket, key, body, revision, opts);
    }
    fn erasedDeleteAtRevision(ptr: *anyopaque, bucket: []const u8, key: []const u8, revision: types.ObjectRevision, opts: types.DeleteOptions) !void {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return self.deleteAtRevision(bucket, key, revision, opts);
    }

    fn erasedPutObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, body: []const u8, opts: types.PutOptions) !types.PutResult {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return try self.putObject(alloc, bucket, key, body, opts);
    }

    fn erasedPutSource(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, source: types.UploadSource, opts: types.PutOptions) !types.PutResult {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return self.putSourceWithThreshold(alloc, bucket, key, source, opts, resumable_upload_threshold);
    }

    fn erasedGetObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.GetOptions) !types.GetResult {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return try self.getObject(alloc, bucket, key, opts);
    }

    fn erasedGetObjectAttributes(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectAttributes {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return try self.getObjectAttributes(alloc, bucket, key);
    }

    fn erasedStatObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !types.ObjectMetadata {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return try self.statObject(alloc, bucket, key);
    }

    fn erasedStatObjectWithOptions(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return try self.statObjectWithOptions(alloc, bucket, key, opts);
    }

    fn erasedDeleteObject(ptr: *anyopaque, bucket: []const u8, key: []const u8, opts: types.DeleteOptions) !void {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        try self.deleteObject(bucket, key, opts);
    }

    fn erasedListObjects(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: types.ListOptions) !types.ListResult {
        const self: *JsonApiClient = @ptrCast(@alignCast(ptr));
        return try self.listObjects(alloc, bucket, opts);
    }
};

pub fn s3CompatibleConfigAlloc(
    alloc: Allocator,
    bucket: []const u8,
    access_key_id: []const u8,
    secret_access_key: []const u8,
    session_token: ?[]const u8,
) !Config {
    return .{
        .transport = .s3_compatible,
        .bucket = try alloc.dupe(u8, bucket),
        .s3_config = .{
            .credentials = .{
                .endpoint = try alloc.dupe(u8, "storage.googleapis.com"),
                .use_ssl = true,
                .access_key_id = try alloc.dupe(u8, access_key_id),
                .secret_access_key = try alloc.dupe(u8, secret_access_key),
                .session_token = if (session_token) |value| try alloc.dupe(u8, value) else null,
                .region = try alloc.dupe(u8, "auto"),
            },
            .addressing_style = .path,
        },
    };
}

fn enforceExclusiveStartAfter(alloc: Allocator, result: *types.ListResult, start_after: []const u8) !void {
    var entry_count: usize = 0;
    for (result.entries) |entry| {
        if (std.mem.order(u8, entry.key, start_after) == .gt) entry_count += 1;
    }
    var prefix_count: usize = 0;
    for (result.common_prefixes) |prefix| {
        if (std.mem.order(u8, prefix, start_after) == .gt) prefix_count += 1;
    }

    const entries = try alloc.alloc(types.ListEntry, entry_count);
    errdefer alloc.free(entries);
    const prefixes = try alloc.alloc([]u8, prefix_count);
    errdefer alloc.free(prefixes);

    var entry_index: usize = 0;
    for (result.entries) |*entry| {
        if (std.mem.order(u8, entry.key, start_after) == .gt) {
            entries[entry_index] = entry.*;
            entry_index += 1;
        } else {
            entry.deinit(alloc);
        }
    }
    alloc.free(result.entries);
    result.entries = entries;

    var prefix_index: usize = 0;
    for (result.common_prefixes) |prefix| {
        if (std.mem.order(u8, prefix, start_after) == .gt) {
            prefixes[prefix_index] = prefix;
            prefix_index += 1;
        } else {
            alloc.free(prefix);
        }
    }
    alloc.free(result.common_prefixes);
    result.common_prefixes = prefixes;
}

pub fn jsonApiConfigAlloc(alloc: Allocator, bucket: []const u8) !Config {
    const owned_bucket = try alloc.dupe(u8, bucket);
    errdefer alloc.free(owned_bucket);
    const api = try jsonApiClientConfigAlloc(alloc);
    return .{ .transport = .json_api, .bucket = owned_bucket, .json_api = api };
}

pub fn jsonApiClientConfigAlloc(alloc: Allocator) !JsonApiConfig {
    const endpoint = try alloc.dupe(u8, "https://storage.googleapis.com/storage/v1");
    errdefer alloc.free(endpoint);
    return .{
        .endpoint = endpoint,
        .upload_endpoint = try alloc.dupe(u8, "https://storage.googleapis.com/upload/storage/v1"),
        .auth = .none,
    };
}

pub fn jsonApiClientConfigWithBearerTokenAlloc(
    alloc: Allocator,
    bearer_token: []const u8,
    project_id: ?[]const u8,
) !JsonApiConfig {
    var cfg = try jsonApiClientConfigAlloc(alloc);
    errdefer cfg.deinit(alloc);
    // Finish fallible construction before publishing a tagged-union payload.
    // Error cleanup must only observe fully initialized owned credentials.
    const owned_token = try alloc.dupe(u8, bearer_token);
    cfg.auth = .{ .bearer_token = owned_token };
    if (project_id) |value| {
        const owned = try alloc.dupe(u8, value);
        cfg.project_id = owned;
    }
    return cfg;
}

/// Shared authentication/transport construction for every GCS connection user.
pub fn clientConfigForCredentialsAlloc(
    alloc: Allocator,
    credentials: Credentials,
    project_id: ?[]const u8,
    endpoint_override: ?[]const u8,
    upload_endpoint: ?[]const u8,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !JsonApiConfig {
    var cfg = switch (credentials.source) {
        .default => try jsonApiClientConfigFromEnvWithAuthoritiesAlloc(
            alloc,
            credentials.scope,
            network_io,
            filesystem_io,
        ),
        .bearer_token => try jsonApiClientConfigWithBearerTokenAlloc(
            alloc,
            credentials.bearer_token orelse return error.InvalidConnectionCredentials,
            project_id,
        ),
        .service_account => blk: {
            var account = if (credentials.service_account_json) |raw|
                try google_auth.parseServiceAccountJsonAlloc(alloc, raw)
            else
                try google_auth.serviceAccountFromFileAllocWithIo(alloc, credentials.credentials_path orelse return error.InvalidConnectionCredentials, filesystem_io);
            var account_owned = true;
            errdefer if (account_owned) account.deinit(alloc);
            const account_project_id = if (account.project_id) |value| try alloc.dupe(u8, value) else null;
            defer if (account_project_id) |value| alloc.free(value);
            var auth_cfg = try google_auth.configFromServiceAccountAlloc(
                alloc,
                account,
                credentials.scope orelse google_auth.default_scope,
            );
            account_owned = false;
            var auth_owned = true;
            errdefer if (auth_owned) auth_cfg.deinit(alloc);
            const source = try alloc.create(google_auth.CachedTokenSource);
            var source_allocation_owned = true;
            errdefer if (source_allocation_owned) alloc.destroy(source);
            source.* = try google_auth.CachedTokenSource.initWithAuthorities(
                alloc,
                auth_cfg,
                network_io,
                filesystem_io,
            );
            auth_owned = false;
            source.shareToken();
            var source_owned = true;
            errdefer if (source_owned) source.deinit();
            var value = try jsonApiClientConfigAlloc(alloc);
            value.auth = .{ .google_token_source = source };
            source_owned = false;
            source_allocation_owned = false;
            errdefer value.deinit(alloc);
            if (project_id orelse account_project_id) |selected_project_id| {
                const owned = try alloc.dupe(u8, selected_project_id);
                value.project_id = owned;
            }
            break :blk value;
        },
    };
    errdefer cfg.deinit(alloc);
    cfg.io = network_io;
    if (endpoint_override) |endpoint| {
        const owned = try alloc.dupe(u8, endpoint);
        alloc.free(cfg.endpoint);
        cfg.endpoint = owned;
    }
    if (upload_endpoint) |endpoint| {
        const owned = try alloc.dupe(u8, endpoint);
        alloc.free(cfg.upload_endpoint);
        cfg.upload_endpoint = owned;
    }
    if (project_id) |configured_project_id| {
        const owned = try alloc.dupe(u8, configured_project_id);
        if (cfg.project_id) |previous| alloc.free(previous);
        cfg.project_id = owned;
    }
    return cfg;
}

pub fn jsonApiClientConfigFromEnvAlloc(alloc: Allocator) !JsonApiConfig {
    return try jsonApiClientConfigFromEnvWithAuthoritiesAlloc(alloc, null, null, null);
}

pub fn jsonApiClientConfigFromEnvWithScopeAlloc(alloc: Allocator, configured_scope: ?[]const u8) !JsonApiConfig {
    return try jsonApiClientConfigFromEnvWithAuthoritiesAlloc(alloc, configured_scope, null, null);
}

/// Build ADC-backed JSON API configuration with distinct long-lived network
/// and local credential-file authorities. Supplying them prevents the auth
/// source and object client from allocating private threaded runtimes.
pub fn jsonApiClientConfigFromEnvWithAuthoritiesAlloc(
    alloc: Allocator,
    configured_scope: ?[]const u8,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !JsonApiConfig {
    var cfg = try jsonApiClientConfigAlloc(alloc);
    errdefer cfg.deinit(alloc);
    cfg.io = network_io;

    if ((try envOwned(alloc, "GCS_BEARER_TOKEN")) orelse (try envOwned(alloc, "GOOGLE_OAUTH_ACCESS_TOKEN"))) |token| {
        defer alloc.free(token);
        const owned_token = try alloc.dupe(u8, token);
        cfg.auth = .{ .bearer_token = owned_token };
    } else {
        const scope = if (configured_scope) |value|
            try alloc.dupe(u8, value)
        else
            (try envOwned(alloc, "GCS_OAUTH_SCOPE")) orelse try alloc.dupe(u8, google_auth.default_scope);
        defer alloc.free(scope);
        const source = try google_auth.tokenSourceFromEnvWithAuthoritiesAlloc(
            alloc,
            scope,
            network_io,
            filesystem_io,
        );
        source.shareToken();
        cfg.auth = .{ .google_token_source = source };
    }

    const explicit_project_id = (try envOwned(alloc, "GOOGLE_CLOUD_PROJECT")) orelse try envOwned(alloc, "GCLOUD_PROJECT");
    defer if (explicit_project_id) |value| alloc.free(value);
    if (explicit_project_id) |value| {
        const owned = try alloc.dupe(u8, value);
        cfg.project_id = owned;
    } else if (switch (cfg.auth) {
        .google_token_source => |source| source.cfg.projectId(),
        else => null,
    }) |value| {
        const owned = try alloc.dupe(u8, value);
        cfg.project_id = owned;
    }

    if (try envOwned(alloc, "GCS_JSON_API_ENDPOINT")) |value| {
        alloc.free(cfg.endpoint);
        cfg.endpoint = value;
    }
    if (try envOwned(alloc, "GCS_JSON_API_UPLOAD_ENDPOINT")) |value| {
        alloc.free(cfg.upload_endpoint);
        cfg.upload_endpoint = value;
    }

    return cfg;
}

pub fn jsonApiConfigWithBearerTokenAlloc(
    alloc: Allocator,
    bucket: []const u8,
    bearer_token: []const u8,
    project_id: ?[]const u8,
) !Config {
    const owned_bucket = try alloc.dupe(u8, bucket);
    errdefer alloc.free(owned_bucket);
    const api = try jsonApiClientConfigWithBearerTokenAlloc(alloc, bearer_token, project_id);
    return .{ .transport = .json_api, .bucket = owned_bucket, .json_api = api };
}

pub fn objectMediaUrlAlloc(alloc: Allocator, cfg: Config, key: []const u8) ![]u8 {
    const bucket = cfg.bucket;
    return switch (cfg.transport) {
        .s3_compatible => blk: {
            const s3_cfg = cfg.s3_config orelse return error.MissingS3Config;
            var shape = try s3.objectUriAlloc(alloc, s3_cfg, bucket, key);
            defer shape.deinit(alloc);
            break :blk try alloc.dupe(u8, shape.uri);
        },
        .json_api, .grpc => try objectMediaUrlWithGenerationAlloc(alloc, cfg.json_api orelse return error.MissingJsonApiConfig, bucket, key, null),
    };
}

pub fn localGrpcReferencePathAlloc(alloc: Allocator) !?[]u8 {
    const candidates = try moduleCacheCandidatesAlloc(alloc);
    defer {
        for (candidates) |candidate| alloc.free(candidate);
        alloc.free(candidates);
    }

    for (candidates) |root| {
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        const io = io_impl.io();

        var dir = std.Io.Dir.openDirAbsolute(io, root, .{ .iterate = true }) catch continue;
        defer dir.close(io);

        var walker = try dir.walk(alloc);
        defer walker.deinit();

        while (try walker.next(io)) |entry| {
            if (entry.kind != .file) continue;
            if (!std.mem.eql(u8, std.fs.path.basename(entry.path), "storage.pb.go")) continue;
            if (!std.mem.endsWith(u8, entry.path, "googleapis/storage/v2/storage.pb.go")) continue;
            return try std.fs.path.join(alloc, &.{ root, entry.path });
        }
    }

    return null;
}

pub fn localGrpcReferenceExists() bool {
    const alloc = std.heap.page_allocator;
    const path = localGrpcReferencePathAlloc(alloc) catch return false;
    if (path) |value| {
        alloc.free(value);
        return true;
    }
    return false;
}

fn bucketMetadataUrlAlloc(alloc: Allocator, cfg: JsonApiConfig, bucket: []const u8) ![]u8 {
    const escaped_bucket = try percentEncodeAlloc(alloc, bucket);
    defer alloc.free(escaped_bucket);
    return try std.fmt.allocPrint(alloc, "{s}/b/{s}", .{ cfg.endpoint, escaped_bucket });
}

fn bucketCreateUrlAlloc(alloc: Allocator, cfg: JsonApiConfig, project_id: []const u8) ![]u8 {
    const escaped_project = try percentEncodeAlloc(alloc, project_id);
    defer alloc.free(escaped_project);
    return try std.fmt.allocPrint(alloc, "{s}/b?project={s}", .{ cfg.endpoint, escaped_project });
}

fn objectMetadataUrlWithGenerationAlloc(
    alloc: Allocator,
    cfg: JsonApiConfig,
    bucket: []const u8,
    key: []const u8,
    generation: ?[]const u8,
) ![]u8 {
    const escaped_bucket = try percentEncodeAlloc(alloc, bucket);
    defer alloc.free(escaped_bucket);
    const escaped_key = try percentEncodeAlloc(alloc, key);
    defer alloc.free(escaped_key);

    if (generation) |value| {
        const escaped_generation = try percentEncodeAlloc(alloc, value);
        defer alloc.free(escaped_generation);
        return try std.fmt.allocPrint(alloc, "{s}/b/{s}/o/{s}?generation={s}", .{ cfg.endpoint, escaped_bucket, escaped_key, escaped_generation });
    }

    return try std.fmt.allocPrint(alloc, "{s}/b/{s}/o/{s}", .{ cfg.endpoint, escaped_bucket, escaped_key });
}

fn objectMediaUrlWithGenerationAlloc(
    alloc: Allocator,
    cfg: JsonApiConfig,
    bucket: []const u8,
    key: []const u8,
    generation: ?[]const u8,
) ![]u8 {
    const metadata_url = try objectMetadataUrlWithGenerationAlloc(alloc, cfg, bucket, key, generation);
    defer alloc.free(metadata_url);
    return try std.fmt.allocPrint(alloc, "{s}{s}alt=media", .{
        metadata_url,
        if (std.mem.indexOfScalar(u8, metadata_url, '?') == null) "?" else "&",
    });
}

fn uploadMediaUrlAlloc(
    alloc: Allocator,
    cfg: JsonApiConfig,
    bucket: []const u8,
    key: []const u8,
    opts: types.PutOptions,
) ![]u8 {
    const escaped_bucket = try percentEncodeAlloc(alloc, bucket);
    defer alloc.free(escaped_bucket);
    const escaped_key = try percentEncodeAlloc(alloc, key);
    defer alloc.free(escaped_key);

    var url = try std.fmt.allocPrint(alloc, "{s}/b/{s}/o?uploadType=media&name={s}", .{ cfg.upload_endpoint, escaped_bucket, escaped_key });
    errdefer alloc.free(url);

    if (opts.if_none_match) {
        const next = try std.fmt.allocPrint(alloc, "{s}&ifGenerationMatch=0", .{url});
        alloc.free(url);
        url = next;
    }

    return url;
}

fn uploadResumableUrlAlloc(
    alloc: Allocator,
    cfg: JsonApiConfig,
    bucket: []const u8,
    key: []const u8,
    opts: types.PutOptions,
) ![]u8 {
    const escaped_bucket = try percentEncodeAlloc(alloc, bucket);
    defer alloc.free(escaped_bucket);
    const escaped_key = try percentEncodeAlloc(alloc, key);
    defer alloc.free(escaped_key);
    var url = try std.fmt.allocPrint(alloc, "{s}/b/{s}/o?uploadType=resumable&name={s}", .{ cfg.upload_endpoint, escaped_bucket, escaped_key });
    errdefer alloc.free(url);
    if (opts.if_none_match) {
        const next = try std.fmt.allocPrint(alloc, "{s}&ifGenerationMatch=0", .{url});
        alloc.free(url);
        url = next;
    }
    return url;
}

fn validateSha256Hex(checksum: []const u8) !void {
    var decoded: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&decoded, checksum) catch return error.InvalidChecksum;
}

fn uploadMetadataPayloadAlloc(alloc: Allocator, content_type: []const u8, checksum: ?[]const u8) ![]u8 {
    if (checksum) |value| {
        return try httpx.json.Json.stringify(alloc, .{
            .contentType = content_type,
            .metadata = .{ .antfly_sha256 = value },
        });
    }
    return try httpx.json.Json.stringify(alloc, .{ .contentType = content_type });
}

fn openFilePath(io: std.Io, path: []const u8) !std.Io.File {
    return if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
}

fn objectListUrlAlloc(alloc: Allocator, cfg: JsonApiConfig, bucket: []const u8, opts: types.ListOptions) ![]u8 {
    // Exclude arbitrary custom metadata and ACLs from each listed object.
    // Include every field used by both listing decoders, including retention
    // and generation, and preserve opaque continuation and prefix results.
    return objectListUrlWithFieldsAlloc(alloc, cfg, bucket, opts, "items(name,etag,size,retentionExpirationTime,generation),prefixes,nextPageToken");
}

fn objectListUrlWithFieldsAlloc(alloc: Allocator, cfg: JsonApiConfig, bucket: []const u8, opts: types.ListOptions, fields: []const u8) ![]u8 {
    const escaped_bucket = try percentEncodeAlloc(alloc, bucket);
    defer alloc.free(escaped_bucket);

    var parts = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (parts.items) |part| alloc.free(part);
        parts.deinit(alloc);
    }

    const escaped_prefix = try percentEncodeAlloc(alloc, opts.prefix);
    defer alloc.free(escaped_prefix);
    try parts.append(alloc, try std.fmt.allocPrint(alloc, "prefix={s}", .{escaped_prefix}));
    if (!opts.recursive and opts.delimiter.len > 0) {
        const escaped_delimiter = try percentEncodeAlloc(alloc, opts.delimiter);
        defer alloc.free(escaped_delimiter);
        try parts.append(alloc, try std.fmt.allocPrint(alloc, "delimiter={s}", .{escaped_delimiter}));
    }
    if (opts.start_after) |value| {
        const escaped = try percentEncodeAlloc(alloc, value);
        defer alloc.free(escaped);
        try parts.append(alloc, try std.fmt.allocPrint(alloc, "startOffset={s}", .{escaped}));
    }
    if (opts.continuation_token) |value| {
        const escaped = try percentEncodeAlloc(alloc, value);
        defer alloc.free(escaped);
        try parts.append(alloc, try std.fmt.allocPrint(alloc, "pageToken={s}", .{escaped}));
    }
    try parts.append(alloc, try std.fmt.allocPrint(alloc, "maxResults={d}", .{opts.max_keys}));
    try parts.append(alloc, try std.fmt.allocPrint(alloc, "fields={s}", .{fields}));

    var query = std.ArrayListUnmanaged(u8).empty;
    defer query.deinit(alloc);
    for (parts.items, 0..) |part, idx| {
        if (idx > 0) try query.append(alloc, '&');
        try query.appendSlice(alloc, part);
    }

    return try std.fmt.allocPrint(alloc, "{s}/b/{s}/o?{s}", .{ cfg.endpoint, escaped_bucket, query.items });
}

fn putResultFromMetadata(alloc: Allocator, metadata: types.ObjectMetadata) !types.PutResult {
    const etag = if (metadata.etag) |value| try alloc.dupe(u8, value) else null;
    errdefer if (etag) |value| alloc.free(value);
    return .{ .etag = etag, .revision_kind = .generation, .version_id = if (metadata.version_id) |value| try alloc.dupe(u8, value) else null };
}
fn parseVersionRetention(alloc: Allocator, body: []const u8, date: ?[]const u8, generation: []const u8, key: []const u8) !?types.VersionRetention {
    const time = @import("retention_time.zig");
    const observed = time.providerDateUpperBound(date orelse return null) orelse return null;
    const Parsed = struct {
        name: []const u8,
        generation: []const u8,
        retention: ?struct { mode: []const u8, retainUntilTime: []const u8 } = null,
    };
    var parsed = std.json.parseFromSlice(Parsed, alloc, body, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    defer parsed.deinit();
    if (!std.mem.eql(u8, parsed.value.name, key) or !std.mem.eql(u8, parsed.value.generation, generation)) return null;
    const retention = parsed.value.retention orelse return null;
    if (!std.mem.eql(u8, retention.mode, "Locked")) return null;
    const until = time.rfc3339(retention.retainUntilTime) orelse return null;
    if (until <= observed) return null;
    return .{ .observed_ms = observed, .until_ms = until };
}

fn parseObjectMetadataResponse(alloc: Allocator, bucket: []const u8, body: []const u8) !types.ObjectMetadata {
    const Parsed = struct {
        bucket: ?[]const u8 = null,
        name: []const u8,
        etag: ?[]const u8 = null,
        generation: ?[]const u8 = null,
        size: ?[]const u8 = null,
        contentType: ?[]const u8 = null,
        md5Hash: ?[]const u8 = null,
        crc32c: ?[]const u8 = null,
        metadata: ?struct {
            antfly_sha256: ?[]const u8 = null,
        } = null,
    };

    var parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();

    const content_length = if (parsed.value.size) |value| try std.fmt.parseUnsigned(u64, value, 10) else 0;
    const owned_bucket = try alloc.dupe(u8, parsed.value.bucket orelse bucket);
    errdefer alloc.free(owned_bucket);
    const key = try alloc.dupe(u8, parsed.value.name);
    errdefer alloc.free(key);
    const etag = if (parsed.value.etag) |value| try alloc.dupe(u8, value) else null;
    errdefer if (etag) |value| alloc.free(value);
    const version_id = if (parsed.value.generation) |value| try alloc.dupe(u8, value) else null;
    errdefer if (version_id) |value| alloc.free(value);
    const content_type = if (parsed.value.contentType) |value| try alloc.dupe(u8, value) else null;
    errdefer if (content_type) |value| alloc.free(value);
    // Custom metadata is caller-controlled and is therefore not an
    // authenticated checksum of the stored object. Only expose digests that
    // GCS computes from the object bytes.
    var checksum: ?types.ObjectChecksum = if (parsed.value.md5Hash) |value| .{
        .algorithm = .md5_base64,
        .value = try alloc.dupe(u8, value),
    } else if (parsed.value.crc32c) |value| .{
        .algorithm = .crc32c_base64,
        .value = try alloc.dupe(u8, value),
    } else null;
    errdefer if (checksum) |*value| value.deinit(alloc);
    return .{
        .bucket = owned_bucket,
        .key = key,
        .etag = etag,
        .version_id = version_id,
        .revision_kind = .generation,
        .checksum = checksum,
        .content_length = content_length,
        .content_type = content_type,
        .last_modified_unix_ms = null,
    };
}

fn parseListResponse(alloc: Allocator, body: []const u8) !types.ListResult {
    const Parsed = struct {
        items: ?[]const struct {
            name: []const u8,
            etag: ?[]const u8 = null,
            size: ?[]const u8 = null,
            retentionExpirationTime: ?[]const u8 = null,
        } = null,
        prefixes: ?[]const []const u8 = null,
        nextPageToken: ?[]const u8 = null,
    };

    var parsed = try std.json.parseFromSlice(Parsed, alloc, body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();

    const items = parsed.value.items orelse &.{};
    const entries = try alloc.alloc(types.ListEntry, items.len);
    var entries_initialized: usize = 0;
    errdefer {
        for (entries[0..entries_initialized]) |*entry| entry.deinit(alloc);
        alloc.free(entries);
    }
    for (items, 0..) |item, idx| {
        const size = if (item.size) |value| try std.fmt.parseUnsigned(u64, value, 10) else 0;
        const key = try alloc.dupe(u8, item.name);
        errdefer alloc.free(key);
        const etag = if (item.etag) |value| try alloc.dupe(u8, value) else null;
        entries[idx] = .{
            .key = key,
            .etag = etag,
            .size = size,
            .last_modified_unix_ms = null,
            .retention_until_ms = if (item.retentionExpirationTime) |value| @import("retention_time.zig").rfc3339(value) else null,
        };
        entries_initialized += 1;
    }

    const prefixes_in = parsed.value.prefixes orelse &.{};
    const prefixes = try alloc.alloc([]u8, prefixes_in.len);
    var prefixes_initialized: usize = 0;
    errdefer {
        for (prefixes[0..prefixes_initialized]) |prefix| alloc.free(prefix);
        alloc.free(prefixes);
    }
    for (prefixes_in, 0..) |prefix, idx| {
        prefixes[idx] = try alloc.dupe(u8, prefix);
        prefixes_initialized += 1;
    }

    const next_token = if (parsed.value.nextPageToken) |value| try alloc.dupe(u8, value) else null;
    return .{
        .entries = entries,
        .common_prefixes = prefixes,
        .next_continuation_token = next_token,
    };
}

fn appendConditionalHeaders(alloc: Allocator, headers: *std.ArrayListUnmanaged(HeaderPair), if_match_etag: ?[]const u8, if_none_match: bool) !void {
    if (if_match_etag) |value| try headers.append(alloc, .{ "If-Match", value });
    if (if_none_match) try headers.append(alloc, .{ "If-None-Match", "*" });
}

fn byteRangeHeaderAlloc(alloc: Allocator, range: types.ByteRange) ![]u8 {
    const start = range.offset;
    if (range.length) |length| {
        if (length == 0) return error.InvalidRange;
        return try std.fmt.allocPrint(alloc, "bytes={d}-{d}", .{ start, start + length - 1 });
    }
    return try std.fmt.allocPrint(alloc, "bytes={d}-", .{start});
}

fn mapUnexpectedStatus(status: u16) anyerror {
    return switch (status) {
        400 => error.InvalidRequest,
        401 => error.Unauthorized,
        403 => error.AccessDenied,
        404 => error.FileNotFound,
        409 => error.Conflict,
        412 => error.PreconditionFailed,
        429 => error.RateLimited,
        500, 502, 503, 504 => error.RemoteUnavailable,
        507 => error.InsufficientStorage,
        else => error.UnexpectedHttpStatus,
    };
}

fn percentEncodeAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    for (value) |byte| {
        if (std.ascii.isAlphanumeric(byte) or byte == '-' or byte == '_' or byte == '.' or byte == '~') {
            try out.append(alloc, byte);
            continue;
        }
        var encoded: [3]u8 = undefined;
        encoded[0] = '%';
        encoded[1] = std.fmt.digitToChar(byte >> 4, .upper);
        encoded[2] = std.fmt.digitToChar(byte & 0x0f, .upper);
        try out.appendSlice(alloc, &encoded);
    }
    return try out.toOwnedSlice(alloc);
}

fn moduleCacheCandidatesAlloc(alloc: Allocator) ![][]u8 {
    var out = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (out.items) |item| alloc.free(item);
        out.deinit(alloc);
    }

    const modcache = try envOwned(alloc, "GOMODCACHE");
    defer if (modcache) |value| alloc.free(value);
    if (modcache) |value| {
        try out.append(alloc, try alloc.dupe(u8, value));
    }

    const gopath = try envOwned(alloc, "GOPATH");
    defer if (gopath) |value| alloc.free(value);
    if (gopath) |value| {
        var iter = std.mem.splitScalar(u8, value, std.fs.path.delimiter);
        while (iter.next()) |entry| {
            if (entry.len == 0) continue;
            try out.append(alloc, try std.fs.path.join(alloc, &.{ entry, "pkg", "mod" }));
        }
    }

    if (out.items.len == 0) {
        const home = try envOwned(alloc, "HOME");
        defer if (home) |value| alloc.free(value);
        if (home) |value| {
            try out.append(alloc, try std.fs.path.join(alloc, &.{ value, "go", "pkg", "mod" }));
        }
    }

    return try out.toOwnedSlice(alloc);
}

fn envOwned(alloc: Allocator, comptime name: []const u8) !?[]u8 {
    const value = platform.env.getenv(name ++ "\x00") orelse return null;
    return try alloc.dupe(u8, value);
}

test "gcs s3-compatible config defaults to storage endpoint" {
    const alloc = std.testing.allocator;
    var cfg = try s3CompatibleConfigAlloc(alloc, "bucket", "key", "secret", null);
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(Transport.s3_compatible, cfg.transport);
    try std.testing.expectEqualStrings("storage.googleapis.com", cfg.s3_config.?.credentials.endpoint);
    try std.testing.expectEqual(s3.AddressingStyle.path, cfg.s3_config.?.addressing_style);
}

test "gcs json api media url encodes object path as one segment" {
    const alloc = std.testing.allocator;
    var cfg = try jsonApiConfigAlloc(alloc, "bucket");
    defer cfg.deinit(alloc);
    const url = try objectMediaUrlAlloc(alloc, cfg, "a b/c.txt");
    defer alloc.free(url);
    try std.testing.expectEqualStrings("https://storage.googleapis.com/storage/v1/b/bucket/o/a%20b%2Fc.txt?alt=media", url);
}

test "gcs resumable upload url preserves create-only semantics" {
    const alloc = std.testing.allocator;
    var cfg = try jsonApiConfigAlloc(alloc, "bucket");
    defer cfg.deinit(alloc);
    const url = try uploadResumableUrlAlloc(alloc, cfg.json_api.?, "bucket", "folder/doc.txt", .{ .if_none_match = true });
    defer alloc.free(url);
    try std.testing.expectEqualStrings(
        "https://storage.googleapis.com/upload/storage/v1/b/bucket/o?uploadType=resumable&name=folder%2Fdoc.txt&ifGenerationMatch=0",
        url,
    );
}

test "gcs response parsers clean up every allocation failure" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            var metadata = try parseObjectMetadataResponse(
                alloc,
                "fallback",
                "{\"bucket\":\"bucket\",\"name\":\"backup/a\",\"etag\":\"etag\",\"generation\":\"7\",\"size\":\"42\",\"contentType\":\"application/octet-stream\"}",
            );
            defer metadata.deinit(alloc);
            var listed = try parseListResponse(
                alloc,
                "{\"items\":[{\"name\":\"backup/a\",\"etag\":\"a\",\"size\":\"1\"},{\"name\":\"backup/b\",\"etag\":\"b\",\"size\":\"2\"}],\"prefixes\":[\"backup/nested/\"],\"nextPageToken\":\"next\"}",
            );
            defer listed.deinit(alloc);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "gcs transport response construction cleans up every allocation failure" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            var response = try transportResponseAlloc(
                alloc,
                200,
                "payload",
                "etag",
                "application/octet-stream",
                "https://storage.googleapis.com/session",
            );
            defer response.deinit(alloc);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "gcs transport enforces the TLS minimum for the separate upload endpoint" {
    const alloc = std.testing.allocator;
    var cfg = try jsonApiClientConfigAlloc(alloc);
    defer cfg.deinit(alloc);
    cfg.http_client_config = .{ .tls_key_exchange = .require_mlkem1024 };
    const plain = try alloc.dupe(u8, "http://localhost/upload");
    alloc.free(cfg.upload_endpoint);
    cfg.upload_endpoint = plain;
    try std.testing.expectError(error.StorageTlsRequired, JsonApiClient.init(alloc, cfg));
}

test "gcs file upload completes a resumable lifecycle with bounded chunks" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const source_path = try std.fmt.allocPrint(alloc, "/tmp/antfly-gcs-resumable-{d}", .{test_support.integrationNonce()});
    defer alloc.free(source_path);
    defer std.Io.Dir.deleteFileAbsolute(io, source_path) catch {};
    {
        var source = try std.Io.Dir.createFileAbsolute(io, source_path, .{ .truncate = true });
        defer source.close(io);
        try source.writePositionalAll(io, "resumable-payload", 0);
        try source.sync(io);
    }

    const State = struct {
        calls: usize = 0,
        mutate: ?std.Io.File = null,
        aborted: bool = false,
        location: []const u8 = "https://storage.googleapis.com/session-1",

        fn request(
            ctx: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            _: []const HeaderPair,
            body: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            defer self.calls += 1;
            return switch (self.calls) {
                0 => blk: {
                    try std.testing.expectEqual(HttpMethod.POST, method);
                    if (self.mutate) |file| try file.writePositionalAll(std.testing.io, "!", "resumable-payload".len);
                    try std.testing.expect(std.mem.indexOf(u8, url, "uploadType=resumable") != null);
                    break :blk .{
                        .status = 200,
                        .body = try request_alloc.alloc(u8, 0),
                        .location = try request_alloc.dupe(u8, self.location),
                    };
                },
                1 => blk: {
                    if (self.mutate != null) {
                        try std.testing.expectEqual(HttpMethod.DELETE, method);
                        self.aborted = true;
                        break :blk .{ .status = 204, .body = try request_alloc.alloc(u8, 0) };
                    }
                    try std.testing.expectEqual(HttpMethod.PUT, method);
                    try std.testing.expectEqualStrings("https://storage.googleapis.com/session-1", url);
                    try std.testing.expectEqualStrings("resumable-payload", body.?);
                    break :blk .{
                        .status = 200,
                        .body = try request_alloc.dupe(u8, "{\"bucket\":\"bucket\",\"name\":\"backup/segment\",\"etag\":\"final-etag\",\"generation\":\"7\",\"size\":\"17\"}"),
                    };
                },
                else => error.UnexpectedCall,
            };
        }
    };
    const cfg = try jsonApiClientConfigWithBearerTokenAlloc(alloc, "token", null);
    var state = State{};
    var gcs_client = JsonApiClient.initWithRequestFn(alloc, cfg, &state, State.request);
    var client = gcs_client.client();
    defer client.deinit();
    const fd = try openFilePath(io, source_path);
    defer fd.close(io);
    var pinned = try types.FileUploadSource.init(io, fd);
    var result = try gcs_client.putSourceWithThreshold(alloc, "bucket", "backup/segment", pinned.source(), .{}, 0);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("final-etag", result.etag.?);
    try std.testing.expectEqualStrings("7", result.version_id.?);
    try std.testing.expectEqual(@as(usize, 2), state.calls);

    state = .{ .location = "http://upload.example/session-1" };
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, gcs_client.putSourceWithThreshold(alloc, "bucket", "backup/segment", pinned.source(), .{}, 0));
    try std.testing.expectEqual(1, state.calls);
    state.calls = 0;
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, gcs_client.putObjectWithSha256Metadata(alloc, "bucket", "backup/segment", "payload", .{}, &@as([64]u8, @splat('a'))));
    try std.testing.expectEqual(1, state.calls);

    for ([_][]const u8{
        "https://upload.example/session-1",
        "https://storage.googleapis.com:8443/session-1",
        "https://user@storage.googleapis.com/session-1",
        "https://storage.googleapis.com/session-1#fragment",
        "/session-1",
    }) |location| {
        const failure = if (location[0] == '/') error.TlsKeyExchangePolicyMismatch else error.InvalidArgument;
        state = .{ .location = location };
        try std.testing.expectError(failure, gcs_client.putSourceWithThreshold(alloc, "bucket", "backup/segment", pinned.source(), .{}, 0));
        try std.testing.expectEqual(1, state.calls);
        state.calls = 0;
        try std.testing.expectError(failure, gcs_client.putObjectWithSha256Metadata(alloc, "bucket", "backup/segment", "payload", .{}, &@as([64]u8, @splat('a'))));
        try std.testing.expectEqual(1, state.calls);
    }
    const continuation = "https://STORAGE.googleapis.com:443/session?upload_id=a%2Fb";
    try std.testing.expectEqualStrings(continuation, try JsonApiClient.resumableSessionUrl(cfg.upload_endpoint, continuation));

    const writable = try std.Io.Dir.openFileAbsolute(io, source_path, .{ .mode = .read_write });
    defer writable.close(io);
    state = .{ .mutate = writable };
    try std.testing.expectError(error.SourceFileChanged, gcs_client.putSourceWithThreshold(alloc, "bucket", "backup/segment", pinned.source(), .{}, 0));
    try std.testing.expect(state.aborted);
}

test "gcs local grpc reference path can be discovered when present" {
    const alloc = std.testing.allocator;
    const path = try localGrpcReferencePathAlloc(alloc);
    defer if (path) |value| alloc.free(value);
    if (path) |value| {
        try std.testing.expect(std.mem.endsWith(u8, value, "googleapis/storage/v2/storage.pb.go"));
    }
}

test "json api bounded HTTP reads preserve provider errors and success ceilings" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Case = struct { status: u16, bytes: usize, expected: anyerror };
    for ([_]Case{
        .{ .status = 404, .bytes = 352, .expected = error.FileNotFound },
        .{ .status = 403, .bytes = 352, .expected = error.AccessDenied },
        .{ .status = 503, .bytes = 352, .expected = error.RemoteUnavailable },
        .{ .status = 404, .bytes = 4097, .expected = error.FileNotFound },
        .{ .status = 503, .bytes = 4097, .expected = error.RemoteUnavailable },
        .{ .status = 200, .bytes = 2, .expected = error.ResponseTooLarge },
    }) |case| {
        const payload = @as([4097]u8, @splat('e'));
        var server = try httpx.testing_mod.TestServer.start(a, io, &.{.{
            .path = "/storage/v1/b/bucket/o/small",
            .respond = .{ .status = case.status, .body = payload[0..case.bytes] },
        }});
        defer server.deinit();
        var json_client = try JsonApiClient.init(a, .{
            .endpoint = try std.fmt.allocPrint(a, "{s}/storage/v1", .{server.baseUrl()}),
            .upload_endpoint = try std.fmt.allocPrint(a, "{s}/upload/storage/v1", .{server.baseUrl()}),
            .io = io,
        });
        var client = json_client.client();
        defer client.deinit();
        json_client.owned_httpx.?.client.config.retry_policy.max_retries = 0;
        var serving = try io.concurrent(httpx.testing_mod.TestServer.handleOne, .{&server});
        defer _ = serving.cancel(io) catch {};
        try std.testing.expectError(case.expected, client.getObject("bucket", "small", .{
            .skip_metadata_probe = true,
            .max_response_bytes = 1,
        }));
        try serving.await(io);
    }
}

test "json api client pins media reads to the generation returned by metadata" {
    try testGenerationPinnedReads(std.testing.allocator, std.testing.allocator);
}

test "json api reads use the operation allocator when the client allocator differs" {
    try testGenerationPinnedReads(std.heap.page_allocator, std.testing.allocator);
}

fn testGenerationPinnedReads(alloc: Allocator, client_alloc: Allocator) !void {
    const State = struct {
        calls: usize = 0,
        request_allocator: Allocator,

        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            max_response_size: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            _ = body;
            _ = content_type;
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            defer self.calls += 1;
            try std.testing.expect(request_alloc.vtable == self.request_allocator.vtable);

            switch (self.calls) {
                0 => {
                    try std.testing.expectEqual(@as(?usize, metadata_response_limit), max_response_size);
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    try std.testing.expectEqualStrings("https://storage.googleapis.com/storage/v1/b/bucket/o/folder%2Fdoc.txt", url);
                    try expectHeader(headers, "Authorization", "Bearer token-123");
                    return .{
                        .status = 200,
                        .body = try request_alloc.dupe(u8, "{\"bucket\":\"bucket\",\"name\":\"folder/doc.txt\",\"etag\":\"etag-1\",\"generation\":\"42\",\"size\":\"11\",\"contentType\":\"text/plain\",\"md5Hash\":\"md5-body\"}"),
                    };
                },
                1 => {
                    try std.testing.expectEqual(@as(?usize, null), max_response_size);
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    try std.testing.expectEqualStrings("https://storage.googleapis.com/storage/v1/b/bucket/o/folder%2Fdoc.txt?generation=42&alt=media", url);
                    try expectHeader(headers, "Authorization", "Bearer token-123");
                    try expectHeader(headers, "Range", "bytes=2-5");
                    return .{
                        .status = 206,
                        .body = try request_alloc.dupe(u8, "cdef"),
                        .content_type = try request_alloc.dupe(u8, "text/plain"),
                    };
                },
                2 => {
                    try std.testing.expectEqual(@as(?usize, 4), max_response_size);
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    try std.testing.expectEqualStrings("https://storage.googleapis.com/storage/v1/b/bucket/o/folder%2Fdoc.txt?generation=42&alt=media", url);
                    try expectHeader(headers, "Authorization", "Bearer token-123");
                    try expectHeader(headers, "If-Match", "etag-1");
                    try expectHeader(headers, "Range", "bytes=2-5");
                    return .{
                        .status = 206,
                        .body = try request_alloc.dupe(u8, "cdef"),
                        .etag = try request_alloc.dupe(u8, "etag-media"),
                        .content_type = try request_alloc.dupe(u8, "text/plain"),
                    };
                },
                3 => {
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    try std.testing.expectEqualStrings("https://storage.googleapis.com/storage/v1/b/bucket/o/folder%2Fdoc.txt?generation=42", url);
                    try std.testing.expectEqual(@as(?usize, metadata_response_limit), max_response_size);
                    return .{ .status = 200, .body = try request_alloc.dupe(u8, "{\"name\":\"folder/doc.txt\",\"etag\":\"etag-1\",\"generation\":\"42\",\"size\":\"11\"}") };
                },
                else => return error.UnexpectedCall,
            }
        }
    };

    const cfg = try jsonApiClientConfigWithBearerTokenAlloc(client_alloc, "token-123", null);
    var state = State{ .request_allocator = alloc };
    var json_client = JsonApiClient.initWithRequestFn(client_alloc, cfg, &state, State.request);

    var client = json_client.client();
    defer client.deinit();
    client.allocator = alloc;

    var result = try client.getObject("bucket", "folder/doc.txt", .{
        .range = .{ .offset = 2, .length = 4 },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqualStrings("cdef", result.body);
    try std.testing.expectEqualStrings("bucket", result.metadata.bucket);
    try std.testing.expectEqualStrings("folder/doc.txt", result.metadata.key);
    try std.testing.expectEqualStrings("etag-1", result.metadata.etag.?);
    try std.testing.expectEqualStrings("42", result.metadata.version_id.?);
    try std.testing.expectEqual(types.ObjectChecksumAlgorithm.md5_base64, result.metadata.checksum.?.algorithm);
    try std.testing.expectEqualStrings("md5-body", result.metadata.checksum.?.value);
    try std.testing.expectEqual(types.ObjectChecksumType.full_object, result.metadata.checksum.?.checksum_type);
    try std.testing.expectEqualStrings("text/plain", result.metadata.content_type.?);

    var direct = try client.getObject("bucket", "folder/doc.txt", .{
        .version_id = "42",
        .range = .{ .offset = 2, .length = 4 },
        .if_match_etag = "etag-1",
        .skip_metadata_probe = true,
        .max_response_bytes = 4,
    });
    defer direct.deinit(alloc);
    try std.testing.expectEqualStrings("cdef", direct.body);
    try std.testing.expectEqualStrings("bucket", direct.metadata.bucket);
    try std.testing.expectEqualStrings("folder/doc.txt", direct.metadata.key);
    try std.testing.expectEqualStrings("etag-media", direct.metadata.etag.?);
    try std.testing.expect(direct.conditional_etag_verified);
    try std.testing.expectEqualStrings("42", direct.metadata.version_id.?);
    try std.testing.expectEqualStrings("text/plain", direct.metadata.content_type.?);
    try std.testing.expectEqual(@as(usize, 4), state.calls);
}

test "json api metadata falls back to the always-available crc32c checksum" {
    const alloc = std.testing.allocator;
    var meta = try parseObjectMetadataResponse(
        alloc,
        "bucket",
        "{\"name\":\"composite\",\"generation\":\"9\",\"size\":\"4\",\"crc32c\":\"crc-body\"}",
    );
    defer meta.deinit(alloc);

    try std.testing.expectEqual(types.ObjectChecksumAlgorithm.crc32c_base64, meta.checksum.?.algorithm);
    try std.testing.expectEqualStrings("crc-body", meta.checksum.?.value);
    try std.testing.expectEqual(types.ObjectChecksumType.full_object, meta.checksum.?.checksum_type);
}

test "json api metadata never promotes caller-owned SHA-256 over provider checksum" {
    const alloc = std.testing.allocator;
    var meta = try parseObjectMetadataResponse(
        alloc,
        "bucket",
        "{\"name\":\"metric\",\"generation\":\"9\",\"size\":\"4\",\"crc32c\":\"crc-body\",\"metadata\":{\"antfly_sha256\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}}",
    );
    defer meta.deinit(alloc);
    try std.testing.expectEqual(types.ObjectChecksumAlgorithm.crc32c_base64, meta.checksum.?.algorithm);
    try std.testing.expectEqualStrings("crc-body", meta.checksum.?.value);
}

test "json api metadata does not expose caller-owned SHA-256 as a checksum" {
    const alloc = std.testing.allocator;
    var meta = try parseObjectMetadataResponse(
        alloc,
        "bucket",
        "{\"name\":\"metric\",\"generation\":\"9\",\"size\":\"4\",\"metadata\":{\"antfly_sha256\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}}",
    );
    defer meta.deinit(alloc);
    try std.testing.expect(meta.checksum == null);
}

test "gcs cancellation reaches active read and write requests" {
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
            _: TransportOptions,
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
    var cfg = try jsonApiClientConfigAlloc(alloc);
    cfg.project_id = try alloc.dupe(u8, "project");
    var json_client = JsonApiClient.initWithRequestFn(alloc, cfg, &state, State.request);
    var client = json_client.client();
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
    try std.testing.expectError(
        error.Canceled,
        client.statObjectWithOptions("bucket", "object", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 2), state.calls);

    signal.store(false, .release);
    state.expected_method = .POST;
    try std.testing.expectError(
        error.Canceled,
        client.putObject("bucket", "object", "payload", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 3), state.calls);

    signal.store(false, .release);
    state.expected_method = .GET;
    try std.testing.expectError(
        error.Canceled,
        client.bucketExistsWithOptions("bucket", .{
            .cancellation = types.CancellationToken.fromAtomic(&signal),
        }),
    );
    try std.testing.expectEqual(@as(usize, 4), state.calls);

    signal.store(false, .release);
    state.expected_method = .POST;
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

test "json api client put object encodes upload url and returns etag" {
    const alloc = std.testing.allocator;
    const State = struct {
        fn request(
            _: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            try std.testing.expectEqual(HttpMethod.POST, method);
            try std.testing.expectEqualStrings("https://storage.googleapis.com/upload/storage/v1/b/bucket/o?uploadType=media&name=folder%2Fdoc.txt&ifGenerationMatch=0", url);
            try expectHeader(headers, "If-None-Match", "*");
            try std.testing.expectEqualStrings("hello", body.?);
            try std.testing.expectEqualStrings("text/plain", content_type.?);
            return .{
                .status = 200,
                .body = try request_alloc.dupe(u8, "{\"bucket\":\"bucket\",\"name\":\"folder/doc.txt\",\"etag\":\"etag-2\",\"generation\":\"123\",\"size\":\"5\",\"contentType\":\"text/plain\"}"),
            };
        }
    };

    const cfg = try jsonApiClientConfigAlloc(alloc);
    var json_client = JsonApiClient.initWithRequestFn(alloc, cfg, null, State.request);

    var client = json_client.client();
    defer client.deinit();

    var put = try client.putObject("bucket", "folder/doc.txt", "hello", .{
        .content_type = "text/plain",
        .if_none_match = true,
    });
    defer put.deinit(alloc);

    try std.testing.expectEqualStrings("etag-2", put.etag.?);
    try std.testing.expectEqualStrings("123", put.version_id.?);
}

test "json api client persists informational caller SHA-256 metadata" {
    const alloc = std.testing.allocator;
    const checksum = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const State = struct {
        calls: usize = 0,

        fn request(
            ptr: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            if (self.calls == 1) {
                try std.testing.expectEqual(HttpMethod.POST, method);
                try std.testing.expect(std.mem.indexOf(u8, url, "uploadType=resumable") != null);
                try std.testing.expect(std.mem.indexOf(u8, body.?, "\"antfly_sha256\":\"" ++ checksum ++ "\"") != null);
                try std.testing.expectEqualStrings("application/json", content_type.?);
                return try transportResponseAlloc(request_alloc, 200, "", null, null, "https://storage.googleapis.com/session");
            }
            try std.testing.expectEqual(@as(usize, 2), self.calls);
            try std.testing.expectEqual(HttpMethod.PUT, method);
            try std.testing.expectEqualStrings("https://storage.googleapis.com/session", url);
            try expectHeader(headers, "Content-Range", "bytes 0-4/5");
            try std.testing.expectEqualStrings("hello", body.?);
            return try transportResponseAlloc(
                request_alloc,
                200,
                "{\"bucket\":\"bucket\",\"name\":\"metric\",\"etag\":\"etag-sha\",\"size\":\"5\",\"metadata\":{\"antfly_sha256\":\"" ++ checksum ++ "\"}}",
                null,
                null,
                null,
            );
        }
    };

    var state = State{};
    const cfg = try jsonApiClientConfigAlloc(alloc);
    var json_client = JsonApiClient.initWithRequestFn(alloc, cfg, &state, State.request);
    var client = json_client.client();
    defer client.deinit();
    var put = try client.putObject("bucket", "metric", "hello", .{
        .content_type = "application/octet-stream",
        .checksum_sha256_hex = checksum,
    });
    defer put.deinit(alloc);
    try std.testing.expectEqualStrings("etag-sha", put.etag.?);
    try std.testing.expectEqual(@as(usize, 2), state.calls);
}

test "json api client lists objects and prefixes" {
    const alloc = std.testing.allocator;
    const State = struct {
        fn request(
            _: ?*anyopaque,
            request_alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            content_type: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            _ = headers;
            _ = body;
            _ = content_type;
            try std.testing.expectEqual(HttpMethod.GET, method);
            try std.testing.expectEqualStrings("https://storage.googleapis.com/storage/v1/b/bucket/o?prefix=docs%2F&delimiter=%2F&startOffset=docs%2Fa&maxResults=10&fields=items(name,etag,size,retentionExpirationTime,generation),prefixes,nextPageToken", url);
            return .{
                .status = 200,
                .body = try request_alloc.dupe(u8,
                    \\{"items":[{"name":"docs/a","etag":"cursor","size":"1"},{"name":"docs/a.txt","etag":"e1","size":"5"}],"prefixes":["docs/a","docs/sub/"],"nextPageToken":"next-1"}
                ),
            };
        }
    };

    const cfg = try jsonApiClientConfigAlloc(alloc);
    var json_client = JsonApiClient.initWithRequestFn(alloc, cfg, null, State.request);

    var client = json_client.client();
    defer client.deinit();

    var listed = try client.listObjects("bucket", .{
        .prefix = "docs/",
        .recursive = false,
        .start_after = "docs/a",
        .max_keys = 10,
    });
    defer listed.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), listed.entries.len);
    try std.testing.expectEqual(@as(usize, 1), listed.common_prefixes.len);
    try std.testing.expectEqualStrings("docs/a.txt", listed.entries[0].key);
    try std.testing.expectEqualStrings("docs/sub/", listed.common_prefixes[0]);
    try std.testing.expectEqualStrings("next-1", listed.next_continuation_token.?);
}

test "json api client make bucket requires project id" {
    const alloc = std.testing.allocator;
    const cfg = try jsonApiClientConfigAlloc(alloc);
    var json_client = JsonApiClient.initWithRequestFn(alloc, cfg, null, struct {
        fn request(
            _: ?*anyopaque,
            _: Allocator,
            _: HttpMethod,
            _: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            return error.Unreachable;
        }
    }.request);
    defer json_client.deinit();

    try std.testing.expectError(error.MissingProjectId, json_client.makeBucket("bucket", .{}));
}

test "gcs unexpected status mapping covers auth and availability failures" {
    try std.testing.expectEqual(error.Unauthorized, mapUnexpectedStatus(401));
    try std.testing.expectEqual(error.AccessDenied, mapUnexpectedStatus(403));
    try std.testing.expectEqual(error.RemoteUnavailable, mapUnexpectedStatus(503));
}

// Keep content metadata and revision preconditions independently runnable.
// Emulators can implement one contract without supporting the other.
test "json api client round-trips against env-configured endpoint with simple media content type" {
    try exerciseJsonEndpoint(.content_type);
}

test "json api client round-trips against env-configured endpoint with generation preconditions" {
    try exerciseJsonEndpoint(.generation);
}

fn exerciseJsonEndpoint(comptime contract: enum { content_type, generation }) !void {
    const alloc = std.testing.allocator;
    try test_support.requireIntegrationEnabled("OBJECTSTORE_GCS_INTEGRATION");

    const bucket = try test_support.requiredOwned(alloc, "OBJECTSTORE_GCS_TEST_BUCKET");
    defer alloc.free(bucket);

    const cfg = try jsonApiClientConfigFromEnvAlloc(alloc);
    var json_client = try JsonApiClient.init(alloc, cfg);
    var client = json_client.client();
    defer client.deinit();

    if (!(try client.bucketExists(bucket))) try client.makeBucket(bucket);

    const key = try std.fmt.allocPrint(alloc, "zig-objectstore-gcs/{d}.txt", .{test_support.integrationNonce()});
    defer alloc.free(key);

    var put = try client.putObject(bucket, key, "hello-gcs", .{
        .content_type = "text/plain",
        .if_none_match = true,
    });
    defer put.deinit(alloc);
    try std.testing.expectError(error.PreconditionFailed, client.putObject(bucket, key, "replacement", .{ .if_none_match = true }));

    var meta = try client.statObject(bucket, key);
    defer meta.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 9), meta.content_length);
    if (contract == .content_type) {
        try client.compareAndDelete(bucket, key, meta.writeRevision() orelse return error.MissingObjectRevision, .{});
        try std.testing.expectEqualStrings("text/plain", meta.content_type orelse return error.MissingObjectContentType);
        return;
    }

    var get = try client.getObject(bucket, key, .{});
    defer get.deinit(alloc);
    try std.testing.expectEqualStrings("hello-gcs", get.body);

    const generation = meta.version_id orelse return error.MissingObjectGeneration;
    var pinned = try client.getObject(bucket, key, .{
        .version_id = generation,
        .if_match_etag = meta.etag orelse return error.MissingObjectEtag,
        .range = .{ .offset = 0, .length = 5 },
        .skip_metadata_probe = true,
        .max_response_bytes = 5,
    });
    defer pinned.deinit(alloc);
    try std.testing.expectEqualStrings("hello", pinned.body);
    try std.testing.expect(pinned.conditional_etag_verified);
    try std.testing.expectEqualStrings(generation, pinned.metadata.version_id orelse return error.MissingObjectGeneration);
    try std.testing.expectError(error.PreconditionFailed, client.getObject(bucket, key, .{
        .if_match_etag = "definitely-not-the-current-etag",
        .range = .{ .offset = 0, .length = 5 },
        .skip_metadata_probe = true,
        .max_response_bytes = 5,
    }));

    var listed = try client.listObjects(bucket, .{
        .prefix = "zig-objectstore-gcs/",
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

    const captured = get.metadata.writeRevision() orelse return error.MissingObjectRevision;
    var updated = try client.compareAndPut(bucket, key, "updated-gcs", captured, .{});
    defer updated.deinit(alloc);
    try std.testing.expectError(error.PreconditionFailed, client.compareAndPut(bucket, key, "lost-update", captured, .{}));
    try std.testing.expectError(error.PreconditionFailed, client.compareAndDelete(bucket, key, captured, .{}));
    var current = try client.getObject(bucket, key, .{});
    defer current.deinit(alloc);
    try std.testing.expectEqualStrings("updated-gcs", current.body);
    try client.compareAndDelete(bucket, key, current.metadata.writeRevision() orelse return error.MissingObjectRevision, .{});
}

fn expectHeader(headers: []const HeaderPair, name: []const u8, value: []const u8) !void {
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header[0], name)) {
            try std.testing.expectEqualStrings(value, header[1]);
            return;
        }
    }
    return error.MissingHeader;
}

test "gcs version retention never certifies live artifact names" {
    const a = std.testing.allocator;
    const State = struct {
        fn request(
            _: ?*anyopaque,
            _: Allocator,
            _: HttpMethod,
            _: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            // Declining this capability must not depend on today's bucket
            // configuration: versioning can change after a certificate is made.
            return error.UnexpectedRetentionRequest;
        }
    };
    var config = try jsonApiConfigAlloc(a, "bucket");
    defer config.deinit(a);
    const cfg = config.json_api.?;
    config.json_api = null;
    var provider = JsonApiClient.initWithRequestFn(a, cfg, null, State.request);
    defer provider.deinit();
    var client = provider.client();
    try std.testing.expect((try client.immutablePrefixUntil("bucket", "graph/a/", null)) == null);
    try std.testing.expect(!try client.validateImmutableUntil("bucket", std.math.maxInt(u64), null));
}

test "gcs exact generation retention requires locked mode identity and provider time" {
    const a = std.testing.allocator;
    const locked = "{\"name\":\"folder/key\",\"generation\":\"123\",\"retention\":{\"mode\":\"Locked\",\"retainUntilTime\":\"2026-10-12T12:34:56Z\"}}";
    const date = "Sun, 11 Oct 2026 12:34:56 GMT";
    const proof = (try parseVersionRetention(a, locked, date, "123", "folder/key")).?;
    try std.testing.expect(proof.protectsThrough(proof.observed_ms));
    try std.testing.expect((try parseVersionRetention(a, locked, null, "123", "folder/key")) == null);
    try std.testing.expect((try parseVersionRetention(a, locked, date, "124", "folder/key")) == null);
    try std.testing.expect((try parseVersionRetention(a, locked, date, "123", "other")) == null);
    try std.testing.expect((try parseVersionRetention(a, locked, "Mon, 12 Oct 2026 12:34:56 GMT", "123", "folder/key")) == null);
    try std.testing.expect((try parseVersionRetention(a, "{\"name\":\"folder/key\",\"generation\":\"123\",\"retention\":{\"mode\":\"Unlocked\",\"retainUntilTime\":\"2030-01-01T00:00:00Z\"}}", date, "123", "folder/key")) == null);
    const State = struct {
        calls: usize = 0,
        fn request(
            raw: ?*anyopaque,
            alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            limit: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expectEqual(HttpMethod.GET, method);
            try std.testing.expectEqual(@as(?usize, 64 * 1024), limit);
            if (std.mem.endsWith(u8, url, "?fields=id")) return .{ .status = 200, .body = try alloc.dupe(u8, "{}"), .server_date = try alloc.dupe(u8, "Sun, 11 Oct 2026 12:34:56 GMT") };
            try std.testing.expectEqualStrings("https://storage.googleapis.com/storage/v1/b/bucket/o/folder%2Fkey?generation=123", url);
            return .{ .status = 200, .body = try alloc.dupe(u8, "{\"name\":\"folder/key\",\"generation\":\"123\",\"retention\":{\"mode\":\"Locked\",\"retainUntilTime\":\"2026-10-12T12:34:56Z\"}}"), .server_date = try alloc.dupe(u8, "Sun, 11 Oct 2026 12:34:56 GMT") };
        }
    };
    var state: State = .{};
    var provider = JsonApiClient.initWithRequestFn(a, try jsonApiClientConfigAlloc(a), &state, State.request);
    var client = provider.client();
    defer client.deinit();
    try std.testing.expect((try client.versionRetention("bucket", "folder/key", "0", null)) == null);
    try std.testing.expect((try client.versionRetention("bucket", "folder/key", "not-generation", null)) == null);
    const remote = (try client.versionRetention("bucket", "folder/key", "123", null)).?;
    try std.testing.expectEqual(proof.until_ms, remote.until_ms);
    try std.testing.expect(remote.observed_ms > proof.observed_ms);
    try std.testing.expect((try client.providerTime("bucket", null)).? > proof.observed_ms);
    try std.testing.expectEqual(@as(usize, 2), state.calls);
}

test "gcs upload generation ownership survives allocation failure" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var result = try putResultFromMetadata(a, .{ .bucket = @constCast("bucket"), .key = @constCast("key"), .etag = @constCast("etag"), .version_id = @constCast("123"), .content_length = 0 });
            defer result.deinit(a);
            try std.testing.expectEqualStrings("etag", result.etag.?);
            try std.testing.expectEqualStrings("123", result.version_id.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "gcs conditional reads require matching media or generation-bound JSON evidence" {
    const a = std.testing.allocator;
    const State = struct {
        media: ?[]const u8 = "\"actual\"",
        generation: ?[]const u8 = "7",
        metadata: []const u8 = "{\"name\":\"row\",\"etag\":\"json\",\"generation\":\"7\"}",
        probes: usize = 0,

        fn request(raw: ?*anyopaque, alloc: Allocator, _: HttpMethod, url: []const u8, headers: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, limit: ?usize, _: ?types.CancellationToken, _: TransportOptions) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (std.mem.indexOf(u8, url, "alt=media") == null) {
                try std.testing.expect(std.mem.endsWith(u8, url, "/o/row?generation=7") or std.mem.endsWith(u8, url, "/o/row"));
                try std.testing.expectEqual(@as(?usize, metadata_response_limit), limit);
                self.probes += 1;
                return .{ .status = 200, .body = try alloc.dupe(u8, self.metadata) };
            }
            try expectHeader(headers, "Range", "bytes=0-0");
            try std.testing.expectEqual(@as(?usize, 1), limit);
            // Reproduce a compatible endpoint returning 206 even on a stale
            // If-Match. The payload may only be handed off after verification.
            var result = TransportResponse{ .status = 206, .body = try alloc.dupe(u8, "x") };
            errdefer result.deinit(alloc);
            if (self.media) |value| result.etag = try alloc.dupe(u8, value);
            if (self.generation) |value| result.generation = try alloc.dupe(u8, value);
            return result;
        }
    };
    var state = State{};
    var provider = JsonApiClient.initWithRequestFn(a, try jsonApiClientConfigAlloc(a), &state, State.request);
    var client = provider.client();
    defer client.deinit();
    var opts = types.GetOptions{
        .range = .{ .offset = 0, .length = 1 },
        .max_response_bytes = 1,
        .if_match_etag = "actual",
        .skip_metadata_probe = true,
    };
    var direct = try client.getObject("bucket", "row", opts);
    defer direct.deinit(a);
    try std.testing.expect(direct.conditional_etag_verified);
    try std.testing.expectEqual(@as(usize, 0), state.probes);

    opts.if_match_etag = "stale";
    try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "row", opts));
    try std.testing.expectEqual(@as(usize, 1), state.probes);
    state.generation = null;
    try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "row", opts));
    try std.testing.expectEqual(@as(usize, 1), state.probes);

    opts.if_match_etag = "json";
    opts.version_id = "7";
    for ([_]bool{ true, false }) |skip| {
        opts.skip_metadata_probe = skip;
        const before = state.probes;
        var pinned = try client.getObject("bucket", "row", opts);
        defer pinned.deinit(a);
        try std.testing.expect(pinned.conditional_etag_verified);
        try std.testing.expectEqual(before + 1, state.probes);
    }
    state.media = "\"json\"";
    state.metadata = "{\"name\":\"other\",\"etag\":\"json\",\"generation\":\"7\"}";
    try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "row", opts));

    // The same metadata must never authorize publication or deletion for
    // another key. The transport would reject a write in place of this GET.
    try std.testing.expectError(error.PreconditionFailed, client.putObject("bucket", "row", "update", .{ .if_match_etag = "json" }));
    try std.testing.expectError(error.PreconditionFailed, client.deleteObject("bucket", "row", .{ .version_id = "7", .if_match_etag = "json" }));

    state.media = "\"actual\"";
    opts.skip_metadata_probe = true;
    for ([_][]const u8{
        "{\"name\":\"row\",\"etag\":\"json\",\"generation\":\"8\"}",
        "{\"name\":\"other\",\"etag\":\"json\",\"generation\":\"7\"}",
        "{\"name\":\"row\",\"bucket\":\"other\",\"etag\":\"json\",\"generation\":\"7\"}",
        "{\"name\":\"row\",\"etag\":\"json\"}",
        "{\"name\":\"row\",\"etag\":\"W/\\\"json\\\"\",\"generation\":\"7\"}",
    }) |bad| {
        state.metadata = bad;
        try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "row", opts));
    }
}

test "gcs exact reads reject contradictory response generations with and without metadata probes" {
    const a = std.testing.allocator;
    const State = struct {
        fn request(
            _: ?*anyopaque,
            alloc: Allocator,
            _: HttpMethod,
            url: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            try std.testing.expect(std.mem.indexOf(u8, url, "generation=123") != null);
            if (std.mem.indexOf(u8, url, "alt=media") == null) return .{ .status = 200, .body = try alloc.dupe(u8, "{\"name\":\"key\",\"generation\":\"123\",\"size\":\"1\"}") };
            const body = try alloc.dupe(u8, "x");
            errdefer alloc.free(body);
            return .{ .status = 200, .body = body, .generation = try alloc.dupe(u8, "124") };
        }
    };
    var provider = JsonApiClient.initWithRequestFn(a, try jsonApiClientConfigAlloc(a), null, State.request);
    var client = provider.client();
    defer client.deinit();
    for ([_]bool{ false, true }) |skip| try std.testing.expectError(error.PreconditionFailed, client.getObject("bucket", "key", .{ .version_id = "123", .skip_metadata_probe = skip, .max_response_bytes = 1 }));
}

fn parseStoredCopies(alloc: Allocator, body: []const u8, phase: u8) !types.ListStoredCopiesResult {
    const Wire = struct {
        items: []const struct { name: []const u8, generation: []const u8, hardDeleteTime: ?[]const u8 = null } = &.{},
        nextPageToken: ?[]const u8 = null,
    };
    var parsed = try std.json.parseFromSlice(Wire, alloc, body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const soft_deleted = phase == 's';
    const next: ?[]u8 = if (parsed.value.nextPageToken) |value|
        (if (value.len == 0) return error.InvalidListVersionsResponse else try std.fmt.allocPrint(alloc, "{c}{s}", .{ phase, value }))
    else if (!soft_deleted)
        try alloc.dupe(u8, "s")
    else
        null;
    errdefer if (next) |value| alloc.free(value);
    const entries = try alloc.alloc(types.StoredCopy, parsed.value.items.len);
    var count: usize = 0;
    errdefer {
        for (entries[0..count]) |*entry| entry.deinit(alloc);
        alloc.free(entries);
    }
    for (entries, parsed.value.items) |*entry, item| {
        if ((std.fmt.parseUnsigned(u64, item.generation, 10) catch 0) == 0) return error.InvalidListVersionsResponse;
        const key = try alloc.dupe(u8, item.name);
        errdefer alloc.free(key);
        entry.* = .{
            .key = key,
            .id = try alloc.dupe(u8, item.generation),
            .kind = if (soft_deleted) .retained else .version,
            .retained_until_ms = if (item.hardDeleteTime) |value| @import("retention_time.zig").rfc3339(value) else null,
        };
        count += 1;
    }
    return .{ .entries = entries, .next_continuation_token = next, .soft_delete = if (soft_deleted) .listed else .not_reported };
}

fn parseVersionList(a: Allocator, body: []const u8) !types.ListObjectVersionsResult {
    const Wire = struct { items: []const struct { name: []const u8, generation: []const u8 } = &.{}, nextPageToken: ?[]const u8 = null };
    var parsed = try std.json.parseFromSlice(Wire, a, body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const entries = try a.alloc(types.ObjectVersionEntry, parsed.value.items.len);
    var count: usize = 0;
    errdefer {
        for (entries[0..count]) |*entry| entry.deinit(a);
        a.free(entries);
    }
    for (entries, parsed.value.items) |*entry, item| {
        const generation = std.fmt.parseUnsigned(u64, item.generation, 10) catch return error.InvalidListVersionsResponse;
        if (generation == 0) return error.InvalidListVersionsResponse;
        const name = try a.dupe(u8, item.name);
        errdefer a.free(name);
        entry.* = .{ .key = name, .version_id = try a.dupe(u8, item.generation), .is_delete_marker = false };
        count += 1;
    }
    const next = if (parsed.value.nextPageToken) |value| if (value.len != 0) try a.dupe(u8, value) else return error.InvalidListVersionsResponse else null;
    return .{ .entries = entries, .is_truncated = next != null, .next_continuation_token = next };
}

test "gcs generation inventory returns exact generations and opaque continuation with allocation safety" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var result = try parseVersionList(a, "{\"items\":[{\"name\":\"graph/a\",\"generation\":\"1\"},{\"name\":\"graph/a\",\"generation\":\"2\"}],\"nextPageToken\":\"opaque+token\"}");
            defer result.deinit(a);
            try std.testing.expect(result.is_truncated);
            try std.testing.expectEqualStrings("2", result.entries[1].version_id);
            try std.testing.expectEqualStrings("opaque+token", result.next_continuation_token.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
    try std.testing.expectError(error.InvalidListVersionsResponse, parseVersionList(std.testing.allocator, "{\"items\":[{\"name\":\"key\",\"generation\":\"0\"}]}"));
}

test "gcs version listing qualifies opaque pagination bounded responses and transport cancellation" {
    const a = std.testing.allocator;
    const State = struct {
        calls: usize = 0,
        fn request(
            raw: ?*anyopaque,
            alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            limit: ?usize,
            cancellation: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expectEqual(HttpMethod.GET, method);
            try std.testing.expectEqual(@as(?usize, 8 * 1024 * 1024), limit);
            try std.testing.expect(cancellation != null);
            try std.testing.expect(!cancellation.?.isCancelled());
            try std.testing.expect(std.mem.indexOf(u8, url, "prefix=native%2F") != null);
            try std.testing.expect(std.mem.indexOf(u8, url, "maxResults=2") != null);
            try std.testing.expect(std.mem.endsWith(u8, url, "&versions=true"));
            if (self.calls == 1) {
                try std.testing.expect(std.mem.indexOf(u8, url, "pageToken=") == null);
                return .{ .status = 200, .body = try alloc.dupe(u8, "{\"items\":[{\"name\":\"native/key\",\"generation\":\"1\"},{\"name\":\"native/key\",\"generation\":\"2\"}],\"nextPageToken\":\"token+2\"}") };
            }
            try std.testing.expect(std.mem.indexOf(u8, url, "pageToken=token%2B2") != null);
            return .{ .status = 200, .body = try alloc.dupe(u8, "{\"items\":[{\"name\":\"native/other\",\"generation\":\"3\"}]}") };
        }
    };
    var state: State = .{};
    var provider = JsonApiClient.initWithRequestFn(a, try jsonApiClientConfigAlloc(a), &state, State.request);
    var client = provider.client();
    defer client.deinit();
    var canceled: std.atomic.Value(bool) = .init(false);
    const token = types.CancellationToken.fromAtomic(&canceled);
    var first = try client.listObjectVersions("bucket", .{ .prefix = "native/", .max_keys = 2, .cancellation = token });
    defer first.deinit(a);
    try std.testing.expectEqualStrings("1", first.entries[0].version_id);
    try std.testing.expectEqualStrings("2", first.entries[1].version_id);
    var second = try client.listObjectVersions("bucket", .{ .prefix = "native/", .max_keys = 2, .continuation_token = first.next_continuation_token, .cancellation = token });
    defer second.deinit(a);
    try std.testing.expect(!second.is_truncated);
    try std.testing.expectEqualStrings("3", second.entries[0].version_id);
    canceled.store(true, .release);
    try std.testing.expectError(error.Canceled, client.listObjectVersions("bucket", .{ .cancellation = token }));
    try std.testing.expectEqual(@as(usize, 2), state.calls);
}

test "gcs revision publication and deletion use one generation conditional request and preserve conflicts" {
    const a = std.testing.allocator;
    const State = struct {
        calls: usize = 0,
        fn request(
            raw: ?*anyopaque,
            alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            body: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expectEqual(@as(usize, 0), headers.len);
            try std.testing.expect(std.mem.endsWith(u8, url, "ifGenerationMatch=123"));
            if (method == .POST) {
                try std.testing.expectEqualStrings("next", body.?);
                return .{ .status = if (self.calls == 1) 200 else 412, .body = try alloc.dupe(u8, "{\"name\":\"HEAD\",\"generation\":\"124\",\"etag\":\"unrelated-http-etag\",\"size\":\"4\"}") };
            }
            try std.testing.expectEqual(HttpMethod.DELETE, method);
            return .{ .status = 204, .body = try alloc.dupe(u8, "") };
        }
    };
    var state: State = .{};
    var provider = JsonApiClient.initWithRequestFn(a, .{ .endpoint = try a.dupe(u8, "https://gcs.test/storage/v1"), .upload_endpoint = try a.dupe(u8, "https://gcs.test/upload/storage/v1") }, &state, State.request);
    defer provider.deinit();
    var client = provider.client();
    const revision: types.ObjectRevision = .{ .generation = "123" };
    var written = try client.compareAndPut("bucket", "HEAD", "next", revision, .{});
    defer written.deinit(a);
    try std.testing.expectEqualStrings("124", written.version_id.?);
    try std.testing.expect(written.writeRevision().? == .generation);
    try std.testing.expectEqualStrings("124", written.writeRevision().?.generation);
    try std.testing.expectEqual(@as(usize, 1), state.calls);
    try std.testing.expectError(error.PreconditionFailed, client.compareAndPut("bucket", "HEAD", "next", revision, .{}));
    try client.compareAndDelete("bucket", "HEAD", revision, .{});
    try std.testing.expectEqual(@as(usize, 3), state.calls);
    for ([_][]const u8{ "", "0", "1&unconditional=true", "18446744073709551616" }) |invalid| try std.testing.expectError(error.InvalidArgument, client.compareAndPut("bucket", "HEAD", "next", .{ .generation = invalid }, .{}));
    try std.testing.expectEqual(@as(usize, 3), state.calls);
    var metadata = try parseObjectMetadataResponse(a, "bucket", "{\"name\":\"HEAD\",\"generation\":\"123\",\"etag\":\"not-a-generation\"}");
    defer metadata.deinit(a);
    try std.testing.expectEqualStrings("123", metadata.writeRevision().?.generation);
}

test "gcs legacy ETag publication resolves a generation and cannot overwrite a concurrent replacement" {
    const a = std.testing.allocator;
    const State = struct {
        calls: usize = 0,
        fn request(
            raw: ?*anyopaque,
            alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expectEqual(@as(usize, 0), headers.len);
            if (self.calls % 2 == 1) {
                try std.testing.expectEqual(HttpMethod.GET, method);
                return .{ .status = 200, .body = try alloc.dupe(u8, "{\"name\":\"HEAD\",\"etag\":\"http-etag\",\"generation\":\"5\",\"size\":\"3\"}") };
            }
            try std.testing.expect(method == .POST or method == .DELETE);
            try std.testing.expect(std.mem.endsWith(u8, url, "ifGenerationMatch=5"));
            // Another writer replaced generation 5 after the metadata GET.
            return .{ .status = 412, .body = try alloc.dupe(u8, "") };
        }
    };
    var state: State = .{};
    var provider = JsonApiClient.initWithRequestFn(a, .{ .endpoint = try a.dupe(u8, "https://gcs.test/storage/v1"), .upload_endpoint = try a.dupe(u8, "https://gcs.test/upload/storage/v1") }, &state, State.request);
    defer provider.deinit();
    var client = provider.client();
    try std.testing.expectError(error.PreconditionFailed, client.putObject("bucket", "HEAD", "new", .{ .if_match_etag = "http-etag" }));
    try std.testing.expectError(error.PreconditionFailed, client.deleteObject("bucket", "HEAD", .{ .if_match_etag = "http-etag" }));
    try std.testing.expectEqual(@as(usize, 4), state.calls);
}

test "gcs response-only control read captures its publication generation in one GET" {
    const a = std.testing.allocator;
    const State = struct {
        calls: usize = 0,
        fn request(
            raw: ?*anyopaque,
            alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            try std.testing.expectEqual(HttpMethod.GET, method);
            try std.testing.expect(std.mem.endsWith(u8, url, "?alt=media"));
            return .{ .status = 200, .body = try alloc.dupe(u8, "captured"), .etag = try alloc.dupe(u8, "media-http-etag"), .generation = try alloc.dupe(u8, "123"), .content_type = try alloc.dupe(u8, "application/json") };
        }
    };
    var state: State = .{};
    var provider = JsonApiClient.initWithRequestFn(a, .{ .endpoint = try a.dupe(u8, "https://gcs.test/storage/v1"), .upload_endpoint = try a.dupe(u8, "https://gcs.test/upload/storage/v1") }, &state, State.request);
    defer provider.deinit();
    var client = provider.client();
    var captured = try client.getObject("bucket", "HEAD", .{ .skip_metadata_probe = true, .max_response_bytes = 4096 });
    defer captured.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), state.calls);
    try std.testing.expectEqualStrings("captured", captured.body);
    try std.testing.expectEqualStrings("123", captured.metadata.writeRevision().?.generation);
    try std.testing.expectEqualStrings("application/json", captured.metadata.content_type.?);
}

test "gcs legacy media ETag is verified against a bounded captured generation before publication" {
    const a = std.testing.allocator;
    const State = struct {
        calls: usize = 0,
        fn request(
            raw: ?*anyopaque,
            alloc: Allocator,
            method: HttpMethod,
            url: []const u8,
            headers: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            limit: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            switch (self.calls) {
                1 => {
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    return .{ .status = 200, .body = try alloc.dupe(u8, "{\"name\":\"HEAD\",\"etag\":\"json-etag\",\"generation\":\"5\",\"size\":\"3\"}") };
                },
                2 => {
                    try std.testing.expectEqual(HttpMethod.GET, method);
                    try std.testing.expect(std.mem.endsWith(u8, url, "?generation=5&alt=media"));
                    try std.testing.expectEqual(@as(?usize, 64 * 1024), limit);
                    try expectHeader(headers, "If-Match", "media-etag");
                    return .{ .status = 200, .body = try alloc.dupe(u8, "old"), .generation = try alloc.dupe(u8, "5"), .etag = try alloc.dupe(u8, "media-etag") };
                },
                3 => {
                    try std.testing.expectEqual(HttpMethod.POST, method);
                    try std.testing.expect(std.mem.endsWith(u8, url, "ifGenerationMatch=5"));
                    return .{ .status = 200, .body = try alloc.dupe(u8, "{\"name\":\"HEAD\",\"etag\":\"next\",\"generation\":\"6\",\"size\":\"3\"}") };
                },
                else => return error.UnexpectedCall,
            }
        }
    };
    var state: State = .{};
    var provider = JsonApiClient.initWithRequestFn(a, .{ .endpoint = try a.dupe(u8, "https://gcs.test/storage/v1"), .upload_endpoint = try a.dupe(u8, "https://gcs.test/upload/storage/v1") }, &state, State.request);
    defer provider.deinit();
    var client = provider.client();
    var written = try client.putObject("bucket", "HEAD", "new", .{ .if_match_etag = "media-etag" });
    defer written.deinit(a);
    try std.testing.expectEqualStrings("6", written.version_id.?);
    try std.testing.expectEqual(@as(usize, 3), state.calls);
}

test "GCS shared credential factory rolls back every allocation failure" {
    const Harness = struct {
        fn run(a: Allocator) !void {
            var cfg = try clientConfigForCredentialsAlloc(a, .{ .source = .bearer_token, .bearer_token = @constCast("fixture-token") }, "project", "https://storage.example/storage/v1", "https://storage.example/upload/storage/v1", null, null);
            defer cfg.deinit(a);
            try std.testing.expectEqualStrings("project", cfg.project_id.?);
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "GCS owned configuration constructors roll back every allocation failure" {
    const Harness = struct {
        fn run(a: Allocator, bearer: bool) !void {
            var cfg = if (bearer) try jsonApiConfigWithBearerTokenAlloc(a, "bucket", "fixture-token", "project") else try jsonApiConfigAlloc(a, "bucket");
            defer cfg.deinit(a);
            try std.testing.expectEqualStrings("bucket", cfg.bucket);
            if (bearer) try std.testing.expectEqualStrings("fixture-token", cfg.json_api.?.auth.bearer_token);
        }
    };
    inline for (.{ false, true }) |bearer| try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{bearer});
}

test "GCS expired operation deadline fails before transport dispatch" {
    var cfg = try jsonApiClientConfigWithBearerTokenAlloc(std.testing.allocator, "fixture-token", null);
    cfg.request_deadline_ns = 1;
    var client = try JsonApiClient.init(std.testing.allocator, cfg);
    defer client.deinit();
    var store = client.client();
    try std.testing.expectError(error.Timeout, store.getObject("bucket", "doc", .{ .version_id = "123", .skip_metadata_probe = true }));
}

test "GCS metadata replacement releases every partial allocation" {
    const Fixture = struct {
        fn request(
            _: ?*anyopaque,
            a: Allocator,
            _: HttpMethod,
            url: []const u8,
            _: []const HeaderPair,
            _: ?[]const u8,
            _: ?[]const u8,
            _: ?usize,
            _: ?types.CancellationToken,
            _: TransportOptions,
        ) !TransportResponse {
            if (std.mem.indexOf(u8, url, "alt=media") != null)
                return transportResponseAlloc(a, 200, "x", "http-etag", "new/type", null);
            return transportResponseAlloc(a, 200, "{\"name\":\"doc\",\"bucket\":\"bucket\",\"etag\":\"json-etag\",\"generation\":\"42\",\"size\":\"1\",\"contentType\":\"old/type\"}", null, "application/json", null);
        }
        fn run(a: Allocator) !void {
            const cfg: JsonApiConfig = blk: {
                const endpoint = try a.dupe(u8, "https://gcs.test/storage/v1");
                errdefer a.free(endpoint);
                break :blk .{ .endpoint = endpoint, .upload_endpoint = try a.dupe(u8, "https://gcs.test/upload/storage/v1") };
            };
            var provider = JsonApiClient.initWithRequestFn(a, cfg, null, request);
            defer provider.deinit();
            var store = provider.client();
            var result = store.getObject("bucket", "doc", .{}) catch |err| return if (err == error.WriteFailed) error.OutOfMemory else err;
            defer result.deinit(a);
            try std.testing.expectEqualStrings("new/type", result.metadata.content_type.?);
            try std.testing.expectEqualStrings("x", result.body);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "gcs conditional media creates retry ambiguous responses without widening ordinary POST safety" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "body", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, "payload", 0);
    var pinned = try types.FileUploadSource.init(io, file);
    try tmp.dir.writeFile(io, .{ .sub_path = "replacement", .data = "changed" });
    try tmp.dir.rename("replacement", tmp.dir, "body", io);
    const metadata = "{\"name\":\"object\",\"generation\":\"42\",\"size\":\"7\"}";
    const Case = struct {
        create_only: bool = true,
        first_status: u16 = 200,
        disconnect: bool = false,
        truncate: bool = false,
        second_status: u16 = 201,
        retries: u32 = 3,
        expected: ?anyerror = null,
        attempts: usize = 2,
        timeout_ms: u64 = 3000,
        retry_delay_ms: u64 = 1,
        cancel_after_first: bool = false,
    };
    for ([_]Case{
        .{ .disconnect = true },
        .{ .truncate = true, .second_status = 412, .expected = error.PreconditionFailed },
        .{ .create_only = false, .truncate = true, .expected = error.UnexpectedEof, .attempts = 1 },
        .{ .first_status = 503 },
        .{ .first_status = 403, .expected = error.AccessDenied, .attempts = 1 },
        .{ .first_status = 507, .expected = error.InsufficientStorage, .attempts = 1 },
        .{ .first_status = 503, .retries = 0, .expected = error.RemoteUnavailable, .attempts = 1 },
        .{ .first_status = 503, .second_status = 503, .retries = 1, .expected = error.RemoteUnavailable },
        .{ .first_status = 503, .timeout_ms = 1000, .retry_delay_ms = 10000, .expected = error.Timeout, .attempts = 1 },
        .{ .first_status = 503, .cancel_after_first = true, .retry_delay_ms = 1000, .expected = error.Canceled, .attempts = 1 },
    }) |case| {
        var canceled: std.atomic.Value(bool) = .init(false);
        const Check = struct {
            var cancel: ?*std.atomic.Value(bool) = null;
            fn request(info: httpx.testing_mod.RequestInfo) !void {
                try std.testing.expectEqualStrings("payload", info.body);
                try std.testing.expect(std.mem.indexOf(u8, info.query, "uploadType=media") != null);
                if (cancel) |signal| signal.store(true, .release);
            }
            fn createOnly(info: httpx.testing_mod.RequestInfo) !void {
                try std.testing.expectEqualStrings("uploadType=media&name=object&ifGenerationMatch=0", info.query);
                try request(info);
            }
        };
        Check.cancel = if (case.cancel_after_first) &canceled else null;
        var server = try httpx.testing_mod.TestServer.start(a, io, &.{
            .{ .method = .POST, .path = "/upload/storage/v1/b/bucket/o", .max_uses = 1, .assert_request = if (case.create_only) Check.createOnly else Check.request, .respond = .{ .status = case.first_status, .body = metadata, .truncate_body_at = if (case.truncate) 2 else null, .disconnect_before_response = case.disconnect } },
            .{ .method = .POST, .path = "/upload/storage/v1/b/bucket/o", .assert_request = if (case.create_only) Check.createOnly else Check.request, .respond = .{ .status = case.second_status, .body = metadata } },
        });
        defer server.deinit();
        const Task = struct {
            fn serve(ts: *httpx.testing_mod.TestServer, attempts: usize) std.Io.Cancelable!void {
                for (0..attempts) |_| ts.handleOne() catch return;
            }
        };
        var group: std.Io.Group = .init;
        try group.concurrent(io, Task.serve, .{ &server, case.attempts });
        defer group.cancel(io);
        var json_client = try JsonApiClient.init(a, .{
            .endpoint = try std.fmt.allocPrint(a, "{s}/storage/v1", .{server.baseUrl()}),
            .upload_endpoint = try std.fmt.allocPrint(a, "{s}/upload/storage/v1", .{server.baseUrl()}),
            .io = io,
            .request_timeout_ms = case.timeout_ms,
            .http_client_config = .{ .keep_alive = false, .retry_policy = .{ .max_retries = case.retries, .initial_delay_ms = case.retry_delay_ms } },
        });
        var client = json_client.client();
        defer client.deinit();
        const result = client.putSource("bucket", "object", pinned.source(), .{ .if_none_match = case.create_only, .cancellation = types.CancellationToken.fromAtomic(&canceled) });
        if (case.expected) |err| {
            try std.testing.expectError(err, result);
        } else {
            var value = try result;
            defer value.deinit(a);
            try std.testing.expectEqualStrings("42", value.version_id.?);
        }
        // A deadline can fire before the server accepts the first connection.
        // Join by cancellation on error rather than wait forever for a request
        // that the client is no longer obliged to send.
        if (case.expected != null) group.cancel(io) else try group.await(io);
        try std.testing.expectEqual(case.attempts, server.route_hits[0] + server.route_hits[1]);
    }
}

test "gcs synchronous uploads borrow immutable bodies instead of copying corpus bytes" {
    const a = std.testing.allocator;
    const payload = try a.alloc(u8, 8 * 1024 * 1024);
    defer a.free(payload);
    @memset(payload, 'v');
    const Check = struct {
        expected: []const u8,
        borrowed: bool = false,
        fn intercept(req: *httpx.Request, ptr: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.borrowed = !req.body_owned and req.body.?.ptr == self.expected.ptr;
            return error.AllocationMeasured;
        }
    };
    var counted = std.testing.FailingAllocator.init(a, .{});
    var transport = try HttpxTransport.init(counted.allocator(), null, std.testing.io);
    defer transport.deinit();
    var check: Check = .{ .expected = payload };
    try transport.client.addInterceptor(.{ .context = &check, .request_fn = Check.intercept });
    const before_owned = counted.allocated_bytes;
    try std.testing.expectError(error.AllocationMeasured, transport.client.request(.POST, "http://127.0.0.1/upload", .{ .body = payload }));
    const owned_bytes = counted.allocated_bytes - before_owned;
    try std.testing.expect(!check.borrowed);
    const before_borrowed = counted.allocated_bytes;
    try std.testing.expectError(error.AllocationMeasured, HttpxTransport.request(&transport, counted.allocator(), .POST, "http://127.0.0.1/upload", &.{}, payload, null, metadata_response_limit, null, .{ .replay_safe = true }));
    const borrowed_bytes = counted.allocated_bytes - before_borrowed;
    try std.testing.expect(check.borrowed);
    try std.testing.expect(owned_bytes >= borrowed_bytes + payload.len);
    std.debug.print("gcs upload allocation: body_bytes={} owned_allocated={} borrowed_allocated={}\n", .{ payload.len, owned_bytes, borrowed_bytes });
}

test "gcs purge deletes every generation and rejects objects held by soft delete" {
    const a = std.testing.allocator;
    const State = struct {
        policy: bool,
        deleted: usize = 0,
        fn request(raw: ?*anyopaque, alloc: Allocator, method: HttpMethod, url: []const u8, _: []const HeaderPair, _: ?[]const u8, _: ?[]const u8, _: ?usize, _: ?types.CancellationToken, _: TransportOptions) !TransportResponse {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const has = struct {
                fn f(haystack: []const u8, needle: []const u8) bool {
                    return std.mem.indexOf(u8, haystack, needle) != null;
                }
            }.f;
            if (method == .DELETE) {
                try std.testing.expect(has(url, "/o/p%2Fa?generation=1") or has(url, "/o/p%2Fa?generation=2"));
                self.deleted += 1;
                return .{ .status = 204, .body = try alloc.dupe(u8, "") };
            }
            try std.testing.expect(has(url, "prefix=p%2F"));
            if (has(url, "softDeleted=true")) {
                try std.testing.expect(!has(url, "versions=true"));
                if (!self.policy) return .{ .status = 400, .body = try alloc.dupe(u8, "{}") };
                return .{ .status = 200, .body = try alloc.dupe(u8, if (self.deleted == 0) "{}" else "{\"items\":[{\"name\":\"p/a\",\"generation\":\"1\",\"hardDeleteTime\":\"2999-01-02T03:04:05.678Z\"}]}") };
            }
            try std.testing.expect(has(url, "versions=true"));
            if (self.deleted != 0) return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
            if (has(url, "pageToken=t%2B1")) return .{ .status = 200, .body = try alloc.dupe(u8, "{\"items\":[{\"name\":\"p/a\",\"generation\":\"2\"}]}") };
            return .{ .status = 200, .body = try alloc.dupe(u8, "{\"items\":[{\"name\":\"p/a\",\"generation\":\"1\"}],\"nextPageToken\":\"t+1\"}") };
        }
    };
    for ([_]bool{ false, true }) |policy| {
        var state: State = .{ .policy = policy };
        var provider = JsonApiClient.initWithRequestFn(a, try jsonApiClientConfigAlloc(a), &state, State.request);
        var client = provider.client();
        defer client.deinit();
        const result = @import("purge.zig").prefix(a, &client, "bucket", "p/", .{}, null);
        if (policy) try std.testing.expectError(error.PrefixRetentionActive, result) else try result;
        try std.testing.expectEqual(@as(usize, 2), state.deleted);
    }
}

test "gcs stored copies report hard deletion times and whether soft delete is listed" {
    const Case = struct {
        fn run(a: Allocator) !void {
            const body = "{\"items\":[{\"name\":\"p/a\",\"generation\":\"1\",\"hardDeleteTime\":\"1970-01-01T00:00:01.5Z\"},{\"name\":\"p/b\",\"generation\":\"2\"}],\"nextPageToken\":\"t\"}";
            var held = try parseStoredCopies(a, body, 's');
            defer held.deinit(a);
            try std.testing.expectEqual(types.StoredCopy.Kind.retained, held.entries[0].kind);
            try std.testing.expectEqual(@as(?u64, 1500), held.entries[0].retained_until_ms);
            try std.testing.expect(held.entries[1].retained_until_ms == null);
            try std.testing.expectEqualStrings("st", held.next_continuation_token.?);
            try std.testing.expect(held.soft_delete == .listed);
            var live = try parseStoredCopies(a, "{}", 'v');
            defer live.deinit(a);
            try std.testing.expectEqualStrings("s", live.next_continuation_token.?);
            try std.testing.expect(live.soft_delete == .not_reported);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
    try std.testing.expectError(error.InvalidListVersionsResponse, parseStoredCopies(std.testing.allocator, "{\"items\":[{\"name\":\"k\",\"generation\":\"0\"}]}", 'v'));
}
